"""Simultaneous operations on ONE account: registration, email verification, Stripe
webhook redelivery and referral credit.

The forced-race tests hold one transaction open on its own connection and prove the
contender is blocked BY THAT CONNECTION (pg_blocking_pids) before letting it go, then
read the final state from a fresh snapshot. The plain "five signups at once" test only
checks outcomes: it does not prove the requests overlapped. The verify race uses a
synthetic winner (a held users row), not a second redemption.

Real Postgres and Redis. Stripe's Subscription.retrieve is replaced (an external API,
as in tests/test_promo_access.py), and the webhook test wraps the real dispatcher to
count runs and pause the first one.
"""
from __future__ import annotations

import asyncio
import threading
import time
import uuid

import pytest
from httpx import AsyncClient
from sqlalchemy import create_engine, delete, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session
from sqlalchemy.pool import NullPool

from src.api.auth import hash_password
from src.api.routes.auth_helpers.tokens import _mint_verify_token
from src.config.settings import settings
from src.db.models import PendingRegistration, User
from src.db.session import SyncSessionLocal
from src.utils.crypto import blind_index

_PASSWORD = "SecurePass1!"
_GENERIC = "Registration failed. Please try again."
_OBSERVE_S = 10.0  # below the webhook's 15 s event-lock timeout, so a slow observation fails here


def _email() -> str:
    return f"race_{uuid.uuid4().hex[:12]}@test.bridgeleads.io"


def _blocked_by(pid: int) -> int:
    """How many backends are waiting on a lock held by backend `pid`."""
    with SyncSessionLocal() as s:
        return s.execute(text(
            "SELECT count(*) FROM pg_stat_activity WHERE :pid = ANY(pg_blocking_pids(pid))"
        ), {"pid": pid}).scalar()


async def _wait_blocked_by(pid: int, n: int) -> None:
    deadline = time.monotonic() + _OBSERVE_S
    while time.monotonic() < deadline:
        if await asyncio.to_thread(_blocked_by, pid) >= n:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"never saw {n} backend(s) blocked by pid {pid}: the race did not overlap")


# Workers get their own unpooled connections with every wait bounded (connect 10 s, each
# statement 20 s, an unacknowledged send 10 s, no pool pre-ping), so a stalled worker always errors and rolls back well
# inside finish()'s join and can never commit after the test's cleanup.
_held_engine = create_engine(
    settings.DATABASE_URL_SYNC, poolclass=NullPool,
    # tcp_user_timeout also bounds a stalled send (a COMMIT the network never delivers)
    connect_args={"connect_timeout": 10, "tcp_user_timeout": 10000,
                  "options": "-c statement_timeout=20000"},
)


class _Held(threading.Thread):
    """Runs `work(session)` on its own connection, reports its backend pid, then keeps
    the transaction open until `release` and commits. Errors are kept, not swallowed;
    if release never comes the transaction rolls back instead of committing."""

    def __init__(self, work):
        super().__init__(daemon=True)
        self.work, self.release, self.ready = work, threading.Event(), threading.Event()
        self.pid: int | None = None
        self.error: BaseException | None = None
        self.committed = False

    def run(self):
        try:
            with Session(_held_engine) as s:
                self.pid = s.execute(text("SELECT pg_backend_pid()")).scalar()
                self.work(s)
                self.ready.set()
                if not self.release.wait(20):
                    s.rollback()
                    raise TimeoutError("never released")
                s.commit()
                self.committed = True
        except BaseException as exc:  # noqa: BLE001 - surfaced by finish()
            self.error = exc
            self.ready.set()

    def finish(self) -> None:
        self.release.set()
        self.join(120)  # > connect 10 s + 3 statements x 20 s + 20 s release wait
        assert not self.is_alive(), "worker thread still running"
        if self.error:
            raise self.error
        assert self.committed


def _insert_user(email: str):
    def work(s):
        s.add(User(id=str(uuid.uuid4()), email=email, password_hash=hash_password(_PASSWORD),
                   plan="pro", records_used=0, records_limit=1000))
        s.flush()
    return work


async def _race_request(holder: _Held, request) -> object:
    """Start `holder`, then `request()` while it holds; prove the request is blocked by
    the holder; release; return the response. Always drains both."""
    holder.start()
    task = None
    try:
        assert holder.ready.wait(15) and holder.error is None, holder.error
        task = asyncio.create_task(request())
        await _wait_blocked_by(holder.pid, 1)
    finally:
        holder.release.set()
        try:
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)  # drained even on failure
        finally:
            holder.finish()
    return task.result()


async def _all(coros) -> list:
    """Await every request before any failure propagates, so no request outlives cleanup."""
    results = await asyncio.gather(*coros, return_exceptions=True)
    for r in results:
        if isinstance(r, BaseException):
            raise r
    return results


async def _users_with(db: AsyncSession, email: str) -> list[User]:
    await db.rollback()  # fresh snapshot
    return (await db.execute(select(User).where(User.email_hmac == blind_index(email)))).scalars().all()


async def _drop_pending(db: AsyncSession, email: str) -> None:
    await db.rollback()
    await db.execute(delete(PendingRegistration).where(PendingRegistration.email_hmac == blind_index(email)))
    await db.commit()


# ─── Registration ────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_simultaneous_signups_for_one_email_create_exactly_one_account(
    client: AsyncClient, db: AsyncSession, monkeypatch
):
    """Outcome check only: five signups sent together, exactly one account, no 5xx."""
    monkeypatch.setattr(settings, "EMAIL_VERIFICATION_ENABLED", False)
    email = _email()
    body = {"first_name": "Race", "last_name": "Test", "email": email, "password": _PASSWORD}
    responses = await _all(client.post("/auth/register", json=body) for _ in range(5))

    codes = sorted(r.status_code for r in responses)
    assert codes == [201, 400, 400, 400, 400], [r.text for r in responses]
    assert all(r.json()["detail"] == _GENERIC for r in responses if r.status_code == 400)
    assert len(await _users_with(db, email)) == 1


@pytest.mark.asyncio
async def test_a_signup_that_loses_at_the_unique_index_gets_the_generic_error(
    client: AsyncClient, db: AsyncSession, monkeypatch
):
    """Another connection holds an uncommitted account for the email, so the signup
    passes its pre-check and blocks on UNIQUE(email_hmac) behind it. Once that commits,
    the signup must answer the same generic 400, never a 500 or a second account."""
    monkeypatch.setattr(settings, "EMAIL_VERIFICATION_ENABLED", False)
    email = _email()
    body = {"first_name": "Race", "last_name": "Test", "email": email, "password": _PASSWORD}
    resp = await _race_request(_Held(_insert_user(email)),
                               lambda: client.post("/auth/register", json=body))

    assert resp.status_code == 400, resp.text
    assert resp.json()["detail"] == _GENERIC
    assert len(await _users_with(db, email)) == 1


# ─── Email verification ──────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_a_verify_link_that_loses_the_race_creates_no_second_account(
    client: AsyncClient, db: AsyncSession, monkeypatch
):
    """Two signups leave two pending rows. While an account for the address is being
    created (a held users row), one link is redeemed: it blocks on UNIQUE(email_hmac),
    then answers 'already verified', and every pending row for the address is gone."""
    monkeypatch.setattr(settings, "EMAIL_VERIFICATION_ENABLED", True)
    email = _email()
    try:
        for _ in range(2):
            assert (await client.post("/auth/register", json={"email": email})).status_code == 200
        rows = (await db.execute(
            select(PendingRegistration).where(PendingRegistration.email_hmac == blind_index(email))
        )).scalars().all()
        assert len(rows) == 2
        token = _mint_verify_token(rows[1].id, rows[1].expires_at)
        resp = await _race_request(_Held(_insert_user(email)), lambda: client.post(
            "/auth/verify-email",
            json={"token": token, "new_password": _PASSWORD, "first_name": "V", "last_name": "O"}))

        assert resp.status_code == 400, resp.text
        assert resp.json()["detail"] == "This email is already verified. Please log in."
        assert len(await _users_with(db, email)) == 1
        left = (await db.execute(
            select(PendingRegistration).where(PendingRegistration.email_hmac == blind_index(email))
        )).scalars().all()
        assert left == []
    finally:
        await _drop_pending(db, email)


# ─── Stripe webhook: the same event delivered several times at once ──────────

@pytest.mark.asyncio
async def test_one_stripe_event_delivered_five_times_at_once_is_applied_once(
    client: AsyncClient, db: AsyncSession, monkeypatch
):
    from tests import test_promo_access as promo

    b = promo._billing()
    sub = promo._agency_subscription()  # skips when no STRIPE_PRICE_* is configured
    monkeypatch.setattr(b.stripe.Subscription, "retrieve", lambda sid, **kw: sub)
    monkeypatch.setattr(settings, "STRIPE_WEBHOOK_SECRET", promo._WEBHOOK_SECRET)
    user = await promo._trial_user(db)
    uid = user.id
    event_id = f"evt_{uuid.uuid4().hex}"
    payload, sig = promo._signed(promo._checkout_event(uid, event_id))

    real_dispatch = b._dispatch_stripe_event
    runs: list[str] = []

    async def _dispatch_once_others_wait(event_type, data, session):
        runs.append(event_type)
        if len(runs) == 1:
            pid = (await session.execute(text("SELECT pg_backend_pid()"))).scalar()
            # 4 webhook slots per process (src/api/stripe_calls.py): three more deliveries
            # wait on THIS event's lock, held by this session; the fifth waits for a slot
            await _wait_blocked_by(pid, 3)
        return await real_dispatch(event_type, data, session)

    monkeypatch.setattr(b, "_dispatch_stripe_event", _dispatch_once_others_wait)
    try:
        responses = await _all(
            client.post("/billing/webhook", content=payload, headers={"stripe-signature": sig})
            for _ in range(5)
        )

        assert [r.status_code for r in responses] == [200] * 5, [r.text for r in responses]
        assert runs == ["checkout.session.completed"], "the handler ran more than once"
        await db.rollback()
        ledger = (await db.execute(
            text("SELECT count(*) FROM stripe_webhook_events WHERE event_id = :e"), {"e": event_id}
        )).scalar()
        assert ledger == 1
        after = (await db.execute(select(User).where(User.id == uid))).scalar_one()
        assert after.plan == "agency"
    finally:
        await db.rollback()
        await db.execute(text("DELETE FROM stripe_webhook_events WHERE event_id = :e"), {"e": event_id})
        await db.commit()


# ─── Referral credit ─────────────────────────────────────────────────────────

def _grant(referee_id: str):
    def work(s):
        s.execute(text("SELECT public.grant_referral_credit(:r)"), {"r": referee_id})
    return work


async def _race_two_grants(first: str, second: str) -> None:
    """Grant `first` and hold it open; grant `second` until it is blocked by the first;
    then let both commit. Both must commit without error."""
    one, two = _Held(_grant(first)), _Held(_grant(second))
    two.release.set()  # the second commits as soon as its grant returns
    one.start()
    try:
        assert one.ready.wait(15) and one.error is None, one.error
        two.start()
        await _wait_blocked_by(one.pid, 1)
    finally:
        try:
            one.finish()
        finally:
            if two.ident is not None:
                two.finish()


async def _referral_users(db: AsyncSession, n_referees: int) -> tuple[str, list[str]]:
    referrer = User(id=str(uuid.uuid4()), email=_email(), password_hash="x", plan="pro",
                    records_used=0, records_limit=1000, referral_credit_cents=0)
    db.add(referrer)
    await db.flush()
    referees = []
    for _ in range(n_referees):
        u = User(id=str(uuid.uuid4()), email=_email(), password_hash="x", plan="pro",
                 records_used=0, records_limit=1000, referred_by_user_id=referrer.id)
        db.add(u)
        referees.append(u.id)
    await db.commit()
    return referrer.id, referees


async def _referral_state(db: AsyncSession, referrer_id: str) -> tuple[int, int]:
    await db.rollback()
    rows = (await db.execute(
        text("SELECT count(*) FROM referral_events WHERE referrer_id = :r"), {"r": referrer_id}
    )).scalar()
    balance = (await db.execute(
        select(User.referral_credit_cents).where(User.id == referrer_id)
    )).scalar_one()
    return rows, balance


async def _drop_referral_events(db: AsyncSession, referrer_id: str) -> None:
    await db.rollback()
    await db.execute(text("DELETE FROM referral_events WHERE referrer_id = :r"), {"r": referrer_id})
    await db.commit()


@pytest.mark.asyncio
async def test_one_referee_credited_twice_at_once_pays_the_referrer_once(db: AsyncSession):
    referrer_id, (referee,) = await _referral_users(db, 1)
    try:
        await _race_two_grants(referee, referee)  # the second waits on referral_events' unique index
        assert await _referral_state(db, referrer_id) == (1, 2000)
    finally:
        await _drop_referral_events(db, referrer_id)


@pytest.mark.asyncio
async def test_two_referees_credited_at_once_both_reach_the_referrer(db: AsyncSession):
    referrer_id, (one, two) = await _referral_users(db, 2)
    try:
        await _race_two_grants(one, two)  # the second waits on the referrer's row lock
        assert await _referral_state(db, referrer_id) == (2, 4000)
    finally:
        await _drop_referral_events(db, referrer_id)
