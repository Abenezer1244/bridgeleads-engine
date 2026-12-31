"""bcrypt off the event loop, bounded admission, and a fresh re-read at login
(src/api/auth.py, src/api/routes/auth_helpers/login.py).

A cost-12 hash is ~0.2 s of CPU. Inline in an async route it stalls every
request on the process (docs/loadtest/BASELINE.md: /health waited 3 s during a
signup burst); behind an unbounded queue, logins waited past 60 s
(docs/loadtest/PHASE1A.md). The HTTP tests hold the login hash thread with a
real blocking job, so a request's verify is genuinely queued while the test
acts; no part of the auth path is replaced.
"""
import asyncio
import sys
import threading
import time
import uuid

import pytest
import pytest_asyncio
from httpx import AsyncClient
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.api import auth as auth_module
from src.api.auth import (
    hash_password,
    hash_password_async,
    verify_password,
    verify_password_async,
)
from src.api.middleware import security
from src.config import settings
from src.db import User
from src.db import session as db_session
from src.db.models import AuditEvent, PasswordHistory

# A loop that is free ticks every ~5 ms; one bcrypt hash on the loop is ~200 ms.
_STALL_MS = 100
_PASSWORD = "SecurePass1!"


async def _max_loop_gap_ms(work) -> float:
    """Run `work` while a ticker records the longest gap between its wake-ups."""
    gaps: list[float] = []
    done = asyncio.Event()

    async def ticker() -> None:
        last = time.perf_counter()
        while not done.is_set():
            await asyncio.sleep(0.005)
            now = time.perf_counter()
            gaps.append((now - last) * 1000)
            last = now

    task = asyncio.create_task(ticker())
    await asyncio.sleep(0.02)  # let the ticker start before the work
    try:
        await work()
    finally:
        done.set()
        await task
    return max(gaps)


async def test_inline_hash_stalls_the_loop():
    # Control: proves the measurement can fail. If this stops stalling (much faster
    # hardware or a lower cost), _STALL_MS no longer separates the two cases.
    async def inline() -> None:
        hash_password("correct horse battery staple")

    assert await _max_loop_gap_ms(inline) > _STALL_MS


async def test_async_hash_and_verify_keep_the_loop_responsive():
    stored: list[str] = []

    async def offloaded() -> None:
        stored.append(await hash_password_async("correct horse battery staple"))
        assert await verify_password_async("correct horse battery staple", stored[0])
        assert not await verify_password_async("wrong password", stored[0])

    assert await _max_loop_gap_ms(offloaded) < _STALL_MS
    # same hash format and cost as the sync path, so existing hashes still verify
    assert stored[0].startswith("$2b$12$")
    assert verify_password("correct horse battery staple", stored[0])


class _HeldLoginThread:
    """Occupy the login hash thread (PASSWORD_HASH_WORKERS=1) until released."""

    def __enter__(self):
        assert settings.PASSWORD_HASH_WORKERS == 1, "these tests assume one hash thread per kind"
        self.release = threading.Event()
        running = threading.Event()

        def hold() -> None:
            running.set()
            self.release.wait(30)

        self.pool = auth_module._hash_pool("login")
        self.job = self.pool.submit(hold)
        # until it runs, the hold job itself would count as a queued verify
        assert running.wait(10), "login hash thread never picked up the hold job"
        return self

    async def until_queued(self, n: int) -> None:
        """Wait until n verifies are queued behind the held job."""
        for _ in range(500):
            if self.pool._work_queue.qsize() >= n:
                return
            await asyncio.sleep(0.01)
        raise AssertionError(f"{n} login verify(s) never reached the hash queue")

    def __exit__(self, *exc):
        self.release.set()
        self.job.result(timeout=30)


async def _register(client: AsyncClient) -> str:
    email = f"test_{uuid.uuid4().hex[:8]}@test.bridgeleads.io"
    resp = await client.post("/auth/register", json={
        "first_name": "Test", "last_name": "User", "email": email, "password": _PASSWORD,
    })
    assert resp.status_code == 201, resp.text
    return email


def _login(client: AsyncClient, email: str):
    return asyncio.create_task(client.post("/auth/login", json={"email": email, "password": _PASSWORD}))


async def test_login_while_queued_succeeds_when_nothing_changed(client: AsyncClient, db: AsyncSession):
    # Control for the next test: holding the hash thread alone does not fail a login.
    email = await _register(client)
    with _HeldLoginThread() as held:
        task = _login(client, email)
        await held.until_queued(1)
    resp = await task
    assert resp.status_code == 200, resp.text
    assert "access_token" in resp.json()


async def test_password_change_during_queued_verify_refuses_the_login(client: AsyncClient, db: AsyncSession):
    email = await _register(client)
    with _HeldLoginThread() as held:
        task = _login(client, email)
        await held.until_queued(1)  # the login has read the row and waits for its verify
        # A password reset commits while the verify of the OLD password is queued.
        await db.execute(
            update(User).where(User.email_hmac == _email_hmac(email))
            .values(password_hash=hash_password("A-new-password-9!"))
        )
        await db.commit()
    resp = await task
    # The old password still matches the row read before the wait; the fresh
    # re-read must catch the change and refuse to issue tokens.
    assert resp.status_code == 401, resp.text
    assert "access_token" not in resp.json()


async def test_logins_past_the_slots_get_503_with_retry_after(client: AsyncClient, db: AsyncSession, monkeypatch):
    email, other = await _register(client), await _register(client)
    monkeypatch.setattr(settings, "LOGIN_HASH_SLOTS", 1)
    with _HeldLoginThread() as held:
        first = _login(client, email)
        await held.until_queued(1)
        started = time.perf_counter()
        # a different account, so the per-email lockout lease is not what refuses it
        refused = await client.post("/auth/login", json={"email": other, "password": _PASSWORD})
        refused_ms = (time.perf_counter() - started) * 1000
    assert refused.status_code == 503
    assert refused.headers["retry-after"] == "5"
    assert refused.json()["detail"] == "auth-busy"
    assert refused_ms < 1000  # refused at once, not after waiting in the queue
    assert (await first).status_code == 200
    assert auth_module._hash_in_flight == {"signup": 0, "login": 0}  # slots released


async def test_signups_past_the_slots_get_auth_busy_and_nothing_is_written(client: AsyncClient, db: AsyncSession, monkeypatch):
    # The website retries this exact refusal (bridgeleads-web lib/signup-retry.ts),
    # which is only safe because the account is not written before the slot check.
    monkeypatch.setattr(settings, "SIGNUP_HASH_SLOTS", 0)
    email = f"busy_{uuid.uuid4().hex[:8]}@test.bridgeleads.io"
    refused = await client.post("/auth/register", json={
        "first_name": "Test", "last_name": "User", "email": email, "password": _PASSWORD,
    })
    assert refused.status_code == 503
    assert refused.headers["retry-after"] == "5"
    assert refused.json()["detail"] == "auth-busy"
    found = await db.execute(select(User).where(User.email_hmac == _email_hmac(email)))
    assert found.scalars().first() is None


def _email_hmac(email: str) -> str:
    from src.utils.crypto import blind_index
    return blind_index(email)



async def _wait_for(predicate, what: str) -> None:
    for _ in range(500):
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"timed out waiting for {what}")


async def test_cancelled_request_keeps_its_slot_until_the_running_hash_returns():
    # bcrypt in a thread cannot be interrupted, so a cancelled request (client gone)
    # must not free its slot while the hash still burns CPU: that would over-admit.
    release, running = threading.Event(), threading.Event()

    def stand_in_for_bcrypt() -> None:
        running.set()
        release.wait(30)

    async def request() -> None:
        async with auth_module.password_work_slot("login"):
            await auth_module._run_hash("login", stand_in_for_bcrypt)

    task = asyncio.create_task(request())
    await _wait_for(running.is_set, "the job to start")
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert auth_module._hash_in_flight["login"] == 1  # still held by the running job
    release.set()
    await _wait_for(lambda: auth_module._hash_in_flight["login"] == 0, "the slot to be released")


async def test_cancelled_queued_job_keeps_its_slot_until_dropped_and_skips_bcrypt():
    # A request cancelled while its job waits in the executor queue: the job is not
    # cancelled (a cancelled future counts as done while its work item still sits
    # in the queue); it is marked abandoned, keeps the slot until a worker dequeues
    # it, and the worker skips the bcrypt. So queued work never exceeds the slots.
    with _HeldLoginThread():
        ran = threading.Event()

        async def request() -> None:
            async with auth_module.password_work_slot("login"):
                await auth_module._run_hash("login", ran.set)

        task = asyncio.create_task(request())
        await _wait_for(lambda: auth_module._hash_in_flight["login"] == 1, "the slot to be taken")
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.sleep(0.05)
        assert auth_module._hash_in_flight["login"] == 1  # job still queued behind the hold
    await _wait_for(lambda: auth_module._hash_in_flight["login"] == 0, "the slot to be released")
    assert not ran.is_set()  # the worker dropped the abandoned job without running it


# ─── Lockout lease: check + record is no longer check-then-act ─────────────────

async def test_second_concurrent_login_for_same_email_is_refused(client: AsyncClient, db: AsyncSession):
    email = await _register(client)
    with _HeldLoginThread() as held:
        first = _login(client, email)
        await held.until_queued(1)  # first attempt holds the lease, verify queued
        second = await client.post("/auth/login", json={"email": email, "password": "WrongPass1!"})
    assert second.status_code == 429
    assert second.headers["retry-after"] == "1"
    assert (await first).status_code == 200
    # lease released: a later attempt is admitted again
    assert (await client.post("/auth/login", json={"email": email, "password": _PASSWORD})).status_code == 200


async def test_expired_lease_is_purged_and_its_late_release_spares_the_new_owner(redis_client):
    from fastapi import HTTPException

    from src.api.middleware.auth_hardening import BruteForceProtection as BF

    email = f"lease_{uuid.uuid4().hex[:8]}@test.bridgeleads.io"
    key = f"{BF._INFLIGHT_PREFIX}email:{_email_hmac(email)}"
    # A lease that expired (score in the past) inside a set that is still alive:
    # only score pruning, not the key's TTL, can free it.
    redis_client.zadd(key, {"stale-attempt": 1})
    redis_client.pexpire(key, 60_000)
    async with BF.attempt("10.1.1.2", email):  # stale lease pruned: admitted
        # the stale attempt "finishes" late: owner-only release of its own id
        from src.api.middleware.auth_hardening import _RELEASE_ATTEMPT_LUA, _get_redis
        await _get_redis().eval(_RELEASE_ATTEMPT_LUA, 2, f"{BF._INFLIGHT_PREFIX}ip:10.1.1.9", key, "stale-attempt")
        with pytest.raises(HTTPException) as refused:  # the new owner's lease survived
            async with BF.attempt("10.1.1.3", email):
                pass
        assert refused.value.status_code == 429
    assert redis_client.zcard(key) == 0  # and it released its own lease on exit


async def test_ip_holds_at_most_five_attempts_in_flight():
    from contextlib import AsyncExitStack

    from fastapi import HTTPException

    from src.api.middleware.auth_hardening import BruteForceProtection as BF

    ip = f"10.2.{uuid.uuid4().int % 250}.7"
    async with AsyncExitStack() as stack:
        for i in range(5):  # the documented per-IP cap, not read from the code under test
            await stack.enter_async_context(BF.attempt(ip, f"ip{i}_{uuid.uuid4().hex[:6]}@test.bridgeleads.io"))
        with pytest.raises(HTTPException) as refused:
            async with BF.attempt(ip, f"ip6_{uuid.uuid4().hex[:6]}@test.bridgeleads.io"):
                pass
        assert refused.value.status_code == 429


async def test_replayed_verify_link_is_refused_before_any_hash(client: AsyncClient, db: AsyncSession, monkeypatch):
    from src.api.routes.auth_helpers.tokens import _mint_verify_token
    from src.db import PendingRegistration

    monkeypatch.setattr(settings, "EMAIL_VERIFICATION_ENABLED", True)
    email = f"verify_{uuid.uuid4().hex[:8]}@test.bridgeleads.io"
    assert (await client.post("/auth/register", json={"email": email})).status_code == 200
    pending = (await db.execute(
        select(PendingRegistration).where(PendingRegistration.email_hmac == _email_hmac(email))
    )).scalars().one()
    token = _mint_verify_token(pending.id, pending.expires_at)
    body = {"token": token, "new_password": _PASSWORD, "first_name": "V", "last_name": "O"}
    assert (await client.post("/auth/verify-email", json=body)).status_code == 200
    # With no signup hash slots at all, a replay can only answer 400 if it never
    # asked for one (a request that needed a hash would get 503).
    monkeypatch.setattr(settings, "SIGNUP_HASH_SLOTS", 0)
    replay = await client.post("/auth/verify-email", json=body)
    assert replay.status_code == 400


# ─── Every other password check takes a login slot too ────────────────────────

_NEW_PASSWORD = "Another-Good-Pass-2!"


async def _signed_in(client: AsyncClient, db: AsyncSession) -> tuple[str, dict, str]:
    email = await _register(client)
    token = (await _login(client, email)).json()["access_token"]
    user_id = (await db.execute(select(User.id).where(User.email_hmac == _email_hmac(email)))).scalar_one()
    return email, {"Authorization": f"Bearer {token}"}, str(user_id)


def _password_request(path: str, user_id: str) -> dict:
    from src.api.routes.auth_helpers.tokens import _mint_reset_token
    return {
        "/auth/change-password": {"current_password": _PASSWORD, "new_password": _NEW_PASSWORD},
        "/auth/reset-password": {"token": _mint_reset_token(user_id, 0), "new_password": _NEW_PASSWORD},
        "/auth/mfa/disable": {"password": _PASSWORD, "code": "123456"},
        "/auth/email/change": {"new_email": f"new_{uuid.uuid4().hex[:8]}@test.bridgeleads.io",
                               "current_password": _PASSWORD},  # every _reauthenticate route
    }[path]


@pytest.mark.parametrize("path", [
    "/auth/change-password", "/auth/reset-password", "/auth/mfa/disable", "/auth/email/change"])
async def test_a_password_check_past_the_slots_is_refused_at_once(
        client: AsyncClient, db: AsyncSession, redis_client, monkeypatch, path):
    email, auth, user_id = await _signed_in(client, db)
    monkeypatch.setattr(settings, "LOGIN_HASH_SLOTS", 0)
    refused = await client.post(path, json=_password_request(path, user_id), headers=auth)
    assert refused.status_code == 503, refused.text
    assert refused.headers["retry-after"] == "5"
    # These pages show the detail as it is; "auth-busy" is only for signup's own retry.
    assert refused.json()["detail"] == auth_module.PASSWORD_BUSY
    # A busy refusal spends none of the account's guesses.
    assert not [k for k in redis_client.scan_iter("*")
                if f"reauth:{user_id}" in str(k) or f"mfa-user:{user_id}" in str(k)]
    monkeypatch.undo()
    assert (await _login(client, email)).status_code == 200  # the password did not change


async def test_a_queued_password_change_holds_its_slot_and_no_signup_slot(
        client: AsyncClient, db: AsyncSession, monkeypatch):
    email, auth, user_id = await _signed_in(client, db)
    other = await _register(client)
    monkeypatch.setattr(settings, "LOGIN_HASH_SLOTS", 1)
    path = "/auth/change-password"
    with _HeldLoginThread() as held:
        change = asyncio.create_task(client.post(path, json=_password_request(path, user_id), headers=auth))
        await held.until_queued(1)
        assert (await _login(client, other)).status_code == 503
        # Its new hash runs in the queue it holds a slot for, never the signup one.
        monkeypatch.setattr(auth_module, "_hash_pool", lambda kind, real=auth_module._hash_pool: (
            real(kind) if kind == "login" else pytest.fail("used the signup queue")))
    assert (await change).status_code == 204
    assert auth_module._hash_in_flight == {"signup": 0, "login": 0}
    renewed = await client.post("/auth/login", json={"email": email, "password": _NEW_PASSWORD})
    assert renewed.status_code == 200, renewed.text


# ─── No database connection is held while a password is checked ───────────────

async def audit_writes_done() -> None:
    await asyncio.gather(*list(security._audit_tasks))


@pytest_asyncio.fixture
async def request_pool(monkeypatch):
    """The API's own database pool, so a test can count the connections checked out."""
    engine = create_async_engine(settings.DATABASE_URL, **db_session.api_pool_args(5, 1.0))
    monkeypatch.setattr(db_session, "AsyncSessionLocal",
                        async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False))
    yield engine.pool
    await engine.dispose()


@pytest.mark.parametrize("path", [
    "/auth/change-password", "/auth/reset-password", "/auth/mfa/disable", "/auth/email/change"])
async def test_a_password_check_holds_no_database_connection(
        client: AsyncClient, db: AsyncSession, request_pool, monkeypatch, path):
    email, auth, user_id = await _signed_in(client, db)
    if path == "/auth/mfa/disable":
        await db.execute(update(User).where(User.id == user_id).values(mfa_enabled=True))
    else:  # a history row, so the reuse check hashes more than once
        db.add(PasswordHistory(user_id=user_id, password_hash=hash_password("An-0ld-Password!")))
    await db.commit()
    await audit_writes_done()
    held: list[int] = []
    real = auth_module._run_hash

    async def counted(*args):
        held.append(request_pool.checkedout())
        return await real(*args)

    monkeypatch.setattr(auth_module, "_run_hash", counted)
    r = await client.post(path, json=_password_request(path, user_id), headers=auth)
    assert r.status_code == {"/auth/change-password": 204, "/auth/reset-password": 200,
                             "/auth/mfa/disable": 400, "/auth/email/change": 202}[path], r.text
    assert held and set(held) == {0}


async def test_a_refresh_that_lost_the_race_waits_without_a_connection(
        client: AsyncClient, db: AsyncSession, request_pool, monkeypatch):
    from src.api.routes.auth_helpers import login

    email = await _register(client)
    body = {"refresh_token": (await _login(client, email)).json()["refresh_token"]}
    first = await client.post("/auth/refresh", json=body)
    assert first.status_code == 200
    await audit_writes_done()
    held: list[int] = []
    real = login._await_rotation_result

    async def counted(jti):
        held.append(request_pool.checkedout())
        return await real(jti)

    monkeypatch.setattr(login, "_await_rotation_result", counted)
    again = await client.post("/auth/refresh", json=body)
    assert again.json() == first.json()
    assert held == [0]


async def test_wrong_guesses_at_change_password_share_the_accounts_limit(
        client: AsyncClient, db: AsyncSession, monkeypatch):
    """Per account, not per address, and each one is on record."""
    email, auth, user_id = await _signed_in(client, db)
    path = "/auth/change-password"
    guess = {**_password_request(path, user_id), "current_password": "not-it"}
    addresses = iter(range(1, 100))  # a new address every time: only the account can stop it
    monkeypatch.setattr(sys.modules["src.api.middleware.rate_limit"], "client_ip",
                        lambda _request: f"10.0.0.{next(addresses)}")
    answers = [(await client.post(path, json=guess, headers=auth)).status_code for _ in range(9)]
    assert answers == [400] * 9
    # The same account's guesses through any other password check count too.
    await db.execute(update(User).where(User.id == user_id).values(mfa_enabled=True))
    await db.commit()
    other = _password_request("/auth/email/change", user_id) | {"current_password": "not-it"}
    assert (await client.post("/auth/email/change", json=other, headers=auth)).status_code == 400
    assert (await client.post("/auth/email/change", json=other, headers=auth)).status_code == 429
    mfa = _password_request("/auth/mfa/disable", user_id) | {"password": "not-it"}
    assert (await client.post("/auth/mfa/disable", json=mfa, headers=auth)).status_code == 429
    await audit_writes_done()
    recorded = (await db.execute(select(func.count()).select_from(AuditEvent).where(
        AuditEvent.user_id == user_id, AuditEvent.event == "reauth_failed"))).scalar_one()
    assert recorded == 10
