"""Customer webhooks: turn recorded events into deliveries and send them (Public API P4b).

``dispatch_webhooks`` (beat, every 15 s) fans events out to the owner's endpoints, returns
expired leases, and leases due deliveries; ``send_webhook`` makes one attempt. Both do
nothing while PUBLIC_API_ENABLED is off: that pauses sending, it does not discard events.

At least once, with a bounded number of attempts. A lease is a token: the dispatcher sets
one, the sender swaps it for its own before the POST, and only that second token can store
the outcome. So a message delivered twice sends once, and a sender that outlived its lease
changes nothing. A sender that dies after its POST is retried, so a receiver can see the
same ``webhook-id`` again and must drop repeats.

Locks: fan-out takes owner, endpoints, events; retention takes owner, events; settling takes
endpoint, delivery; the dispatcher takes deliveries with SKIP LOCKED. No lock is held across HTTP, so a request
already on its way still arrives after its endpoint or account is removed.

Counted for ops alerts (src/utils/ops_counters.py), tests left out: wh (attempts whose outcome
was stored), wh_ok, wh_retry (not the first attempt), wh_dead (given up), wh_first_n and
wh_first_ms (accepted at the first attempt, and the time since the event), and, tests
included, wh_unreadable (our copy of the URL or secret could not be read: nothing was sent,
so it is not in wh).

Never logged or stored: the URL, a secret, the receiver's headers or body. Host and a short
code only.
"""
from __future__ import annotations

import random
import socket
import ssl
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import requests
from billiard.exceptions import SoftTimeLimitExceeded
from sqlalchemy import (
    DateTime,
    Text,
    and_,
    bindparam,
    case,
    delete,
    exists,
    func,
    not_,
    or_,
    select,
    text,
    type_coerce,
    update,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import load_only

from src.api.public_keys import plan_allows_api
from src.config import settings
from src.db.models import User, WebhookDelivery, WebhookEndpoint, WebhookEvent, WebhookRequest
from src.db.session import system_sync_session
from src.utils import ops_counters
from src.utils import webhooks as wh
from src.utils.crypto import decrypt_field
from src.utils.logger import setup_logger
from src.utils.pinned_http import (
    DeadlineGuard,
    NoRedirectSession,
    is_blocked_destination,
    log_host,
    pinned_session,
)
from src.workers import app

_logger = setup_logger("worker.webhooks")

EVENT_SHARE = 100  # events per owner and turn
TICK_EVENTS = 2000  # events per dispatcher run
OWNER_BATCH = 200
FAN_OUT_S = 5  # leasing must still run well inside the 15 s tick
PURGE_S = 600
# shortcut: fixed caps sized for one 2-process `webhooks` worker; raise MAX_IN_FLIGHT with
# that worker's concurrency.
MAX_IN_FLIGHT = 4
MAX_IN_FLIGHT_PER_OWNER = 2
LEASE = timedelta(minutes=5)  # far above the sender's 45 s hard limit
HTTP_DEADLINE_S = 10
# An endpoint that took SLOW_S (or timed out) shares one place in flight with all the other slow
# ones for SLOW_FOR: a few servers that never answer once held every place, for everyone.
SLOW_S = 2
SLOW_FOR = timedelta(hours=1)
BACKOFF_S = (30, 120, 600, 3600, 21600, 43200, 86400)  # waits after attempts 1 to 7
MAX_ATTEMPTS = len(BACKOFF_S) + 1
TEST_EVENT = "webhook.test"  # one attempt, and no say in the endpoint's health
DISABLE_AFTER = timedelta(days=3)  # of nothing but failures; checked when one fails
RETENTION = timedelta(days=30)
_ADMISSION_LOCK = 7_140_198  # pg advisory key: one dispatcher leases at a time


def _owner_ok(user: User | None) -> bool:
    return (user is not None and user.is_active and user.deletion_state is None
            and plan_allows_api(user))


# ── dispatch ─────────────────────────────────────────────────────────────────

def _owner(owner_id: str):
    """The owner, with only what eligibility reads: an unreadable name or e-mail must not
    stop anyone's webhooks. Any other column raises instead of loading quietly."""
    return (select(User).where(User.id == owner_id).execution_options(populate_existing=True)
            .options(load_only(
                User.is_active, User.deletion_state, User.plan, User.pending_plan,
                User.quota_period_end, User.subscription_status, User.entitlement_grace_ends_at,
                User.entitlement_ends_at, raiseload=True)))


def _lock_owner(db, owner_id: str) -> User | None:
    """FOR KEY SHARE, before any webhook row, as account deletion does; None while that
    (or anything else holding the account) runs: its turn comes at the next tick."""
    return db.execute(_owner(owner_id).with_for_update(read=True, key_share=True, skip_locked=True)
                      ).scalar_one_or_none()


def _take_turns(db, owners: list, step, *, share: int, budget: int, seconds: float) -> int:
    """``step(db, owner, limit)`` for each owner in turn, at most ``share`` rows a turn, until
    nobody has a full share left or the row or time budget is spent. A large backlog waits
    for everyone's first turn, and one owner's failure is its own. Returns the rows done."""
    deadline = time.monotonic() + seconds
    total = 0
    while owners:
        more = []
        for owner_id in owners:
            limit = min(share, budget - total)
            if limit <= 0 or time.monotonic() >= deadline:
                return total  # the rest next time, oldest first
            try:
                db.execute(text("SET LOCAL lock_timeout = '2s'"))
                done = step(db, owner_id, limit)
                db.commit()
            except SoftTimeLimitExceeded:
                raise
            except Exception as exc:  # noqa: BLE001 - reported; the others still get theirs
                db.rollback()
                _logger.error("webhooks: %s failed for account %s: %s", step.__name__,
                              str(owner_id)[:8], type(exc).__name__)
                continue
            total += done
            if done == limit:
                more.append(owner_id)
        owners = more
    return total


# Owners with events to fan out, longest-waiting first. Each step jumps the index (198) to
# the next owner's oldest event: one probe per owner, never a scan of the backlog.
_WAITING_OWNERS = text("""
    WITH RECURSIVE owners AS (
        (SELECT user_id, created_at FROM webhook_events WHERE fanned_out_at IS NULL
          ORDER BY user_id, created_at LIMIT 1)
        UNION ALL
        SELECT n.user_id, n.created_at FROM owners o
         CROSS JOIN LATERAL (SELECT e.user_id, e.created_at FROM webhook_events e
                              WHERE e.fanned_out_at IS NULL AND e.user_id > o.user_id
                              ORDER BY e.user_id, e.created_at LIMIT 1) n
    )
    SELECT user_id FROM owners ORDER BY created_at, user_id LIMIT :owners
""")


def _fan_out(db) -> int:
    """Deliveries for the events not yet fanned out, one short transaction per turn.

    Every event is stamped, wanted or not, and names who it is for (204): a later upgrade,
    subscription or switching on never sends what happened before it."""
    owners = db.execute(_WAITING_OWNERS, {"owners": OWNER_BATCH}).scalars().all()
    db.rollback()
    return _take_turns(db, owners, _fan_out_owner, share=EVENT_SHARE, budget=TICK_EVENTS, seconds=FAN_OUT_S)


def _fan_out_owner(db, owner_id: str, limit: int) -> int:
    user = _lock_owner(db, owner_id)
    if user is None:
        return 0
    # Events before endpoints: an endpoint added in between must not miss an event that is
    # then stamped without it. What happens after this read waits for the next tick.
    waiting = db.execute(
        select(WebhookEvent.id)
        .where(WebhookEvent.user_id == owner_id, WebhookEvent.fanned_out_at.is_(None))
        .order_by(WebhookEvent.created_at).limit(limit)
    ).scalars().all()
    endpoints = db.execute(
        select(WebhookEndpoint.id, WebhookEndpoint.event_types, WebhookEndpoint.activation)
        .where(WebhookEndpoint.user_id == owner_id, WebhookEndpoint.enabled)
        .order_by(WebhookEndpoint.id).with_for_update(read=True)
    ).all() if _owner_ok(user) else []
    events = db.execute(
        select(WebhookEvent.id, WebhookEvent.type, WebhookEvent.recipients, WebhookEvent.created_at)
        .where(WebhookEvent.id.in_(waiting), WebhookEvent.fanned_out_at.is_(None))
        .with_for_update(skip_locked=True)
    ).all()
    oldest = db.execute(select(func.now())).scalar_one() - RETENTION  # older: stamped, never sent
    rows = [{"id": str(uuid.uuid4()), "user_id": owner_id, "event_id": ev.id, "endpoint_id": ep.id}
            for ev in events for ep in endpoints
            if ep.activation in ev.recipients and ev.type in ep.event_types and ev.created_at > oldest]
    if rows:
        db.execute(pg_insert(WebhookDelivery).values(rows).on_conflict_do_nothing())
    if events:
        db.execute(update(WebhookEvent).where(WebhookEvent.id.in_([e.id for e in events]))
                   .values(fanned_out_at=func.now()).execution_options(synchronize_session=False))
    return len(events)


# Each endpoint's oldest due rows come from its own index range (202), however long its
# backlog, so what waits for a slow endpoint never hides its owner's other rows. Everyone's
# first row goes before anyone's second, in random order, so accounts with a permanent backlog
# cannot shut the others out. The one place for slow endpoints, when free, is filled first.
_PICK = text("""
    WITH busy AS (
        SELECT d.user_id, count(*) AS n, count(*) FILTER (WHERE e.slow_until > now()) AS slow
          FROM webhook_deliveries d JOIN webhook_endpoints e ON e.id = d.endpoint_id
         WHERE d.status = 'sending' GROUP BY d.user_id
    ), due AS (
        SELECT q.id, q.next_attempt_at, e.user_id, coalesce(e.slow_until > now(), false) AS slow,
               coalesce(b.n, 0) AS n
          FROM webhook_endpoints e
          LEFT JOIN busy b USING (user_id)
         CROSS JOIN LATERAL (
            SELECT p.id, p.next_attempt_at FROM webhook_deliveries p
             WHERE p.endpoint_id = e.id AND p.status = 'pending' AND p.next_attempt_at <= now()
             ORDER BY p.next_attempt_at, p.id LIMIT :per_owner) q
         WHERE coalesce(b.n, 0) < :per_owner
    ), eligible AS (
        SELECT * FROM due WHERE NOT slow
        UNION ALL
        (SELECT * FROM (SELECT DISTINCT ON (user_id) * FROM due WHERE slow  -- one ticket per account
                         ORDER BY user_id, next_attempt_at, id) s
          WHERE NOT EXISTS (SELECT 1 FROM busy WHERE busy.slow > 0)
          ORDER BY random() LIMIT 1)
    ), ranked AS (
        SELECT id, slow, n + row_number() OVER (
                   PARTITION BY user_id ORDER BY slow DESC, next_attempt_at, id) AS slot
          FROM eligible)
    SELECT id FROM ranked WHERE slot <= :per_owner ORDER BY slow DESC, slot, random()
     LIMIT greatest(0, :total - (SELECT coalesce(sum(n), 0) FROM busy))
""")


def _lease(db) -> list[tuple[str, str]]:
    """Return expired leases, then lease due deliveries up to the caps."""
    if not db.execute(select(func.pg_try_advisory_xact_lock(_ADMISSION_LOCK))).scalar():
        db.rollback()
        return []  # another dispatcher is doing it
    expired = db.execute(
        select(WebhookDelivery.id)
        .where(WebhookDelivery.status == "sending", WebhookDelivery.claimed_at < func.now() - LEASE)
        .with_for_update(skip_locked=True)
    ).scalars().all()
    a_test = exists().where(WebhookEvent.id == WebhookDelivery.event_id, WebhookEvent.type == TEST_EVENT)
    # The sender may have died before it asked anyone, so one interruption does not spend the
    # last attempt; two in a row do. A test is never sent twice.
    left = case((and_(WebhookDelivery.attempts >= MAX_ATTEMPTS,
                      WebhookDelivery.last_error.is_distinct_from("interrupted")), MAX_ATTEMPTS - 1),
                else_=WebhookDelivery.attempts)
    spent = or_(left >= MAX_ATTEMPTS, and_(WebhookDelivery.attempts > 0, a_test))
    dead = 0
    for status, tried_all in (("exhausted", spent), ("pending", not_(spent))):
        # next_attempt_at stays: it is how long the delivery has really been due.
        attempts = db.execute(
            update(WebhookDelivery).where(WebhookDelivery.id.in_(expired), tried_all)
            .values(status=status, claimed_at=None, claim_token=None, last_error="interrupted", attempts=left)
            .returning(WebhookDelivery.attempts).execution_options(synchronize_session=False)
        ).scalars().all()
        dead += sum(n >= MAX_ATTEMPTS for n in attempts)  # a test gives up sooner: not counted
    if expired:
        _logger.warning("webhooks: %d expired lease(s) returned", len(expired))
    picked = db.execute(_PICK, {"per_owner": MAX_IN_FLIGHT_PER_OWNER, "total": MAX_IN_FLIGHT}).scalars().all()
    locked = db.execute(select(WebhookDelivery.id).where(
        WebhookDelivery.id.in_(picked), WebhookDelivery.status == "pending")
        .with_for_update(skip_locked=True)).scalars().all()
    leased = [(str(i), str(uuid.uuid4())) for i in locked]
    for delivery_id, token in leased:
        db.execute(update(WebhookDelivery).where(WebhookDelivery.id == delivery_id)
                   .values(status="sending", claim_token=token, claimed_at=func.now())
                   .execution_options(synchronize_session=False))
    db.commit()
    ops_counters.add({"wh_dead": dead})
    return leased


def _lease_and_queue(db) -> int:
    leased = _lease(db)
    for i, (delivery_id, token) in enumerate(leased):
        try:
            send_webhook.apply_async((delivery_id, token), retry=False,
                                     expires=int(LEASE.total_seconds()))
        except SoftTimeLimitExceeded:
            raise  # the leases expire and are returned
        except Exception as exc:  # noqa: BLE001 - broker down: hand back what was not queued
            _logger.error("webhooks: could not queue a delivery: %s", type(exc).__name__)
            for other_id, other_token in leased[i:]:
                db.execute(update(WebhookDelivery).where(
                    WebhookDelivery.id == other_id, WebhookDelivery.status == "sending",
                    WebhookDelivery.claim_token == other_token)
                    .values(status="pending", claimed_at=None, claim_token=None)
                    .execution_options(synchronize_session=False))
            db.commit()
            return i
    return len(leased)


@app.task(name="src.workers.webhooks.dispatch_webhooks", ignore_result=True)
def dispatch_webhooks() -> None:
    if not settings.PUBLIC_API_ENABLED:
        return
    with system_sync_session() as db:
        try:
            _fan_out(db)
        except SoftTimeLimitExceeded:
            raise
        except Exception as exc:  # noqa: BLE001 - must not stop what is already due
            db.rollback()
            _logger.error("webhooks: fan-out failed: %s", type(exc).__name__)
        _lease_and_queue(db)


# The trigger that records an event (197) gives up rather than hold up a run. Only what ended
# in the last half hour: subscribing now must not send yesterday's runs.
_MISSED = {
    "jobs": """
        UPDATE jobs SET status = status WHERE id IN (
            SELECT j.id FROM webhook_endpoints e JOIN jobs j ON j.user_id = e.user_id
             WHERE e.enabled AND j.trigger <> 'batch' AND j.status IN ('done', 'failed', 'cancelled')
               AND j.finished_at BETWEEN now() - interval '30 minutes' AND now() - interval '1 minute'
               AND (e.wanted_since ->> CASE j.status WHEN 'done' THEN 'run.completed' WHEN 'failed' THEN 'run.failed'
                                                     ELSE 'run.cancelled' END)::timestamptz <= j.finished_at
               AND NOT EXISTS (SELECT 1 FROM webhook_events v WHERE v.user_id = j.user_id
                                AND v.source_id = j.id AND v.type LIKE 'run.%')
             GROUP BY j.id ORDER BY j.finished_at LIMIT 200)""",
    "batch_runs": """
        UPDATE batch_runs SET status = status WHERE id IN (
            SELECT b.id FROM webhook_endpoints e JOIN batch_runs b ON b.user_id = e.user_id
             WHERE e.enabled AND b.status IN ('done', 'partial', 'failed')
               AND b.completed_at BETWEEN now() - interval '30 minutes' AND now() - interval '1 minute'
               AND (e.wanted_since ->> CASE b.status WHEN 'failed' THEN 'batch.failed'
                                                     ELSE 'batch.completed' END)::timestamptz <= b.completed_at
               AND NOT EXISTS (SELECT 1 FROM webhook_events v WHERE v.user_id = b.user_id
                                AND v.source_id = b.id AND v.type LIKE 'batch.%')
             GROUP BY b.id ORDER BY b.completed_at LIMIT 200)""",
}


@app.task(name="src.workers.webhooks.republish_missed_events", ignore_result=True)
def republish_missed_events() -> int:
    """Record the events of runs that ended without one. Returns the runs asked about."""
    if not settings.PUBLIC_API_ENABLED:
        return 0
    asked = 0
    with system_sync_session() as db:
        for table, statement in _MISSED.items():
            db.execute(text("SELECT set_config('app.webhook_republish', 'on', true)"))
            n = db.execute(text(statement)).rowcount
            db.commit()
            asked += n
            if n:
                _logger.warning("webhooks: %d %s ended without an event; recorded again", n, table)
        if asked:  # now: dated when their runs ended, they would read as a backlog
            _fan_out(db)
    return asked


# ── one attempt ──────────────────────────────────────────────────────────────

@dataclass(repr=False)  # holds the URL and signing secrets
class _Attempt:
    delivery_id: str
    token: str
    number: int
    endpoint_id: str
    url_ciphertext: str
    url: str | None = None
    secrets: tuple[str, ...] = ()
    message_id: str = ""
    body: bytes = b""
    test: bool = False
    took: float | None = None  # seconds the attempt held its place; None: no URL to ask
    first: bool = False  # of its automatic attempts; a manual retry (201) starts at 1 again
    event_at: datetime | None = None


def _refusal(event: WebhookEvent, endpoint, user: User | None) -> str | None:
    if not _owner_ok(user):
        return "account_not_eligible"
    # An address nobody has proved is theirs gets the test that proves it, and nothing else.
    if not endpoint.enabled and not (event.type == TEST_EVENT and endpoint.verified_at is None):
        return "endpoint_disabled"
    # A test event is addressed to one endpoint, never subscribed to.
    if event.type != TEST_EVENT and event.type not in endpoint.event_types:
        return "not_subscribed"
    return None


def _begin(db, delivery_id: str, token: str) -> _Attempt | None:
    """Swap the dispatcher's token for our own and count the attempt; None: nothing to send.

    The swap is what makes a redelivered message harmless: its token matches nothing."""
    mine = str(uuid.uuid4())
    row = db.execute(
        update(WebhookDelivery).where(
            WebhookDelivery.id == delivery_id, WebhookDelivery.status == "sending",
            WebhookDelivery.claim_token == token, WebhookDelivery.attempts < MAX_ATTEMPTS,
            WebhookDelivery.claimed_at >= func.now() - LEASE)  # expired: recovery's, not ours
        .values(claim_token=mine, claimed_at=func.now(), attempts=WebhookDelivery.attempts + 1)
        .returning(WebhookDelivery.attempts, WebhookDelivery.endpoint_id, WebhookDelivery.event_id,
                   WebhookDelivery.user_id, WebhookDelivery.retried_at)
        .execution_options(synchronize_session=False)
    ).one_or_none()
    if row is None:
        db.rollback()
        return None
    # Ciphertext, in one read: the URL sent to and the URL compared at the end are the same.
    endpoint = db.execute(select(
        WebhookEndpoint.enabled, WebhookEndpoint.verified_at, WebhookEndpoint.event_types,
        WebhookEndpoint.prev_secret_expires_at,
        *(type_coerce(getattr(WebhookEndpoint, c), Text).label(c) for c in ("url", "secret", "prev_secret")),
    ).where(WebhookEndpoint.id == row.endpoint_id)).one()
    event = db.get(WebhookEvent, row.event_id)
    user = db.execute(_owner(row.user_id)).scalar_one_or_none()
    attempt = _Attempt(delivery_id, mine, row.attempts, str(row.endpoint_id), endpoint.url)
    refusal = _refusal(event, endpoint, user)
    if refusal:
        db.execute(update(WebhookDelivery).where(WebhookDelivery.id == delivery_id).values(
            status="cancelled", claimed_at=None, claim_token=None, last_error=refusal,
            attempts=WebhookDelivery.attempts - 1).execution_options(synchronize_session=False))
        db.commit()
        return None
    keys = [endpoint.secret]
    if endpoint.prev_secret and endpoint.prev_secret_expires_at > datetime.now(UTC):
        keys.append(endpoint.prev_secret)
    try:
        attempt.url, attempt.secrets = decrypt_field(endpoint.url), tuple(map(decrypt_field, keys))
    except Exception as exc:  # noqa: BLE001 - a counted failure, not a crash loop
        attempt.url = None
        _logger.error("webhook %s: endpoint unreadable: %s", delivery_id[:8], type(exc).__name__)
    attempt.test = event.type == TEST_EVENT
    attempt.first = row.attempts == 1 and row.retried_at is None
    attempt.event_at = event.created_at
    attempt.message_id = wh.event_public_id(event.id)
    # The code goes to the address and nowhere else: the delivery history leaves it out.
    proof = {"verification_code": wh.verification_code(row.endpoint_id)} if endpoint.verified_at is None else {}
    attempt.body = wh.event_body(event.type, event.created_at, event.data | proof)
    db.commit()
    return attempt


def _failure_code(exc: BaseException) -> str:
    """A short code for a request that got no usable answer. Never the exception's text."""
    if is_blocked_destination(exc):
        return "blocked_address"
    seen: set[int] = set()
    stack: list[object] = [exc]
    while stack:
        cur = stack.pop()
        if not isinstance(cur, BaseException) or id(cur) in seen:
            continue
        seen.add(id(cur))
        if isinstance(cur, socket.gaierror):
            return "dns"
        if isinstance(cur, (ssl.SSLError, requests.exceptions.SSLError)):
            return "tls"
        if isinstance(cur, (TimeoutError, requests.Timeout)):
            return "timeout"
        stack.extend((cur.__cause__, cur.__context__, getattr(cur, "reason", None), *cur.args))
    if isinstance(exc, requests.RequestException):
        return "connection"
    return "invalid_url" if isinstance(exc, ValueError) else "error"


def _post(attempt: _Attempt) -> tuple[int | None, str | None]:
    """(status, error code). The answer's body is never read."""
    deadline = time.monotonic() + HTTP_DEADLINE_S
    if attempt.url is None:
        return None, "endpoint_unreadable"
    timestamp = str(int(time.time()))
    try:
        signature = wh.sign(list(attempt.secrets), attempt.message_id, timestamp, attempt.body)
    except ValueError:
        _logger.error("webhook %s: malformed signing secret", attempt.delivery_id[:8])
        return None, "endpoint_unreadable"
    try:
        with DeadlineGuard(deadline) as guard:
            guard.within(wh.check_url, attempt.url)  # policy and DNS, inside the deadline
            with pinned_session(session_cls=NoRedirectSession) as session, session.post(
                attempt.url, data=attempt.body, stream=True, allow_redirects=False,
                timeout=HTTP_DEADLINE_S,
                headers={"Content-Type": "application/json", "User-Agent": "BridgeLeads-Webhooks/1.0",
                         "webhook-id": attempt.message_id, "webhook-timestamp": timestamp,
                         "webhook-signature": signature},
            ) as response:
                return response.status_code, None
    except SoftTimeLimitExceeded:
        raise  # the lease expires and the delivery is retried
    except Exception as exc:  # noqa: BLE001 - whatever a receiver can cause is a failed attempt
        code = _failure_code(exc)
        # The guard ends a stuck request by closing its socket, which reads as a lost connection.
        return None, "timeout" if code == "connection" and time.monotonic() >= deadline else code


def _settle(db, attempt: _Attempt, status: int | None, code: str | None) -> str | None:
    """Store the outcome, if the lease is still ours. Endpoint first, then delivery."""
    endpoint = db.execute(
        select(WebhookEndpoint.enabled, WebhookEndpoint.verified_at, WebhookEndpoint.failing_since,
               WebhookEndpoint.slow_until,
               type_coerce(WebhookEndpoint.url, Text).label("url"))
        .where(WebhookEndpoint.id == attempt.endpoint_id).with_for_update(key_share=True)
    ).one_or_none()
    if endpoint is None:  # deleted while the request was out, its deliveries with it
        db.rollback()
        return None
    now = datetime.now(UTC)
    ok = status is not None and 200 <= status < 300
    gone = status == 410
    # An answer from the old address says nothing about a new one, and nothing here ever
    # turns a disabled endpoint back on. Neither does a test's answer: passing tests must not
    # keep an endpoint alive that fails every real event.
    unchanged = (endpoint.enabled or endpoint.verified_at is None) and endpoint.url == attempt.url_ciphertext
    current = unchanged and not attempt.test
    since = endpoint.failing_since or now
    disable = None
    if current and not ok:
        disable = "gone" if gone else "failing" if now - since >= DISABLE_AFTER else None
    values: dict = {"claimed_at": None, "claim_token": None, "last_status_code": status,
                    "last_error": None if ok else code or ("redirect" if 300 <= status < 400 else "http_status")}
    if ok:
        values |= {"status": "delivered", "delivered_at": now}
    elif gone or attempt.test or attempt.number >= MAX_ATTEMPTS:
        values |= {"status": "exhausted"}
    elif disable:
        values |= {"status": "cancelled"}  # with the rest of what it owes (199's trigger)
    else:
        wait = BACKOFF_S[attempt.number - 1] * random.uniform(0.8, 1.2)  # noqa: S311 - jitter
        values |= {"status": "pending", "next_attempt_at": now + timedelta(seconds=wait)}
    stored = db.execute(
        update(WebhookDelivery).where(
            WebhookDelivery.id == attempt.delivery_id, WebhookDelivery.status == "sending",
            WebhookDelivery.claim_token == attempt.token)
        .values(**values).execution_options(synchronize_session=False)
    ).rowcount
    if not stored:
        db.rollback()
        _logger.warning("webhook %s: outcome not stored; the delivery moved on", attempt.delivery_id[:8])
        return None
    if disable:
        _logger.warning("webhook endpoint %s disabled: %s", attempt.endpoint_id[:8], disable)
    learned: dict = {"enabled": False, "disabled_reason": disable} if disable else {}
    if current and (disable or (None if ok else since) != endpoint.failing_since):
        learned["failing_since"] = None if ok else since
    if current and not ok and code != "endpoint_unreadable":  # that one has its own alert
        learned["last_failed_at"] = now
    if unchanged and attempt.took is not None:  # a test counts: it says how fast the server is
        if attempt.took >= SLOW_S:
            learned["slow_until"] = now + SLOW_FOR
        elif status is not None and endpoint.slow_until:  # a quick answer, not a quick failure
            learned["slow_until"] = None
    if learned:
        db.execute(update(WebhookEndpoint).where(WebhookEndpoint.id == attempt.endpoint_id)
                   .values(**learned).execution_options(synchronize_session=False))
    db.commit()
    return values["status"]


def _count(attempt: _Attempt, code: str | None, outcome: str | None) -> None:
    unreadable = code == "endpoint_unreadable"
    fields = {"wh_unreadable": unreadable}
    if outcome is not None and not attempt.test:
        ok = outcome == "delivered"
        sent = not unreadable
        fields |= {"wh": sent, "wh_ok": ok, "wh_retry": sent and not attempt.first,
                   "wh_dead": outcome == "exhausted"}
        if ok and attempt.first:
            waited = datetime.now(UTC) - attempt.event_at
            fields |= {"wh_first_n": 1, "wh_first_ms": max(0, int(waited.total_seconds() * 1000))}
    ops_counters.add(fields)


@app.task(name="src.workers.webhooks.send_webhook", ignore_result=True,
          soft_time_limit=30, time_limit=45)
def send_webhook(delivery_id: str, token: str) -> None:
    """One attempt. Retries are the database's (next_attempt_at), never Celery's."""
    if not settings.PUBLIC_API_ENABLED:
        return
    code = outcome = None
    with system_sync_session() as db:
        attempt = _begin(db, delivery_id, token)
        if attempt is not None:
            asked = time.monotonic()
            status, code = _post(attempt)
            if attempt.url is not None:
                attempt.took = time.monotonic() - asked
            outcome = _settle(db, attempt, status, code)
            _logger.info("webhook %s attempt %d to %s: %s %s", delivery_id[:8], attempt.number,
                         log_host(attempt.url), status or code, outcome or "not stored")
            _count(attempt, code, outcome)
        _lease_and_queue(db)  # fill the freed slot now, not at the next tick


# ── retention and monitoring ─────────────────────────────────────────────────

def _expired(owner_id: str | None = None):
    """Events past retention with nothing left to deliver. Never fanned out counts as that:
    the public API was off all along, and nobody wants month-old news when it returns."""
    active = exists().where(WebhookDelivery.event_id == WebhookEvent.id,
                            WebhookDelivery.status.in_(("pending", "sending")))
    return [WebhookEvent.created_at < func.now() - RETENTION, ~active, *([WebhookEvent.user_id == owner_id] if owner_id else [])]


def _purge_owner(db, owner_id: str, batch: int) -> int:
    """One batch. The account first: deleting an event locks its deliveries, which account
    deletion reaches from the other side."""
    if _lock_owner(db, owner_id) is None:
        return 0
    ids = db.execute(select(WebhookEvent.id).where(*_expired(owner_id))
                     .order_by(WebhookEvent.created_at).limit(batch).with_for_update(skip_locked=True)
                     ).scalars().all()
    if ids:
        # Asked again now that the rows are held: one fanned out meanwhile owes deliveries.
        db.execute(delete(WebhookEvent).where(WebhookEvent.id.in_(ids), *_expired(owner_id))
                   .execution_options(synchronize_session=False))
    return len(ids)


def _purge_owner_requests(db, owner_id: str, _batch: int) -> int:
    """The account's expired Idempotency-Key records. All of them: they are few."""
    if _lock_owner(db, owner_id) is None:
        return 0
    db.execute(WebhookRequest.__table__.delete().where(
        WebhookRequest.user_id == owner_id, WebhookRequest.created_at < func.now() - RETENTION))
    return 0  # nothing left for a second turn


@app.task(name="src.workers.webhooks.purge_webhook_history", ignore_result=True)
def purge_webhook_history(batch: int = 1000, budget: int = 500_000) -> int:
    """Delete events over 30 days old and their deliveries, never one still being delivered."""
    with system_sync_session() as db:
        owners = db.execute(
            select(WebhookEvent.user_id).where(*_expired()).group_by(WebhookEvent.user_id)
            .order_by(func.min(WebhookEvent.created_at), WebhookEvent.user_id)).scalars().all()
        db.rollback()
        deleted = _take_turns(db, owners, _purge_owner, share=batch, budget=budget, seconds=PURGE_S)
        owners = db.execute(select(WebhookRequest.user_id).distinct().where(
            WebhookRequest.created_at < func.now() - RETENTION)).scalars().all()
        db.rollback()
        _take_turns(db, owners, _purge_owner_requests, share=1, budget=1, seconds=60)
    _logger.info("webhooks: %d event(s) past retention deleted", deleted)
    return deleted


def backlog_ages() -> dict[str, float]:
    """Seconds the oldest event has waited for fan-out, and the oldest delivery since due."""
    with system_sync_session() as db:
        row = db.execute(text("""
            SELECT extract(epoch FROM now() - (SELECT min(created_at) FROM webhook_events
                                                WHERE fanned_out_at IS NULL)) AS event,
                   extract(epoch FROM now() - least(
                       (SELECT min(next_attempt_at) FROM webhook_deliveries WHERE status = 'pending'),
                       (SELECT min(next_attempt_at) FROM webhook_deliveries WHERE status = 'sending'))) AS delivery
        """)).one()
    return {k: float(v or 0) for k, v in row._mapping.items()}


def last_hour(until: datetime) -> dict[str, int]:
    """Events created in the hour to ``until`` (where the counters' hour ends), endpoints failing now, and the accounts whose
    endpoints began failing within it (many at once points at us, not at them). A failure in the
    minutes since ``until`` counts as the hour's: only the latest is kept, and a steady one is always newer."""
    with system_sync_session() as db:
        row = db.execute(text("""
            SELECT (SELECT count(*) FROM webhook_events
                     WHERE created_at >= :until - interval '1 hour' AND created_at < :until AND type <> :test) AS events,
                   count(*) FILTER (WHERE enabled AND failing_since IS NOT NULL) AS failing_endpoints,
                   count(DISTINCT user_id) FILTER (  -- a success clears failing_since; being switched off does not
                       WHERE failing_since IS NOT NULL AND last_failed_at >= :until - interval '1 hour') AS failing_accounts,
                   count(DISTINCT user_id) FILTER (
                       WHERE enabled AND failing_since >= :until - interval '1 hour' AND failing_since < :until) AS newly_failing_accounts
              FROM webhook_endpoints
        """).bindparams(bindparam("until", until, DateTime(timezone=True))), {"test": TEST_EVENT}).one()
    return dict(row._mapping)
