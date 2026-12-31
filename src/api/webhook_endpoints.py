"""Customer webhook endpoints: create, list, change, delete, rotate the secret, history (P4c).

One implementation for the dashboard routes and /api/v1. Callers commit. Every change
takes the account row FOR NO KEY UPDATE first (an ending run can still record its event) (for an API key, the key next), then the endpoint: the order fan-out,
retention and account deletion use (src/workers/webhooks.py).

The URL can hold a credential, so nothing here ever returns more than its origin, and it
never changes: a new address is a new endpoint. The signing secret is returned once, by
create and rotate. After a downgrade an account can still see, narrow, switch off and
delete its endpoints, but not add to what they receive.

An endpoint is off, and gets tests only, until its owner gives back the code a test carried
(210): it proves they receive at that address.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from urllib.parse import urlsplit

from sqlalchemy import Text, delete, func, insert, literal, select, tuple_, type_coerce, update
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.concurrency import run_in_threadpool

from src.api import public_keys as pk
from src.config import settings
from src.db.models import User, WebhookDelivery, WebhookEndpoint, WebhookEvent, WebhookRequest
from src.utils import webhooks as wh
from src.utils.crypto import blind_index, decrypt_field
from src.utils.logger import setup_logger
from src.utils.pinned_http import run_within

_logger = setup_logger("api.webhook_endpoints")

MAX_ENDPOINTS = 5  # per account, switched-off ones included
ROTATION_OVERLAP = timedelta(hours=24)
_URL_CHECK_S = 5
_BUSY = "Too many checks right now. Try again in a moment."
# A resolver that hangs keeps its thread past the time limit: cap how many can pile up.
_url_checks = threading.BoundedSemaphore(8)

Refused = pk.KeyRefusedError
# Who asks: the session's credential generation, or the id of the API key.
By = int | str


async def _lock_account(db: AsyncSession, user_id: str, by: By) -> User:
    if isinstance(by, str):
        return await pk.lock_presenting_key(db, user_id, by, "webhooks:write")
    return await pk.lock_owner(db, user_id, by, entitled=False)


async def _commit_soon(db: AsyncSession) -> None:
    """Held open past a minute, this transaction could be sent a run that ended before it
    committed (205): the database gives it up long before that."""
    await db.execute(select(func.set_config("statement_timeout", "5s", True),
                            func.set_config("idle_in_transaction_session_timeout", "5s", True)))


@dataclass(frozen=True)
class Endpoint:
    """What an endpoint may show. Never the full URL, never a secret."""
    id: str
    url_origin: str | None  # None: stored value unreadable; it can still be deleted
    description: str | None
    event_types: list[str]
    enabled: bool
    disabled_reason: str | None
    verified_at: datetime | None
    failing_since: datetime | None
    previous_secret_expires_at: datetime | None
    created_at: datetime


def url_origin(ciphertext: str) -> str | None:
    """Scheme and host of a stored URL, None if it cannot be read."""
    try:
        parts = urlsplit(decrypt_field(ciphertext))
        host = parts.hostname
        return f"{parts.scheme}://{f'[{host}]' if ':' in host else host}" if host else None
    except Exception as exc:  # noqa: BLE001 - one bad row must not hide the others
        _logger.error("webhook endpoint URL unreadable: %s", type(exc).__name__)
        return None


# Signing secrets are not read at all, and the URL as ciphertext, decrypted for its origin.
_COLUMNS = (
    WebhookEndpoint.id, type_coerce(WebhookEndpoint.url, Text).label("url"), WebhookEndpoint.description,
    WebhookEndpoint.event_types, WebhookEndpoint.enabled, WebhookEndpoint.disabled_reason,
    WebhookEndpoint.verified_at, WebhookEndpoint.failing_since, WebhookEndpoint.prev_secret_expires_at,
    WebhookEndpoint.created_at,
)


def _view(row) -> Endpoint:
    overlap = row.prev_secret_expires_at
    return Endpoint(
        id=str(row.id), url_origin=url_origin(row.url), description=row.description,
        event_types=sorted(row.event_types), enabled=row.enabled,
        disabled_reason=row.disabled_reason, verified_at=row.verified_at, failing_since=row.failing_since,
        previous_secret_expires_at=overlap if overlap and overlap > datetime.now(UTC) else None,
        created_at=row.created_at)


def require_entitled(user: User) -> None:
    """Webhooks are on and the plan has them."""
    if not settings.PUBLIC_API_ENABLED:
        raise Refused("unavailable", "Webhooks are not available.")
    if not pk.plan_allows_api(user):
        raise Refused("plan", pk.no_access_message(user))


async def _locked(db: AsyncSession, user_id: str, endpoint_id: str):
    row = (await db.execute(
        select(*_COLUMNS).where(WebhookEndpoint.id == endpoint_id, WebhookEndpoint.user_id == user_id)
        .with_for_update())).one_or_none()
    if row is None:
        raise Refused("not_found", "Webhook endpoint not found.")
    return row


@dataclass(frozen=True)
class Retry:
    """An API client's Idempotency-Key and a keyed fingerprint of what it asked for."""
    key: str
    fingerprint: str

    @classmethod
    def of(cls, key: str, **request) -> Retry:
        # Keyed, because the URL can hold a guessable credential.
        payload = json.dumps(request, sort_keys=True, separators=(",", ":"))
        return cls(key, blind_index(hashlib.sha256(payload.encode()).hexdigest()))


async def replay(db: AsyncSession, user_id: str, retry: Retry) -> Endpoint | None:
    """The endpoint an earlier request with this key was about; None when there was none.
    Never the secret: that was in the first answer only."""
    seen = (await db.execute(select(WebhookRequest.fingerprint, WebhookRequest.endpoint_id).where(
        WebhookRequest.user_id == user_id, WebhookRequest.idempotency_key == retry.key))).one_or_none()
    if seen is None:
        return None
    if seen.fingerprint != retry.fingerprint:
        raise Refused("idempotency_key_reused",
                      "This Idempotency-Key was already used for a different request.")
    try:
        return await get_endpoint(db, user_id, seen.endpoint_id)
    except Refused:
        raise Refused("endpoint_deleted", "The webhook endpoint this Idempotency-Key was used "
                      "for has been deleted.") from None


async def _remember(db: AsyncSession, user_id: str, retry: Retry, endpoint_id: str) -> None:
    await db.execute(insert(WebhookRequest.__table__).values(
        user_id=user_id, idempotency_key=retry.key, fingerprint=retry.fingerprint,
        endpoint_id=endpoint_id))


async def get_endpoint(db: AsyncSession, user_id: str, endpoint_id: str) -> Endpoint:
    row = (await db.execute(select(*_COLUMNS).where(
        WebhookEndpoint.id == endpoint_id, WebhookEndpoint.user_id == user_id))).one_or_none()
    if row is None:
        raise Refused("not_found", "Webhook endpoint not found.")
    return _view(row)


async def list_endpoints(db: AsyncSession, user_id: str) -> list[Endpoint]:
    rows = (await db.execute(
        select(*_COLUMNS).where(WebhookEndpoint.user_id == user_id)
        .order_by(WebhookEndpoint.created_at.desc(), WebhookEndpoint.id))).all()
    return [_view(r) for r in rows]


def _check_url(url: str) -> None:
    if not _url_checks.acquire(blocking=False):
        raise Refused("busy", _BUSY)

    started = False

    def check() -> None:  # frees its slot when the lookup ends, not when we stop waiting
        nonlocal started
        started = True
        try:
            wh.check_url(url)
        finally:
            _url_checks.release()

    try:
        run_within(time.monotonic() + _URL_CHECK_S, check)
    except RuntimeError:  # no thread to be had: check() never ran, so the slot is ours to free
        if started:
            raise
        _url_checks.release()
        raise Refused("busy", _BUSY) from None


async def check_url(url: str) -> None:
    """Refuse a URL that may not receive webhooks. Resolves DNS: call it in no transaction.

    One answer for every reason, so it does not say what a name resolves to. The address
    is checked again, and pinned, at every send."""
    try:
        await run_in_threadpool(_check_url, url)
    except (ValueError, OSError):  # TimeoutError included
        raise Refused("invalid_webhook_url", "Use a public https:// address on port 443, "
                      "without a user name, password or fragment.") from None


async def create_endpoint(db: AsyncSession, user_id: str, *, url: str, event_types: list[str],
                          description: str | None, by: By,
                          retry: Retry | None = None) -> tuple[Endpoint, str | None]:
    """Add an endpoint; returns it and its signing secret (None: ``retry`` already did it).
    ``url`` has passed check_url."""
    user = await _lock_account(db, user_id, by)
    # The same request's twin may have committed while this one waited.
    if retry and (found := await replay(db, user_id, retry)) is not None:
        return found, None
    require_entitled(user)
    held = (await db.execute(select(func.count()).select_from(WebhookEndpoint)
                             .where(WebhookEndpoint.user_id == user_id))).scalar_one()
    if held >= MAX_ENDPOINTS:
        raise Refused("endpoint_limit", f"An account can have at most {MAX_ENDPOINTS} webhook endpoints.")
    endpoint_id, secret = str(uuid.uuid4()), wh.new_secret()
    await _commit_soon(db)
    # Core, not the ORM: the app role may set these columns only (199).
    await db.execute(insert(WebhookEndpoint.__table__).values(
        id=endpoint_id, user_id=user_id, url=url, description=description,
        event_types=event_types, secret=secret))
    if retry:
        await _remember(db, user_id, retry, endpoint_id)
    return await get_endpoint(db, user_id, endpoint_id), secret


async def update_endpoint(db: AsyncSession, user_id: str, endpoint_id: str, changes: dict, *,
                          by: By) -> Endpoint:
    """Apply description / event_types / enabled together or not at all."""
    user = await _lock_account(db, user_id, by)
    row = await _locked(db, user_id, endpoint_id)
    values = dict(changes)
    enabling = values.get("enabled") is True and not row.enabled
    if enabling or not set(values.get("event_types", ())) <= set(row.event_types):
        require_entitled(user)
    if enabling:
        if row.verified_at is None:
            raise Refused("endpoint_unverified", "Verify this webhook endpoint before switching it on.")
        values |= {"disabled_reason": None, "failing_since": None}
    elif values.get("enabled") is False and row.enabled:
        values["disabled_reason"] = "user"  # 199's trigger cancels what it still owes
    await _commit_soon(db)
    await db.execute(update(WebhookEndpoint).where(
        WebhookEndpoint.id == endpoint_id, WebhookEndpoint.user_id == user_id)
        .values(**values).execution_options(synchronize_session=False))
    return await get_endpoint(db, user_id, endpoint_id)


async def verify_endpoint(db: AsyncSession, user_id: str, endpoint_id: str, code: str, *,
                          by: By) -> Endpoint:
    """Switch an endpoint on for the first time, for the code its test carried. One that is
    verified already is left as it is."""
    row = await _sendable(db, user_id, endpoint_id, by)
    if row.verified_at is None:
        if not hmac.compare_digest(code.strip().encode(), wh.verification_code(endpoint_id).encode()):
            raise Refused("invalid_verification_code", "That is not the code this endpoint was sent. "
                          "Send a test and use the verification_code in its body.")
        await _commit_soon(db)
        await db.execute(update(WebhookEndpoint).where(
            WebhookEndpoint.id == endpoint_id, WebhookEndpoint.user_id == user_id)
            .values(verified_at=func.now(), enabled=True, disabled_reason=None, failing_since=None)
            .execution_options(synchronize_session=False))
    return await get_endpoint(db, user_id, endpoint_id)


async def delete_endpoint(db: AsyncSession, user_id: str, endpoint_id: str, *,
                          by: By) -> None:
    """Remove it with its delivery history. A request already on its way still arrives."""
    await _lock_account(db, user_id, by)
    await _locked(db, user_id, endpoint_id)
    await db.execute(delete(WebhookEndpoint).where(
        WebhookEndpoint.id == endpoint_id, WebhookEndpoint.user_id == user_id)
        .execution_options(synchronize_session=False))


async def rotate_secret(db: AsyncSession, user_id: str, endpoint_id: str, *,
                        by: By, retry: Retry | None = None) -> tuple[Endpoint, str | None]:
    """A new secret; the one it replaces also signs for 24 hours. Only the last two ever
    sign, so rotating again drops the oldest at once: an API retry must not count as one.
    A None secret: ``retry`` already did it."""
    user = await _lock_account(db, user_id, by)
    if retry and (found := await replay(db, user_id, retry)) is not None:
        return found, None
    require_entitled(user)
    await _locked(db, user_id, endpoint_id)
    secret = wh.new_secret()
    await db.execute(update(WebhookEndpoint).where(
        WebhookEndpoint.id == endpoint_id, WebhookEndpoint.user_id == user_id)
        .values(prev_secret=WebhookEndpoint.secret,
                prev_secret_expires_at=datetime.now(UTC) + ROTATION_OVERLAP, secret=secret)
        .execution_options(synchronize_session=False))
    if retry:
        await _remember(db, user_id, retry, endpoint_id)
    return await get_endpoint(db, user_id, endpoint_id), secret


# ── delivery history ─────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Delivery:
    id: str
    event_id: str
    event_type: str
    status: str
    attempts: int
    last_status_code: int | None
    last_error: str | None
    next_attempt_at: datetime | None
    delivered_at: datetime | None
    retried_at: datetime | None
    created_at: datetime


# Named columns: the app role may not read a lease (200).
_HISTORY = (
    WebhookDelivery.id, WebhookDelivery.event_id, WebhookEvent.type.label("event_type"),
    WebhookDelivery.status, WebhookDelivery.attempts, WebhookDelivery.last_status_code,
    WebhookDelivery.last_error, WebhookDelivery.next_attempt_at, WebhookDelivery.delivered_at,
    WebhookDelivery.retried_at, WebhookDelivery.created_at,
)


def _history(user_id: str, endpoint_id: str, *columns):
    return (select(*columns)
            .join(WebhookEvent, (WebhookEvent.id == WebhookDelivery.event_id)
                  & (WebhookEvent.user_id == WebhookDelivery.user_id))
            .where(WebhookDelivery.user_id == user_id, WebhookDelivery.endpoint_id == endpoint_id))


def _delivery(row) -> Delivery:
    fields = {c.key: getattr(row, c.key) for c in _HISTORY}
    return Delivery(**{**fields, "id": str(row.id), "event_id": wh.event_public_id(row.event_id),
                       # The row keeps the last due time after it ends; only a pending one is due.
                       "next_attempt_at": row.next_attempt_at if row.status == "pending" else None})


async def list_deliveries(db: AsyncSession, user_id: str, endpoint_id: str, *, limit: int,
                          status: str | None = None,
                          before: tuple[datetime, str] | None = None) -> tuple[list[Delivery], bool]:
    """Newest first, and whether there are more."""
    if (await db.execute(select(WebhookEndpoint.id).where(
            WebhookEndpoint.id == endpoint_id, WebhookEndpoint.user_id == user_id))).first() is None:
        raise Refused("not_found", "Webhook endpoint not found.")
    query = _history(user_id, endpoint_id, *_HISTORY)
    if status is not None:
        query = query.where(WebhookDelivery.status == status)
    if before is not None:
        when, row_id = before
        query = query.where(tuple_(WebhookDelivery.created_at, WebhookDelivery.id) < tuple_(
            literal(when, WebhookDelivery.created_at.type), literal(row_id, WebhookDelivery.id.type)))
    rows = (await db.execute(query.order_by(
        WebhookDelivery.created_at.desc(), WebhookDelivery.id.desc()).limit(limit + 1))).all()
    return [_delivery(r) for r in rows[:limit]], len(rows) > limit


async def read_delivery(db: AsyncSession, user_id: str, endpoint_id: str,
                        delivery_id: str) -> tuple[Delivery, str]:
    """One delivery and the body its requests carry (a cancelled one may have sent none),
    without the verification code of a test."""
    row = (await db.execute(
        _history(user_id, endpoint_id, *_HISTORY, WebhookEvent.data,
                 WebhookEvent.created_at.label("event_at"))
        .where(WebhookDelivery.id == delivery_id))).one_or_none()
    if row is None:
        raise Refused("not_found", "Webhook delivery not found.")
    return _delivery(row), wh.event_body(row.event_type, row.event_at, row.data).decode("utf-8")


# ── test sends and manual retries ────────────────────────────────────────────

async def _sendable(db: AsyncSession, user_id: str, endpoint_id: str, by: By):
    user = await _lock_account(db, user_id, by)
    require_entitled(user)
    return await _locked(db, user_id, endpoint_id)


def _require_on(endpoint) -> None:
    if not endpoint.enabled:
        raise Refused("endpoint_disabled", "This webhook endpoint is switched off.")


async def send_test(db: AsyncSession, user_id: str, endpoint_id: str, *, by: By) -> Delivery:
    """Queue one webhook.test event for this endpoint: one attempt, whatever it answers.
    Until the endpoint is verified, it carries the code that verifies it."""
    endpoint = await _sendable(db, user_id, endpoint_id, by)
    if endpoint.verified_at is not None:
        _require_on(endpoint)
    delivery_id = (await db.execute(select(func.public.create_webhook_test(
        literal(endpoint_id, WebhookEndpoint.id.type))))).scalar_one()
    if delivery_id is None:
        raise Refused("test_in_progress", "A test is already on its way to this endpoint.")
    return (await read_delivery(db, user_id, endpoint_id, str(delivery_id)))[0]


async def retry_delivery(db: AsyncSession, user_id: str, endpoint_id: str, delivery_id: str, *,
                         by: By) -> tuple[Delivery, Delivery]:
    """Send a failed or cancelled delivery again, once, under the same event id. Returns it
    as it was and as it is now."""
    endpoint = await _sendable(db, user_id, endpoint_id, by)
    before = (await read_delivery(db, user_id, endpoint_id, delivery_id))[0]
    _require_on(endpoint)
    # A lease can expire between that read and the retry: only a delivery seen ended is retried,
    # so `before` is what the retry replaced.
    if before.status not in ("exhausted", "cancelled") or not (await db.execute(select(func.public.retry_webhook_delivery(
            literal(endpoint_id, WebhookEndpoint.id.type),
            literal(delivery_id, WebhookDelivery.id.type))))).scalar_one():
        raise Refused("not_retryable", "Only a failed or cancelled delivery can be retried: once, within "
                      "30 days of its event, while the endpoint is subscribed to it. Tests cannot.")
    return before, (await read_delivery(db, user_id, endpoint_id, delivery_id))[0]
