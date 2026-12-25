"""Public API keys: mint, parse, verify, rotate and revoke (Public API Phase 2a).

A key is `blk_live_<key_id>_<secret>`: `key_id` is 16 lowercase base32 characters
(80 random bits, the public lookup half), `secret` is 43 url-safe characters (256
random bits). Fixed widths, because the secret alphabet contains '_'. The table
stores HMAC-SHA256(pepper, whole token) under a versioned server pepper
(API_KEY_PEPPERS), never the token. Keys work only on /api/v1; the dashboard's
private routes never accept them (src/api/auth.py treats anything that is not a
legacy `bl_` key as a JWT and rejects it).

A key dies with the session generation it was minted under: sign-out-everywhere,
password change or reset, MFA and email changes and account deletion all bump
users.credential_generation, which kills every key at once without a sweep.

Minting and rotating lock the user row and recheck active state, deletion, plan,
the caller's session generation and the per-account cap inside that lock, so a
key cannot be minted after (or concurrently with) a revoke-everything. Callers own
the transaction: these functions flush, the route commits.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import re
import secrets
import threading
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from sqlalchemy import func, literal, or_, select, text, tuple_, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.api.routes.auth_helpers.registration import _integrity_error_fields
from src.config import settings
from src.config.constants import BUSINESS_FEATURES_PLANS
from src.db.models import ApiKey, User

TOKEN_PREFIX = "blk_live_"
_TOKEN_RE = re.compile(r"^blk_live_([a-z2-7]{16})_([A-Za-z0-9_-]{43})$")
# Longest token we ever parse; anything longer is refused before any work.
TOKEN_LENGTH = len(TOKEN_PREFIX) + 16 + 1 + 43

SCOPES: frozenset[str] = frozenset({
    "coverage:read",
    "leads:read",
    # Stored skip-trace phones and emails on leads; never granted by leads:read alone.
    "contacts:read",
    "scrapers:read",
    "scrapers:write",
    "runs:read",
    "runs:write",
    "usage:read",
    "webhooks:read",
    "webhooks:write",
})
MAX_ACTIVE_KEYS = 10
NAME_MAX = 64
# last_used_at is written at most once per this window per key (one UPDATE, not
# one per request).
LAST_USED_RESOLUTION = timedelta(minutes=1)

_VERSION_RE = re.compile(r"^v[1-9][0-9]{0,3}$")
_MIN_SECRET_BYTES = 32
_FALLBACK_ENVIRONMENTS = frozenset({"development", "dev", "local", "test", "testing"})
_INFO_PREFIX = b"bridgeleads-api-key-pepper:"
_DEV_INFO_PREFIX = b"bridgeleads-api-key-pepper-dev:"


class KeyRefusedError(Exception):
    """A mint or rotate the caller is not allowed; `code` is the stable reason."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class AuthenticatedKey:
    """A verified key: what the caller needs to authorize the request."""
    key_id: str          # api_keys.id
    scopes: frozenset[str]
    user: User
    # The instant the request's plan was judged (set by the /api/v1 dependency): every
    # later plan or quota answer in the request uses it, so none can disagree with it.
    at: datetime | None = None


# ── pepper keyring ──────────────────────────────────────────────────────────

_lock = threading.Lock()
_ring: tuple[str, dict[str, bytes]] | None = None


def _derive(secret: bytes, info: bytes) -> bytes:
    return HKDF(algorithm=hashes.SHA256(), length=32, salt=None, info=info).derive(secret)


def _load_ring() -> tuple[str, dict[str, bytes]]:
    """(current version, {version: pepper}). Raises on any defect; fails closed
    without API_KEY_PEPPERS outside development/test-without-strict-mode, because a
    SECRET_KEY-derived pepper would change with a JWT key rotation and kill every key."""
    configured = (settings.API_KEY_PEPPERS or "").strip()
    current = (settings.API_KEY_PEPPER_CURRENT_VERSION or "").strip()
    if not _VERSION_RE.match(current):
        raise RuntimeError(f"API_KEY_PEPPER_CURRENT_VERSION {current!r} is not like 'v1'")
    if not configured:
        environment = (settings.ENVIRONMENT or "").strip().lower()
        if environment not in _FALLBACK_ENVIRONMENTS or settings.PII_ENCRYPTION_STRICT:
            raise RuntimeError(
                f"API_KEY_PEPPERS is not set (ENVIRONMENT={environment!r}); public API keys "
                "cannot be minted or checked without a dedicated pepper outside development/test."
            )
        return current, {current: _derive(settings.SECRET_KEY.encode("utf-8"),
                                          _DEV_INFO_PREFIX + current.encode("ascii"))}
    ring: dict[str, bytes] = {}
    for entry in configured.split(","):
        version, sep, secret = entry.strip().partition(":")
        secret_bytes = secret.strip().encode("utf-8")
        if not sep or not _VERSION_RE.match(version) or len(secret_bytes) < _MIN_SECRET_BYTES:
            raise RuntimeError("API_KEY_PEPPERS must be 'v1:<secret of 32+ bytes>[,v2:<secret>...]'")
        if version in ring:
            raise RuntimeError(f"API_KEY_PEPPERS lists {version} twice")
        ring[version] = _derive(secret_bytes, _INFO_PREFIX + version.encode("ascii"))
    if current not in ring:
        raise RuntimeError(f"API_KEY_PEPPER_CURRENT_VERSION {current} has no key in API_KEY_PEPPERS")
    return current, ring


def _keyring() -> tuple[str, dict[str, bytes]]:
    global _ring
    snap = _ring
    if snap is None:
        with _lock:
            if _ring is None:
                _ring = _load_ring()
            snap = _ring
    return snap


def validate_keyring() -> None:
    """Raise RuntimeError now if the pepper settings are unusable (boot check)."""
    _keyring()


def reset_keyring_cache() -> None:
    """Forget the parsed keyring so the next call re-reads settings (tests, rotation)."""
    global _ring
    with _lock:
        _ring = None


def hash_token(token: str, version: str) -> str | None:
    """HMAC-SHA256 of the whole token under pepper `version`; None if that version
    is no longer configured (its keys can no longer be checked)."""
    pepper = _keyring()[1].get(version)
    if pepper is None:
        return None
    return hmac.new(pepper, token.encode("ascii"), hashlib.sha256).hexdigest()


# ── token format ────────────────────────────────────────────────────────────

def parse_key_id(raw: str | None) -> str | None:
    """The key_id of a well-formed token, else None. Strict, fixed-width."""
    if not raw or len(raw) != TOKEN_LENGTH:
        return None
    match = _TOKEN_RE.match(raw)
    return match.group(1) if match else None


def _new_token() -> tuple[str, str]:
    key_id = base64.b32encode(secrets.token_bytes(10)).decode("ascii").lower()
    secret = secrets.token_urlsafe(32)
    return key_id, f"{TOKEN_PREFIX}{key_id}_{secret}"


# ── policy helpers ──────────────────────────────────────────────────────────

def account_allowed(user: User) -> bool:
    """The rollout list (PUBLIC_API_ALLOWED_ACCOUNTS): '*' or user ids."""
    listed = [a.strip().lower() for a in settings.PUBLIC_API_ALLOWED_ACCOUNTS.split(",")]
    return listed == ["*"] or str(user.id) in listed


def no_access_message(user: User) -> str:
    if not account_allowed(user):
        return "The public API is not enabled for this account."
    return "API access requires an active Business or Agency plan."


def plan_allows_api(user: User, now: datetime | None = None) -> bool:
    """On the plan in force now: a downgrade whose window has ended counts already, and an
    account whose paid access is over or frozen for non-payment is on none. While the API
    opens account by account, one that is not listed counts as on none too."""
    from src.api.quota_window import effective_plan, has_ended, is_frozen

    return (account_allowed(user) and effective_plan(user, now) in BUSINESS_FEATURES_PLANS
            and not has_ended(user, now) and not is_frozen(user, now))


def clean_name(name: str) -> str:
    cleaned = " ".join((name or "").split())
    if not cleaned or len(cleaned) > NAME_MAX or not cleaned.isprintable():
        raise KeyRefusedError("invalid_name", f"Key name must be 1-{NAME_MAX} printable characters.")
    return cleaned


def clean_scopes(scopes: list[str] | tuple[str, ...] | set[str]) -> list[str]:
    wanted = set(scopes or ())
    unknown = wanted - SCOPES
    if not wanted or unknown:
        raise KeyRefusedError("invalid_scopes",
                              f"Choose at least one scope from: {', '.join(sorted(SCOPES))}.")
    return sorted(wanted)


def _live_clause(user: User, now: datetime):
    """A key still works: not revoked, not expired, minted under the owner's
    current credential generation (an older one died with a sign-out-everywhere)."""
    return (ApiKey.user_id == user.id, ApiKey.revoked_at.is_(None),
            ApiKey.credential_generation == int(user.credential_generation or 0),
            or_(ApiKey.expires_at.is_(None), ApiKey.expires_at > now))


async def lock_owner(db: AsyncSession, user_id: str, session_generation: int, *,
                     entitled: bool = True) -> User:
    """Lock the user row and recheck everything a revoke-everything could change.
    ``entitled=False`` leaves the plan to the caller (src/api/webhook_endpoints.py)."""
    user = (await db.execute(
        # key_share: an ending run checks the account FOR KEY SHARE to record its webhook
        # event and gives up after 250 ms. populate_existing: the session may already hold this User from an earlier
        # read (expire_on_commit=False); the decision must use the locked row.
        select(User).where(User.id == user_id).with_for_update(key_share=True)
        .execution_options(populate_existing=True)
    )).scalar_one_or_none()
    if user is None or not user.is_active or user.deletion_state is not None:
        raise KeyRefusedError("account_inactive", "This account is not active.")
    if int(user.credential_generation or 0) != int(session_generation):
        raise KeyRefusedError("session_revoked", "This session was signed out. Sign in again.")
    if entitled and not plan_allows_api(user):
        raise KeyRefusedError("plan", no_access_message(user))
    return user


async def lock_presenting_key(db: AsyncSession, user_id: str, api_key_id: str, scope: str,
                              *, share: bool = False) -> User:
    """lock_owner() for a request made with a key: the account, then the key itself, both
    held to the commit. revoke_key() takes no account lock, so the key needs its own.
    ``share`` still keeps a revocation or a sign-out out until the commit, but not the
    account's other requests (a run or a scraper needs no more)."""
    user = (await db.execute(
        select(User).where(User.id == user_id).with_for_update(read=share, key_share=not share)
        .execution_options(populate_existing=True))).scalar_one_or_none()
    if user is None or not user.is_active or user.deletion_state is not None:
        raise KeyRefusedError("key_revoked", "The API key is not valid.")
    key = (await db.execute(select(ApiKey.scopes, ApiKey.expires_at).where(
        ApiKey.id == api_key_id, *_live_clause(user, datetime.now(UTC))).with_for_update(read=share))).one_or_none()
    now = datetime.now(UTC)  # the lock may have been a wait: the key can expire during it
    if key is None or (key.expires_at is not None and key.expires_at <= now):
        raise KeyRefusedError("key_revoked", "The API key is not valid.")
    if scope not in key.scopes:
        raise KeyRefusedError("insufficient_scope", f"This API key lacks the {scope} scope.")
    if not plan_allows_api(user, now):
        raise KeyRefusedError("plan", no_access_message(user))
    return user


async def _insert_key(db: AsyncSession, user: User, *, name: str, scopes: list[str],
                      expires_at: datetime | None) -> tuple[ApiKey, str]:
    version = _keyring()[0]
    for _attempt in range(3):
        key_id, token = _new_token()
        row = ApiKey(
            user_id=user.id, name=name, key_id=key_id,
            secret_hash=hash_token(token, version), pepper_version=version,
            scopes=scopes, credential_generation=int(user.credential_generation or 0),
            expires_at=expires_at,
        )
        try:
            async with db.begin_nested():
                db.add(row)
                await db.flush()
        except IntegrityError as exc:
            # Only an 80-bit key_id collision is retried; anything else is a real defect.
            fields = _integrity_error_fields(exc)
            if (fields.get("sqlstate") != "23505"
                    or fields.get("constraint_name") != "uq_api_keys_key_id"):
                raise
            continue
        return row, token
    raise RuntimeError("could not allocate a unique API key id")


# ── lifecycle ───────────────────────────────────────────────────────────────

async def mint_key(db: AsyncSession, user_id: str, *, name: str, scopes, session_generation: int,
                   expires_at: datetime | None = None) -> tuple[ApiKey, str]:
    """Create a key; returns (row, token). The token exists nowhere else."""
    name = clean_name(name)
    scopes = clean_scopes(scopes)
    now = datetime.now(UTC)
    if expires_at is not None and (expires_at.tzinfo is None or expires_at <= now):
        raise KeyRefusedError("invalid_expiry", "Expiry must be a future time with a timezone.")
    user = await lock_owner(db, user_id, session_generation)
    active = (await db.execute(
        select(func.count()).select_from(ApiKey)
        .where(*_live_clause(user, now))
    )).scalar_one()
    if active >= MAX_ACTIVE_KEYS:
        raise KeyRefusedError("key_limit", f"An account can hold at most {MAX_ACTIVE_KEYS} active keys.")
    return await _insert_key(db, user, name=name, scopes=scopes, expires_at=expires_at)


async def rotate_key(db: AsyncSession, user_id: str, api_key_id: str, *,
                     session_generation: int) -> tuple[ApiKey, str]:
    """Revoke a key and mint its replacement (same name, scopes, expiry) at once."""
    user = await lock_owner(db, user_id, session_generation)
    now = datetime.now(UTC)
    old = (await db.execute(
        select(ApiKey).where(ApiKey.id == api_key_id, *_live_clause(user, now))
        .with_for_update().execution_options(populate_existing=True)
    )).scalar_one_or_none()
    if old is None:
        raise KeyRefusedError("not_found", "No active key with that id.")
    old.revoked_at = now
    await db.flush()
    return await _insert_key(db, user, name=old.name, scopes=list(old.scopes),
                             expires_at=old.expires_at)


async def revoke_key(db: AsyncSession, user_id: str, api_key_id: str, *,
                     session_generation: int) -> bool:
    """Revoke one of the user's keys, live or already dead (expired, superseded).
    False when there is no such key or it is already revoked. A request whose
    session predates a sign-out-everywhere is refused, like the legacy key route."""
    result = await db.execute(
        update(ApiKey)
        .where(ApiKey.id == api_key_id, ApiKey.user_id == user_id, ApiKey.revoked_at.is_(None),
               select(User.id).where(User.id == user_id,
                                     User.credential_generation == int(session_generation))
               .exists())
        .values(revoked_at=func.now())
    )
    if result.rowcount == 1:
        return True
    generation = (await db.execute(
        select(User.credential_generation).where(User.id == user_id))).scalar_one_or_none()
    if generation is None or int(generation) != int(session_generation):
        raise KeyRefusedError("session_revoked", "This session was signed out. Sign in again.")
    return False


def key_status(key: ApiKey, user_generation: int, now: datetime) -> str:
    """One status, by precedence: revoked, then superseded (died with a
    sign-out-everywhere), then expired, else active. Active is about the key only:
    a downgraded plan or a retired pepper can still refuse it."""
    if key.revoked_at is not None:
        return "revoked"
    if int(key.credential_generation) != int(user_generation):
        return "superseded"
    if key.expires_at is not None and key.expires_at <= now:
        return "expired"
    return "active"


async def list_keys(db: AsyncSession, user_id: str, *, limit: int = 100,
                    before: tuple[datetime, str] | None = None) -> tuple[list[ApiKey], bool]:
    """The user's keys, newest first, `limit` at a time; `before` is the
    (created_at, id) of the last key of the previous page. Returns (keys, has_more)."""
    query = select(ApiKey).where(ApiKey.user_id == user_id)
    if before is not None:
        when, key_id = before
        query = query.where(tuple_(ApiKey.created_at, ApiKey.id)
                            < tuple_(literal(when, ApiKey.created_at.type),
                                     literal(key_id, ApiKey.id.type)))
    rows = list((await db.execute(
        query.order_by(ApiKey.created_at.desc(), ApiKey.id.desc()).limit(limit + 1)
        .execution_options(populate_existing=True)
    )).scalars())
    return rows[:limit], len(rows) > limit


async def authenticate(db: AsyncSession, raw: str | None) -> AuthenticatedKey | None:
    """The live key and its owner for a presented token, else None.

    None for a malformed, unknown, wrong, revoked, expired or superseded key, or an
    inactive or deleting owner. The plan is NOT checked here: the caller answers a
    downgraded account with its own 403 code. Runs before the tenant is known, so
    the key comes from api_key_for_auth() (migration 192), never a table scan."""
    key_id = parse_key_id(raw)
    if key_id is None:
        return None
    key = (await db.execute(
        text("SELECT * FROM public.api_key_for_auth(:k)"), {"k": key_id})).mappings().first()
    expected = hash_token(raw, key["pepper_version"]) if key is not None else None
    if expected is None:
        # Unknown key_id or retired pepper: do the same HMAC work as a real check.
        hmac.compare_digest(hash_token(raw, _keyring()[0]), "0" * 64)
        return None
    if not hmac.compare_digest(expected, key["secret_hash"]):
        return None
    now = datetime.now(UTC)
    if key["revoked_at"] is not None or (key["expires_at"] is not None and key["expires_at"] <= now):
        return None
    user = (await db.execute(
        select(User).where(User.id == str(key["user_id"]))
        .execution_options(populate_existing=True)
    )).scalar_one_or_none()
    if user is None or not user.is_active or user.deletion_state is not None:
        return None
    if int(key["credential_generation"]) != int(user.credential_generation or 0):
        return None
    return AuthenticatedKey(key_id=str(key["id"]), scopes=frozenset(key["scopes"]), user=user)


async def touch_last_used(db: AsyncSession, auth: AuthenticatedKey) -> None:
    """Stamp last_used_at, at most once per LAST_USED_RESOLUTION. Needs the tenant
    bound (the app's UPDATE policy is tenant-scoped); the caller commits."""
    await db.execute(
        update(ApiKey)
        .where(ApiKey.id == auth.key_id, ApiKey.user_id == auth.user.id,
               or_(ApiKey.last_used_at.is_(None),
                   ApiKey.last_used_at < func.now() - LAST_USED_RESOLUTION))
        .values(last_used_at=func.now())
    )
