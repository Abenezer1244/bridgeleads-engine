"""JWT + API key authentication and plan enforcement dependencies."""

import asyncio
import hashlib
import logging
import secrets
import threading
import time
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Annotated

import bcrypt
import jwt
from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jwt.exceptions import InvalidTokenError as JWTError
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from src.api.middleware.auth_hardening import TokenBlacklist
from src.config import settings
from src.db import User, get_db

_logger = logging.getLogger("security.auth")

# ─── Password hashing ─────────────────────────────────────────────────────────
# Direct pyca/bcrypt — we dropped passlib (the unmaintained 1.7.4 pin blocked
# every bcrypt>=5 upgrade: passlib's backend self-test hashes a >72-byte probe,
# which bcrypt 5.0 now rejects with ValueError). bcrypt's modular-crypt format
# is unchanged, so existing passlib-produced "$2b$12$..." hashes verify here
# identically, and cost 12 is preserved (gensalt default == passlib default).

BCRYPT_ROUNDS = 12


def _bcrypt_password_bytes(password: str) -> bytes:
    # bcrypt only uses the first 72 BYTES of the password. passlib + bcrypt<5
    # silently truncated; bcrypt>=5 raises on longer input, so we truncate
    # explicitly to reproduce the long-standing effective behavior (and keep
    # existing hashes verifiable). The API caps passwords at 72 CHARS, but a
    # multibyte 72-char password can still exceed 72 bytes.
    return password.encode("utf-8")[:72]


def hash_password(password: str) -> str:
    return bcrypt.hashpw(
        _bcrypt_password_bytes(password),
        bcrypt.gensalt(rounds=BCRYPT_ROUNDS),
    ).decode("utf-8")


def verify_password(plain: str, hashed: str) -> bool:
    # checkpw uses the salt/cost/prefix embedded in the stored hash. A malformed
    # stored hash (not a valid bcrypt string) is treated as an auth failure
    # rather than raising — the login path always passes a real or dummy
    # "$2b$" hash, so this is purely defensive.
    try:
        return bcrypt.checkpw(_bcrypt_password_bytes(plain), hashed.encode("utf-8"))
    except (TypeError, ValueError):
        return False


# A cost-12 hash is ~0.2 s of CPU. Run inline in an async route it freezes the
# whole event loop (every request on the process). The async routes run it on
# small thread pools instead, one per kind so a login never waits behind a queue
# of signups, and admit only a bounded number of requests per kind: the rest get
# a fast 503 + Retry-After instead of an unbounded queue (load test 2026-12-10:
# an unbounded queue left logins waiting past 60 s behind 100 signups).
_hash_pools: dict[str, ThreadPoolExecutor] = {}
_hash_in_flight = {"signup": 0, "login": 0}


def _hash_pool(kind: str) -> ThreadPoolExecutor:
    if kind not in _hash_pools:  # recreated lazily after shutdown_password_pools()
        _hash_pools[kind] = ThreadPoolExecutor(
            max_workers=max(1, settings.PASSWORD_HASH_WORKERS), thread_name_prefix=f"bcrypt-{kind}"
        )
    return _hash_pools[kind]


def shutdown_password_pools() -> None:
    """App shutdown: drop queued hashes; a running bcrypt call cannot be interrupted."""
    while _hash_pools:
        _hash_pools.popitem()[1].shutdown(wait=False, cancel_futures=True)


# Hash jobs started under the current slot; see password_work_slot.
_slot_jobs: ContextVar[list[Future] | None] = ContextVar("_slot_jobs", default=None)


PASSWORD_BUSY = "The server is busy. Please try again in a few seconds."


@asynccontextmanager
async def password_work_slot(kind: str, *, detail: str = "auth-busy"):
    """Admit one request whose bcrypt work this process can serve soon: a signup, or a
    login or any other password check (kind "login"). A request runs its hashes one after
    another, so the queue holds at most one per slot however many it needs.

    Take it before the request's first DB query, so a refused request holds no
    connection. The check-and-increment has no await in between, so it is atomic
    on the event loop. The slot is released only once every hash it started has
    finished: a cancelled request cannot free it while its bcrypt still runs.
    """
    limit = settings.SIGNUP_HASH_SLOTS if kind == "signup" else settings.LOGIN_HASH_SLOTS
    if _hash_in_flight[kind] >= limit:
        if kind == "signup":  # counted apart: the website retries these (ops_counters)
            from src.utils.ops_counters import mark_signup_busy
            mark_signup_busy()
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            # "auth-busy" is a stable code: the website retries only this refusal (nothing was
            # written yet). The settings and reset pages show their detail as it is.
            detail=detail,
            headers={"Retry-After": "5"},
        )
    _hash_in_flight[kind] += 1
    jobs: list[Future] = []
    token = _slot_jobs.set(jobs)
    try:
        yield
    finally:
        _slot_jobs.reset(token)
        unfinished = [j for j in jobs if not j.done()]
        if not unfinished:
            _hash_in_flight[kind] -= 1
        else:  # cancelled mid-hash: hand the slot to the job that is still running
            loop = asyncio.get_running_loop()
            released = False

            def _on_loop() -> None:  # runs on the event loop thread only
                nonlocal released
                if not released and all(j.done() for j in unfinished):
                    released = True
                    _hash_in_flight[kind] -= 1

            for j in unfinished:
                j.add_done_callback(lambda _j: loop.call_soon_threadsafe(_on_loop))


async def _run_hash(kind: str, fn, *args):
    abandoned = threading.Event()

    def job_body():
        # A request cancelled while this job waited in the queue skips the bcrypt.
        return None if abandoned.is_set() else fn(*args)

    job = _hash_pool(kind).submit(job_body)
    jobs = _slot_jobs.get()
    if jobs is not None:
        jobs.append(job)
    waiter = asyncio.wrap_future(job)
    try:
        # shield: cancelling the request must not cancel `job` itself. A cancelled
        # queued future would count as done (freeing its slot) while its work item
        # still sat in the executor queue; this way the slot is held until a worker
        # dequeues the job, so the queue never holds more than the slots allow.
        return await asyncio.shield(waiter)
    except asyncio.CancelledError:
        abandoned.set()
        waiter.add_done_callback(lambda f: f.cancelled() or f.exception())  # drain
        raise


async def hash_password_async(password: str, *, kind: str = "signup") -> str:
    """`kind`: the slot the caller holds, so each queue keeps its bound."""
    return await _run_hash(kind, hash_password, password)


async def verify_password_async(plain: str, hashed: str) -> bool:
    return await _run_hash("login", verify_password, plain, hashed)


# ─── API key hashing ──────────────────────────────────────────────────────────

def generate_api_key() -> tuple[str, str]:
    """Generate a new API key. Returns (raw_key, hash_to_store)."""
    raw = "bl_" + secrets.token_urlsafe(40)
    key_hash = hashlib.sha256(raw.encode()).hexdigest()
    return raw, key_hash


def hash_api_key(raw: str) -> str:
    return hashlib.sha256(raw.encode()).hexdigest()


# ─── JWT ──────────────────────────────────────────────────────────────────────

_ALGORITHM = "HS256"
_ACCESS_TOKEN_EXPIRE_SECONDS = 3600  # 1 hour
_REFRESH_TOKEN_EXPIRE_SECONDS = 7 * 24 * 3600  # 7 days
_ISSUER = "bridgeleads"
# Access and refresh tokens carry DISTINCT audiences so a refresh token cannot
# authenticate a normal request: decode_secure_token (the auth path) pins the
# access audience, so a refresh token fails the JWT audience check. Belt: access
# tokens are tagged purpose="access" and get_current_user rejects
# purpose="refresh" — this neutralizes any LEGACY refresh token still carrying
# the old shared audience during its remaining lifetime.
_ACCESS_AUDIENCE = "bridgeleads-api"
_REFRESH_AUDIENCE = "bridgeleads-refresh"

# ─── H2-P5: authentication-method (amr) + auth_time claims ─────────────────────
# `amr` records HOW the session was authenticated so sensitive endpoints can
# require a stronger session (e.g. admin step-up needs "mfa"). `auth_time` is the
# epoch second the user last actually authenticated (login / mfa-login), used for
# step-up FRESHNESS (re-prove a 2nd factor within N minutes). These claims live
# in the signed JWT (unforgeable) but are still SANITIZED on the refresh path so
# a legacy/garbage value can't smuggle a privilege in — refresh never ADDS "mfa"
# (no silent escalation) and never DROPS it (no silent downgrade).
_VALID_AMR = ("pwd", "mfa", "break_glass")


def _sanitize_amr(raw: object) -> list[str]:
    """Normalize an amr claim to an ordered, de-duped subset of _VALID_AMR.

    Anything unrecognized (non-list, unknown tokens, legacy tokens with no amr)
    collapses to the baseline ["pwd"] — a token always proves at least a password
    step, never more than it legitimately carried.
    """
    if not isinstance(raw, list):
        return ["pwd"]
    seen: list[str] = []
    for item in raw:
        if isinstance(item, str) and item in _VALID_AMR and item not in seen:
            seen.append(item)
    return seen or ["pwd"]


def _coerce_auth_time(raw: object) -> int | None:
    """Return raw as an int epoch second, or None if it isn't a clean integer.

    STRICT: rejects bool (Python bool is a subclass of int, so a JSON `true`
    would otherwise coerce to 1), floats, and strings. A non-conforming
    auth_time is treated as "unknown freshness" (None) rather than silently
    accepted — the step-up dependency fails closed on a None/stale auth_time.
    """
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw
    return None


def create_secure_token(
    user_id: str,
    amr: list[str] | None = None,
    auth_time: int | None = None,
    fam: str | None = None,
    cg: int = 0,
) -> str:
    """Create a signed access JWT (1 hour) with jti, iss, aud, amr, and exp.

    amr defaults to ["pwd"]; auth_time defaults to now. Both are sanitized so an
    issued token never carries an unknown auth-method token.
    """
    now_ms = time.time_ns() // 1_000_000
    now = now_ms // 1000
    payload = {
        "sub": user_id,
        "jti": str(uuid.uuid4()),
        "iss": _ISSUER,
        "aud": _ACCESS_AUDIENCE,
        "purpose": "access",
        "amr": _sanitize_amr(amr),
        # None (the default for fresh logins/register) -> stamp now. A caller
        # that passes an explicit value (e.g. /auth/refresh propagating an
        # existing session) gets it preserved verbatim; bools/garbage are
        # rejected by _coerce_auth_time and fall back to now.
        "auth_time": (
            _coerce_auth_time(auth_time)
            if _coerce_auth_time(auth_time) is not None
            else now
        ),
        "iat": now,
        # Millisecond issue time from the same clock sample (sub-second revoke).
        "iat_ms": now_ms,
        "exp": now + _ACCESS_TOKEN_EXPIRE_SECONDS,
        "cg": cg,  # credential generation granted from: see token_generation()
    }
    if fam:
        payload["fam"] = fam
    return jwt.encode(payload, settings.SECRET_KEY, algorithm=_ALGORITHM)


def create_refresh_token(
    user_id: str,
    amr: list[str] | None = None,
    auth_time: int | None = None,
    fam: str | None = None,
    cg: int = 0,
) -> str:
    """Create a signed refresh JWT (7 days), usable ONLY at /auth/refresh.

    Scoped to the refresh audience so it cannot authenticate normal requests
    (decode_secure_token pins the access audience). Carries the same amr +
    auth_time as the access token so /auth/refresh can propagate session strength
    and freshness UNCHANGED into the rotated pair.
    """
    now_ms = time.time_ns() // 1_000_000
    now = now_ms // 1000
    payload = {
        "sub": user_id,
        "jti": str(uuid.uuid4()),
        "iss": _ISSUER,
        "aud": _REFRESH_AUDIENCE,
        "purpose": "refresh",
        "amr": _sanitize_amr(amr),
        # None (the default for fresh logins/register) -> stamp now. A caller
        # that passes an explicit value (e.g. /auth/refresh propagating an
        # existing session) gets it preserved verbatim; bools/garbage are
        # rejected by _coerce_auth_time and fall back to now.
        "auth_time": (
            _coerce_auth_time(auth_time)
            if _coerce_auth_time(auth_time) is not None
            else now
        ),
        "iat": now,
        # Millisecond issue time from the same clock sample (sub-second revoke).
        "iat_ms": now_ms,
        "exp": now + _REFRESH_TOKEN_EXPIRE_SECONDS,
        "cg": cg,  # credential generation granted from: see token_generation()
    }
    if fam:
        payload["fam"] = fam
    return jwt.encode(payload, settings.SECRET_KEY, algorithm=_ALGORITHM)


def create_token_pair(
    user_id: str,
    amr: list[str] | None = None,
    auth_time: int | None = None,
    fam: str | None = None,
    cg: int = 0,
) -> tuple[str, str]:
    """An access + refresh pair belonging to ONE session family (audit A-1/A-5).

    A new login passes no ``fam`` and starts a family; /auth/refresh passes the
    presented token's ``fam`` so the rotated pair stays in it. Revoking the
    family (logout, or a replayed refresh token) ends every token of that one
    session and leaves the user's other sessions alone.

    ``cg`` is the user's credential_generation that this session was granted from
    (the value the caller read alongside the credential it checked). It defaults
    to 0 for direct callers; a wrong value fails closed (the pair is refused once
    the user's generation is past it).
    """
    fam = fam or secrets.token_hex(16)
    return (
        create_secure_token(user_id, amr=amr, auth_time=auth_time, fam=fam, cg=cg),
        create_refresh_token(user_id, amr=amr, auth_time=auth_time, fam=fam, cg=cg),
    )


def token_generation(payload: dict) -> int:
    """The credential generation a token (access, refresh or MFA challenge) was
    granted from. A token is valid only while it equals the user's current
    users.credential_generation: every revocation increments that in the same
    transaction as the change it protects, so the comparison is exact, with no
    dependence on clocks or on the order racing requests commit in.

    Tokens issued before migration 183 carry no claim and count as 0. A present
    but malformed claim raises ValueError (the caller refuses the token).
    """
    if "cg" not in payload:
        return 0
    cg = payload["cg"]
    if isinstance(cg, bool) or not isinstance(cg, int) or cg < 0:
        raise ValueError("token cg is malformed")
    return cg


def decode_secure_token(token: str) -> dict:
    """Decode and validate an ACCESS JWT. Raises JWTError on failure.

    Pins the access audience, so a refresh token (refresh audience) is rejected.
    """
    return jwt.decode(
        token,
        settings.SECRET_KEY,
        algorithms=[_ALGORITHM],
        audience=_ACCESS_AUDIENCE,
        issuer=_ISSUER,
        options={"verify_exp": True},
    )


def decode_refresh_token(token: str) -> dict:
    """Decode and validate a REFRESH JWT (for /auth/refresh). Raises JWTError.

    Pins the refresh audience + purpose so an access token cannot be exchanged
    for new tokens here, and the same token cannot authenticate elsewhere.
    """
    payload = jwt.decode(
        token,
        settings.SECRET_KEY,
        algorithms=[_ALGORITHM],
        audience=_REFRESH_AUDIENCE,
        issuer=_ISSUER,
        options={"verify_exp": True},
    )
    if payload.get("purpose") != "refresh":
        raise JWTError("not a refresh token")
    return payload


# ─── FastAPI auth dependency ──────────────────────────────────────────────────

_bearer = HTTPBearer(auto_error=False)

_CREDENTIALS_EXCEPTION = HTTPException(
    status_code=status.HTTP_401_UNAUTHORIZED,
    detail="Invalid or expired credentials",
    headers={"WWW-Authenticate": "Bearer"},
)


@dataclass(frozen=True)
class AuthContext:
    """Everything proven about the caller, decoded ONCE per request.

    auth_method is "jwt" (bearer access token) or "api_key". amr/auth_time/jti/
    payload are only meaningful for the JWT path: an API key is a long-lived
    static credential with no authentication-method or freshness signal, so it
    carries amr=[] and auth_time=None and can never satisfy an MFA step-up
    (H2-P5: API-key sessions always fail step-up).
    """
    user: User
    auth_method: str  # "jwt" | "api_key"
    amr: list[str]
    auth_time: int | None
    jti: str | None
    payload: dict | None


# What an account pending deletion may still do once signed in again: see that it is
# pending (and until when), and undo it. POST /auth/logout and /auth/refresh never pass
# through get_auth_context, so signing in and out keeps working too.
_PENDING_DELETION_ALLOWED = frozenset({
    ("GET", "/auth/me"),
    ("POST", "/auth/account/restore"),
})


def _refuse_if_pending_deletion(user: User, request: Request | None) -> None:
    """403 for every request from an account in any deletion state, except the allowlist.
    Fail closed: a caller that hands in no Request (the direct internal callers) is
    refused."""
    if user.deletion_state is None:
        return
    if request is not None and (request.method, request.url.path) in _PENDING_DELETION_ALLOWED:
        return
    raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail="This account is scheduled for deletion. Restore it to continue.",
    )


async def _refuse_if_legal_acceptance_required(db, user: User,
                                                request: Request | None) -> None:
    """Phase 3d: off unless LEGAL_REACCEPT_ENFORCED (src/api/legal_acceptance.py)."""
    from src.api.legal_acceptance import refuse_if_acceptance_required

    await refuse_if_acceptance_required(db, user, request)


_ACCOUNT_CHECK_BOUND_S = 0.5
# Generated keys are 57 characters ("bl_" + 54); anything this long is not one.
_API_KEY_MAX_LEN = 128


async def charge_account(request: Request, user_id, family: str | None = None) -> None:
    """Spend one request from the caller's per-minute budget (rate_limit.py `account`).

    A session's POST /auth/logout-all spends that session's own `account_logout_all` budget
    instead, so neither a flood from the account nor another (stolen) session can block
    signing out everywhere. The matched route is compared, never the raw path. When the
    limiter cannot answer within _ACCOUNT_CHECK_BOUND_S, this process enforces its share."""
    from src.api.middleware.rate_limit import rate_limit
    route = request.scope.get("route")
    if family and request.method == "POST" \
            and getattr(route, "path_format", None) == "/auth/logout-all":
        zone, identifier = "account_logout_all", f"fam:{family}"
    else:
        zone, identifier = "account", str(user_id)
    await rate_limit(request, zone=zone, identifier=identifier, bound=_ACCOUNT_CHECK_BOUND_S)


async def remember_revoked(payload: dict, *, family: bool = False) -> None:
    """The database refused a token whose Redis revocation marker was missing (evicted).
    Restore the marker, so its next replays are refused before the account budget and the
    database. Best effort: a failure is logged and the refusal stands."""
    import redis.exceptions as _redis_exceptions
    try:
        if family:
            await TokenBlacklist.revoke_family(payload["fam"])
            return
        jti = payload.get("jti")
        ttl = int(payload.get("exp", 0)) - int(time.time())
        if isinstance(jti, str) and jti and ttl > 0:
            await TokenBlacklist.add(jti, ttl)
    except (_redis_exceptions.RedisError, TypeError, ValueError) as exc:
        _logger.warning("could not restore a revocation marker: %s", type(exc).__name__)


async def get_auth_context(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)],
    db: Annotated[AsyncSession, Depends(get_db, scope="function")],
    *,
    request: Request,
) -> AuthContext:
    """FastAPI dependency: resolve + validate the caller into an AuthContext.

    Single decode point for the request (FastAPI caches this dependency), so the
    admin/step-up dependencies and get_current_user all share one decode rather
    than re-parsing the bearer. Accepts:
    - Authorization: Bearer <jwt>
    - Authorization: Bearer <api_key>  (api keys start with 'bl_')
    """
    if credentials is None:
        raise _CREDENTIALS_EXCEPTION

    token = credentials.credentials

    # ── API key path ──────────────────────────────────────────────────────────
    if token.startswith("bl_"):
        if len(token) > _API_KEY_MAX_LEN:  # no SQL for an obviously forged key
            raise _CREDENTIALS_EXCEPTION
        # H7 (full-SaaS review): look up the user by exact hash via
        # the ix_users_api_key_hash index instead of scanning every
        # user in Python. The previous "iterate all users with a
        # constant-time compare" loop was O(N) per authenticated
        # API call — which gets worse as the user base grows — and
        # was defending against a timing attack that doesn't exist:
        # SHA-256 hash comparison via the btree index is constant
        # time relative to the caller (Postgres compares hashes at
        # the page level, not character-by-character), and SHA-256
        # is non-reversible so an attacker cannot derive the input
        # key from timing the DB probe. Direct equality lookup is
        # the standard pattern.
        key_hash = hash_api_key(token)
        result = await db.execute(
            select(User).where(
                User.api_key_hash == key_hash,
                User.is_active,
            )
        )
        user_match = result.scalar_one_or_none()
        if user_match is None:
            raise _CREDENTIALS_EXCEPTION
        # API access is a Business+ capability — an always-on feature gate (mirrors
        # the create-time require_plan("business","agency") gate and the generic-
        # webhook gate). A key minted while on Business stops working after downgrade.
        from src.config.constants import BUSINESS_FEATURES_PLANS, normalize_plan
        if normalize_plan(user_match.plan) not in BUSINESS_FEATURES_PLANS:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="API access requires a Business or Agency plan.",
            )
        # The owner's budget, shared with their sessions. shortcut: the key lookup above
        # runs before it, so a flood of keys is limited only per IP (launch report K1).
        await charge_account(request, user_match.id)
        _refuse_if_pending_deletion(user_match, request)
        await _refuse_if_legal_acceptance_required(db, user_match, request)
        return AuthContext(
            user=user_match,
            auth_method="api_key",
            amr=[],
            auth_time=None,
            jti=None,
            payload=None,
        )

    # ── JWT path ──────────────────────────────────────────────────────────────
    try:
        payload = decode_secure_token(token)
    except JWTError:
        raise _CREDENTIALS_EXCEPTION

    # A refresh token must never authenticate a request. New refresh tokens are
    # already rejected above by the audience pin; this also catches any LEGACY
    # refresh token minted under the old shared audience, for its lifetime.
    if payload.get("purpose") == "refresh":
        raise _CREDENTIALS_EXCEPTION

    user_id: str = payload.get("sub", "")
    jti: str = payload.get("jti", "")
    issued_at: int = payload.get("iat", 0)

    if not user_id:
        raise _CREDENTIALS_EXCEPTION

    # Check blacklist (individual token logout) and user-level
    # revocation (logout-all). Both are SECURITY BOUNDARIES — if Redis
    # is unavailable we cannot prove the token has not been revoked,
    # so we MUST refuse to serve the request. Surface 503 (Service
    # Unavailable) so the client can distinguish "auth-infra is
    # temporarily down" from a normal 401 ("your credentials are
    # invalid") and avoid forcing a re-login on a transient outage.
    import redis.exceptions as _redis_exceptions

    from src.api.middleware.auth_hardening import cutoff_revokes, revocation_unavailable_503
    try:
        if await TokenBlacklist.is_blacklisted(jti):
            raise _CREDENTIALS_EXCEPTION

        # The session this token belongs to was logged out, or burned by a
        # replayed refresh token (A-1/A-5).
        if await TokenBlacklist.is_family_revoked(payload.get("fam")):
            raise _CREDENTIALS_EXCEPTION
    except _redis_exceptions.RedisError:
        raise revocation_unavailable_503()

    # After the Redis revocation checks (a revoked token stays 401, an outage 503) and before
    # the first SQL, so a flood from one account is refused without touching the database.
    fam_claim = payload.get("fam")
    await charge_account(request, user_id, fam_claim if isinstance(fam_claim, str) else None)

    result = await db.execute(
        select(User).where(User.id == user_id, User.is_active)
    )
    user = result.scalar_one_or_none()
    if user is None:
        raise _CREDENTIALS_EXCEPTION
    # A token with a version is revoked by generation: the clock cutoff only
    # judges tokens minted before migration 183, so clock skew can never 401 a
    # current session (Codex). Both read from the row just loaded.
    if "cg" not in payload and cutoff_revokes(user.revoked_at, issued_at, payload):
        await remember_revoked(payload)
        raise _CREDENTIALS_EXCEPTION
    # Revoked by version: a "sign out everywhere" since this token was granted.
    try:
        stale = token_generation(payload) != user.credential_generation
    except ValueError:
        raise _CREDENTIALS_EXCEPTION
    if stale:
        await remember_revoked(payload)
        raise _CREDENTIALS_EXCEPTION

    # Durable per-session revoke. The Redis family marker above is the fast path,
    # but Redis may evict it (maxmemory policy), which would let a device signed
    # out from Settings keep using its access token for up to an hour. The
    # session row is authoritative. One indexed lookup on a query this request
    # already pays for. The tenant GUC is bound first: under RLS the row is
    # invisible without it, which would silently read as "not revoked".
    # Every session minted since migration 111 has a row (written before its
    # tokens), and pre-111 ones were adopted at refresh, so a MISSING row is an
    # anomaly and is refused, not read as "not revoked" (Codex).
    if "fam" in payload:
        from src.db.models import UserSession

        fam = payload["fam"]
        if not isinstance(fam, str) or not fam:
            raise _CREDENTIALS_EXCEPTION
        await db.execute(
            text("SELECT set_config('app.current_user_id', :uid, true)"), {"uid": str(user.id)}
        )
        row = (await db.execute(
            select(UserSession.revoked_at).where(
                UserSession.id == fam, UserSession.user_id == user.id
            )
        )).first()
        if row is None or row.revoked_at is not None:
            await remember_revoked(payload, family=True)
            raise _CREDENTIALS_EXCEPTION

    _refuse_if_pending_deletion(user, request)
    await _refuse_if_legal_acceptance_required(db, user, request)
    return AuthContext(
        user=user,
        auth_method="jwt",
        amr=_sanitize_amr(payload.get("amr")),
        auth_time=_coerce_auth_time(payload.get("auth_time")),
        jti=jti or None,
        payload=payload,
    )


async def get_current_user(
    ctx: Annotated[AuthContext, Depends(get_auth_context)],
) -> User:
    """Thin wrapper over get_auth_context — preserves every existing CurrentUser
    dependency unchanged while the request decodes the bearer exactly once."""
    return ctx.user


async def require_session(
    ctx: Annotated[AuthContext, Depends(get_auth_context)],
) -> User:
    """Only a signed-in session, never an API key (audit 2026-09-25, A-4).

    For actions that change how the account authenticates. A leaked API key
    must not be able to mint its own replacement or enroll a second factor the
    owner does not hold, which would lock the owner out of their own account.
    """
    if ctx.auth_method != "jwt":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="This action needs a signed-in session, not an API key.",
        )
    return ctx.user


# ─── Plan enforcement ─────────────────────────────────────────────────────────

def require_plan(*plans: str):
    """Dependency factory: raises HTTP 403 if user's plan is not in the allowed list.

    Usage:
        @router.post("/scrapers", dependencies=[Depends(require_plan("pro", "business", "agency"))])
    """
    async def _check(user: Annotated[User, Depends(get_current_user)]) -> User:
        # normalize_plan, not a raw compare: a hand-set "Business" in the
        # database would otherwise be refused a capability the account has
        # paid for, with a 403 naming the very plan it appears to be on.
        from src.config.constants import normalize_plan

        if normalize_plan(user.plan) not in plans:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"This feature requires one of: {', '.join(plans)}",
            )
        return user
    return _check


# ─── H2-P5: admin MFA enforcement + step-up ───────────────────────────────────
# Two layered dependencies:
#   require_admin      — admin-only gate. Non-admins get 404 (hide the endpoint's
#                        existence, matching the prior inline is_admin checks). An
#                        admin who has NOT enrolled MFA gets 403 with the
#                        machine-readable code "admin_mfa_enrollment_required" so
#                        the frontend can route them to the enrollment flow
#                        (FORCE-ENROLL). The Settings/enroll page must NOT itself
#                        be gated behind an admin 403 — a no-MFA admin has to be
#                        able to reach enrollment.
#   require_admin_mfa  — step-up gate for SENSITIVE admin ops. On top of
#                        require_admin it demands a JWT session (not an API key,
#                        which carries no auth-method/freshness signal) whose amr
#                        includes "mfa" AND whose auth_time is fresh
#                        (< _ADMIN_STEP_UP_MAX_AGE_SECONDS). Otherwise 403
#                        "admin_mfa_step_up_required" so the frontend can prompt a
#                        re-authentication via /auth/login/mfa.
_ADMIN_STEP_UP_MAX_AGE_SECONDS = 15 * 60  # 15 minutes
# Tolerance for a slightly-future auth_time. Our own minter stamps now() under one
# clock, so this should never be exceeded in practice; a wildly-future auth_time
# would indicate a minting bug and must NOT read as "fresh forever" (Codex P3).
_ADMIN_STEP_UP_FUTURE_SKEW_SECONDS = 60


async def require_admin(
    ctx: Annotated[AuthContext, Depends(get_auth_context)],
) -> AuthContext:
    """Admin-only gate (404 to non-admins, 403 enrollment-required to no-MFA admins)."""
    if not ctx.user.is_admin:
        # 404, never 403: don't confirm the admin endpoint exists to a non-admin.
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Not found",
        )
    if not ctx.user.mfa_enabled:
        # Admin exists but hasn't enrolled MFA — force enrollment before any admin
        # surface is usable. Distinct code so the UI can deep-link to enrollment.
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="admin_mfa_enrollment_required",
        )
    return ctx


async def require_admin_mfa(
    ctx: Annotated[AuthContext, Depends(require_admin)],
) -> AuthContext:
    """Step-up gate for sensitive admin ops: fresh, MFA-backed JWT session.

    require_admin (the dependency above) has already proven admin + enrolled. This
    layer additionally requires the CURRENT session to be MFA-backed and recent.
    API-key sessions always fail here (amr=[], auth_time=None) — a static
    long-lived key is exactly what step-up exists to defeat.
    """
    if ctx.auth_method != "jwt" or "mfa" not in ctx.amr:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="admin_mfa_step_up_required",
        )
    # Freshness: auth_time must be present and within the step-up window. A None
    # auth_time (unknown freshness) or a stale/0-sentinel one fails closed.
    now = int(time.time())
    if ctx.auth_time is None:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="admin_mfa_step_up_required",
        )
    age = now - ctx.auth_time
    # Bound BOTH sides: too old (> window) is stale; meaningfully in the future
    # (< -skew) is a minting bug / tampered clock and must not be trusted as
    # perpetually fresh (Codex P3). A few seconds of jitter is tolerated.
    if age > _ADMIN_STEP_UP_MAX_AGE_SECONDS or age < -_ADMIN_STEP_UP_FUTURE_SKEW_SECONDS:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="admin_mfa_step_up_required",
        )
    return ctx


CurrentUser = Annotated[User, Depends(get_current_user)]
CurrentAuth = Annotated[AuthContext, Depends(get_auth_context)]
RequireAdmin = Annotated[AuthContext, Depends(require_admin)]
RequireAdminMfa = Annotated[AuthContext, Depends(require_admin_mfa)]
