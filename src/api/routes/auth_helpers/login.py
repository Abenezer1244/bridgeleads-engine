"""Body logic for the login family: POST /auth/login, /auth/login/mfa,
/auth/login/break-glass, /auth/refresh. Extracted VERBATIM from auth.py — the
route decorators + signatures stay in auth.py; these hold the moved bodies.
"""

import asyncio
import json
import secrets
import time
from datetime import UTC, datetime

from fastapi import HTTPException, Request, status
from sqlalchemy import delete, func, or_, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from src.api.auth import (
    _coerce_auth_time,
    _sanitize_amr,
    create_token_pair,
    decode_refresh_token,
    decode_secure_token,
    password_work_slot,
    token_generation,
    verify_password_async,
)
from src.api.errors import is_database_lock_contention, is_database_unavailable
from src.api.middleware import (
    BruteForceProtection,
    MfaFailureGuard,
    audit_log,
    client_ip,
    rate_limit,
)
from src.api.schemas import (
    BreakGlassLoginRequest,
    LoginResponse,
    MfaLoginRequest,
    TokenResponse,
    UserLogin,
)
from src.db import User
from src.utils.crypto import blind_index
from src.utils.logger import email_fingerprint, setup_logger

from .tokens import (
    _consume_second_factor,
    _decode_mfa_challenge_token,
    _mint_mfa_challenge_token,
)
from .user_sessions import check_session_on_refresh, stage_session, start_session

_logger = setup_logger("api.auth.login")


async def login_user(
    body: UserLogin,
    request: Request,
    db: AsyncSession,
) -> LoginResponse:
    await rate_limit(request, zone="auth")

    ip = client_ip(request)
    # Lockout check + an in-flight lease, atomically; held until this attempt's
    # failure or success is recorded, so concurrent guesses can't all pass the
    # check before the first failure lands.
    async with BruteForceProtection.attempt(ip, body.email):
        return await _login_attempt(body, request, db, ip)


async def _login_attempt(
    body: UserLogin,
    request: Request,
    db: AsyncSession,
    ip: str,
) -> LoginResponse:
    # Admission before the first DB query: past LOGIN_HASH_SLOTS this process
    # answers 503 + Retry-After at once instead of queueing behind other hashes.
    lookup_hmac = blind_index(body.email)
    async with password_work_slot("login"):
        # H3: match by the email blind index (email is encrypted at rest).
        result = await db.execute(
            select(User).where(User.email_hmac == lookup_hmac, User.is_active)
        )
        user = result.scalar_one_or_none()
        user_id = user.id if user else None
        verified_hash = user.password_hash if user else None
        verified_cg = user.credential_generation if user else None
        # End the read transaction: no connection is held while the verify waits.
        await db.rollback()

        # Always run verify_password — even when user not found — to prevent timing attacks.
        # Use a static hash for the "user not found" case so timing is identical.
        _DUMMY_HASH = "$2b$12$EixZaYVK1fsbw1ZfbX3OXePaWxn96p36WQoeG6Lruj3vjPGga31lW"
        password_ok = await verify_password_async(body.password, verified_hash or _DUMMY_HASH)

    user = None
    if user_id and password_ok:
        # The row above was read before the (possibly queued) verify. Re-read it
        # fresh and lock it until this transaction ends, so a password reset,
        # disable, email or MFA change that landed meanwhile wins, and one that
        # lands later waits for this session to commit. No Redis call runs while
        # the lock is held.
        user = (
            await db.execute(
                select(User)
                .where(User.id == user_id)
                .with_for_update(key_share=True)
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()
        if (
            user is None
            or not user.is_active
            or user.email_hmac != lookup_hmac
            or user.password_hash != verified_hash
            # a revocation landed meanwhile; the client simply signs in again
            or user.credential_generation != verified_cg
        ):
            password_ok = False

    if not user or not password_ok:
        await db.rollback()  # release any row lock before the Redis calls below
        await BruteForceProtection.record_failure(ip, body.email)
        # PII (M2): log a stable email FINGERPRINT, never the plaintext address.
        # Lets ops correlate repeated attempts on the same account (same fp)
        # without an enumerable email in the audit log. HMAC-keyed (not a bare
        # hash) so the logs can't be brute-forced against a known email list.
        audit_log(request, "login_failure", detail=f"email_fp={email_fingerprint(body.email)}")
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid credentials",
        )

    # Password is correct. If MFA is enabled, login is NOT complete: issue a
    # short-lived challenge token and require a 2nd factor at /auth/login/mfa.
    # We deliberately do NOT clear the brute-force counter here — a password-only
    # success is not a completed login (Codex H2-P3), and we do NOT issue any
    # access/refresh token in this branch.
    if user.mfa_enabled:
        await db.rollback()  # release the row lock before the Redis calls below
        # Per-user limiter (not just per-IP): caps an attacker who already knows
        # the password from farming challenge tokens across rotating IPs. This
        # is a SEPARATE bucket from the verify limiter (mfa-verify:) so that
        # challenge-issuance traffic cannot exhaust the real user's ability to
        # submit a code (Codex H2-P3 review).
        await rate_limit(request, zone="auth", identifier=f"mfa-issue:{user_id}")
        audit_log(request, "mfa_challenge", user_id)
        return LoginResponse(
            mfa_required=True,
            mfa_token=_mint_mfa_challenge_token(user_id, verified_cg),
        )

    # Password-only session (no MFA on this account): amr=["pwd"]. Its commit
    # releases the row lock; the Redis counter reset runs after it.
    token, refresh = await start_session(db, request, user_id, amr=["pwd"], cg=verified_cg)
    await BruteForceProtection.clear(ip, body.email)
    audit_log(request, "login_success", user_id)
    return LoginResponse(access_token=token, refresh_token=refresh)


# Deadline for a Redis call made while the request holds a users row lock.
_LOCKED_REDIS_DEADLINE_S = 2
# Postgres lock_not_available: a SET LOCAL lock_timeout expired.
_LOCK_NOT_AVAILABLE = "55P03"


# A claim row outlives its challenge by this much, covering clock skew between the
# replica that minted the challenge and the database that dates the claim.
_CLAIM_SKEW_MARGIN_S = 300


def _challenge_generation(payload: dict) -> int:
    """The generation an MFA challenge was earned at, or -1 (refused). A challenge
    without the claim was minted by a build that claimed challenges in Redis, so
    the Postgres claim below could not see its earlier redemption: refused."""
    if "cg" not in payload:
        return -1
    try:
        return token_generation(payload)
    except ValueError:
        return -1


async def _claim_challenge(db: AsyncSession, payload: dict) -> bool:
    """Claim the challenge's jti, single use, in the caller's transaction, so the
    claim commits or rolls back WITH the factor it was redeemed with (a Redis
    claim could land while the factor rolled back, Codex). False: already
    claimed, expired, or malformed."""
    import uuid

    exp = payload.get("exp")
    try:
        jti = uuid.UUID(str(payload.get("jti", "")))
    except ValueError:
        return False
    if isinstance(exp, bool) or not isinstance(exp, int) or exp <= time.time():
        return False  # rechecked here: the lock wait may have outlasted the token
    claimed = await db.execute(
        text(
            # The database clock judges expiry here as it does in the cleanup,
            # so no replica's clock can outrun the claim's lifetime (Codex).
            "INSERT INTO mfa_challenge_claims (jti, expires_at) "
            "SELECT :jti, to_timestamp(:exp) + make_interval(secs => :margin) "
            "WHERE to_timestamp(:exp) > clock_timestamp() "
            "ON CONFLICT (jti) DO NOTHING RETURNING jti"
        ),
        {"jti": jti, "exp": exp, "margin": _CLAIM_SKEW_MARGIN_S},
    )
    return claimed.first() is not None


async def login_mfa_redeem(
    body: MfaLoginRequest,
    request: Request,
    db: AsyncSession,
) -> LoginResponse:
    await rate_limit(request, zone="auth")
    import logging

    import jwt
    import redis.exceptions as _redis_exceptions

    from src.api.middleware.auth_hardening import (
        revocation_unavailable_503,
    )

    try:
        payload = _decode_mfa_challenge_token(body.mfa_token)
    except jwt.InvalidTokenError:
        # Expired / wrong-audience / wrong-purpose / tampered → generic 401.
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired MFA challenge.",
        )
    user_id = payload.get("sub")

    # Per-user VERIFY limiter caps 2nd-factor guessing across rotating IPs. A bad
    # code is deliberately NOT fed into the password (ip,email) brute-force
    # bucket: that would let a password-knowing attacker DoS-lock the real user
    # and would conflate password compromise with MFA guessing. Kept separate
    # from the mfa-issue: bucket so challenge farming can't exhaust it (Codex).
    await rate_limit(request, zone="auth", identifier=f"mfa-verify:{user_id}")

    # The challenge subject was cryptographically proven (correct password) at
    # /auth/login, so we can safely bind the RLS context to it BEFORE any query.
    # This makes the User lookup and the backup-code consume correct under a
    # future RLS-enforce cutover (H1) — where an unset app.current_user_id would
    # otherwise match zero rows — without depending on a runtime RLS bypass
    # (Codex H2-P3). Harmless while the role still bypasses RLS.
    db.sync_session.info["rls_user_id"] = str(user_id)
    await db.execute(
        text("SELECT set_config('app.current_user_id', :uid, true)"),
        {"uid": str(user_id)},
    )

    # Revocation gate (P1): a challenge minted before a password change / reset /
    # logout-all is refused by its generation, checked under the row lock below
    # (version, not clock: no timestamp comparison, Codex).

    # A-3: checked BEFORE the factor is evaluated (and before the row lock, so a
    # slow Redis never holds it), so a locked account neither confirms a correct
    # guess nor spends a backup code on one.
    await MfaFailureGuard.ensure_not_locked(user_id)

    # Locked through the factor commit below: a disable/re-enroll can't commit
    # between this check and the factor consume, so a stale challenge never spends
    # a code of a later enrollment. User row first, like every MFA writer (Codex).
    result = await db.execute(
        select(User).where(User.id == user_id, User.is_active).with_for_update(key_share=True)
    )
    user = result.scalar_one_or_none()
    challenge_cg = _challenge_generation(payload)
    if user is None or not user.mfa_enabled or challenge_cg != user.credential_generation:
        # Token valid but the user vanished / disabled MFA / was signed out
        # everywhere (password reset, logout-all, ...) in the meantime.
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired MFA challenge.",
        )

    if not await _consume_second_factor(db, user, body.code):
        # Nothing was consumed (0 rows matched). Release the row lock before the
        # Redis write.
        await db.rollback()
        await MfaFailureGuard.record_failure(user_id)
        audit_log(request, "mfa_failure", user_id)
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication code.",
        )
    # Redis calls made while holding the user row lock get a short deadline, so a
    # slow Redis can't stall logins and revocations queued on that row; a timeout
    # rolls back (factor unspent) and answers a retryable 503 (Codex).
    try:
        async with asyncio.timeout(_LOCKED_REDIS_DEADLINE_S):
            await MfaFailureGuard.clear(user.id)
    except TimeoutError:
        raise revocation_unavailable_503()

    # Replay gate (P2): burn the challenge jti exactly once so a stolen/phished
    # challenge + one valid code cannot mint repeated sessions within the window.
    # Claimed in THIS transaction (Postgres, unique jti), committed with the factor
    # below: a failure anywhere rolls both back. A wrong code above never reaches
    # here, so a single typo does not burn the challenge.
    if not await _claim_challenge(db, payload):
        # Challenge already redeemed (replay or a concurrent winner).
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired MFA challenge.",
        )

    # 2nd factor good and challenge claimed: the session row, the spent code and the
    # claim commit together (a failure spends nothing). Full MFA-backed session
    # (H2-P5): amr=["pwd","mfa"] is the only login path that mints an "mfa" session,
    # the marker the admin step-up dependency requires. From the challenge's
    # generation, validated under the lock: a revocation after that leaves it dead.
    user_id, email = str(user.id), user.email  # the commit expires `user`
    fam = await stage_session(db, request, user_id, challenge_cg)
    token, refresh = create_token_pair(user_id, amr=["pwd", "mfa"], fam=fam, cg=challenge_cg)
    await db.commit()
    # Nothing fallible after the factor is spent: the counter reset is best effort
    # and bounded, so a slow Redis can't leave the client with a spent code and no
    # tokens (Codex). A stale counter only delays the next lockout window.
    try:
        async with asyncio.timeout(_LOCKED_REDIS_DEADLINE_S):
            await BruteForceProtection.clear(client_ip(request), email)
    except (TimeoutError, _redis_exceptions.RedisError):
        logging.getLogger("security.auth").warning(
            "login brute-force counter reset skipped after MFA sign-in")
    audit_log(request, "login_success", user_id)
    return LoginResponse(access_token=token, refresh_token=refresh)


async def login_break_glass_redeem(
    body: BreakGlassLoginRequest,
    request: Request,
    db: AsyncSession,
) -> LoginResponse:
    # Coarse IP limiter BEFORE we trust any identity from the token (Codex).
    await rate_limit(request, zone="auth")
    import jwt

    from src.api.middleware.auth_hardening import (
        revocation_unavailable_503,
    )
    from src.db.models import MfaBackupCode, MfaBreakGlassCode
    from src.utils.mfa import hash_backup_code

    try:
        payload = _decode_mfa_challenge_token(body.mfa_token)
    except jwt.InvalidTokenError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired MFA challenge.",
        )
    user_id = payload.get("sub")

    # Per-user break-glass verify bucket — separate from mfa-verify/mfa-issue so
    # the buckets can't starve each other; caps code-guessing across IPs.
    await rate_limit(request, zone="auth", identifier=f"mfa-breakglass:{user_id}")

    # Bind RLS to the cryptographically-proven challenge subject before any query.
    db.sync_session.info["rls_user_id"] = str(user_id)
    await db.execute(
        text("SELECT set_config('app.current_user_id', :uid, true)"),
        {"uid": str(user_id)},
    )

    # Revocation gate: a challenge minted before a logout-all / password change is
    # refused by its generation, checked under the row lock below (not by clock).

    # Lock the account row BEFORE any recovery-code row (one lock order for every
    # redemption, so two can't deadlock) and hold it to the commit, so no
    # revocation can commit between this check and the recovery (Codex). The lock
    # waits are bounded: an older build took these locks in the other order (code
    # row, then the user row on a second connection), and a cycle across two
    # connections is invisible to Postgres' deadlock detector. Timing out rolls
    # this attempt back and frees the user row; the client retries.
    try:
        await db.execute(text("SET LOCAL lock_timeout = '5s'"))
        result = await db.execute(
            select(User).where(User.id == user_id, User.is_active).with_for_update(key_share=True)
        )
        user = result.scalar_one_or_none()
        challenge_cg = _challenge_generation(payload)
        if user is None or not user.mfa_enabled or challenge_cg != user.credential_generation:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or expired MFA challenge.",
            )

        # The database clock, read once under the user lock: the clock the codes'
        # created_at and expires_at were written with, so expiry never depends on
        # this host's clock (Codex). Used for every timestamp below.
        now = (await db.execute(select(func.clock_timestamp()))).scalar_one()
        ua = (request.headers.get("user-agent") or "")[:500]
        ip = client_ip(request)

        # ATOMIC single-use consume: burn exactly one unused, unrevoked, unexpired
        # break-glass code for this user. RETURNING is non-empty iff one matched. This
        # is the GATE — nothing destructive happens until a code is proven valid, so a
        # password-knowing attacker cannot trigger a recovery/revocation with a bogus
        # code. Staged (uncommitted) so a later failure rolls the consume back.
        code_hash = hash_backup_code((body.code or "").strip())
        # Only a code issued for THIS enrollment: one issued before MFA was last
        # turned on (then off and on again) is dead (Codex). Both timestamps come
        # from the database clock, taken after the user lock.
        enrolled_at = user.mfa_enrolled_at
        consumed = None if enrolled_at is None else await db.execute(
            update(MfaBreakGlassCode)
            .where(
                MfaBreakGlassCode.user_id == user_id,
                MfaBreakGlassCode.code_hash == code_hash,
                MfaBreakGlassCode.used_at.is_(None),
                MfaBreakGlassCode.revoked_at.is_(None),
                MfaBreakGlassCode.created_at >= enrolled_at,
                or_(
                    MfaBreakGlassCode.expires_at.is_(None),
                    MfaBreakGlassCode.expires_at > now,
                ),
            )
            .values(used_at=now, used_ip=ip, used_user_agent=ua)
            .returning(MfaBreakGlassCode.id)
        )
        if consumed is None or consumed.scalar_one_or_none() is None:
            # Generic failure — never distinguish invalid vs used vs expired vs revoked.
            audit_log(request, "mfa_breakglass_failure", user_id)
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid recovery code.",
            )

        # RECOVERY, atomic with the code consume and under the account lock taken above:
        # tear MFA down, burn every remaining recovery credential and sign out
        # everywhere (revoked_at + one generation bump) in ONE commit with the session
        # row. Any failure rolls the consume back too (code reusable, nothing torn
        # down).
        # The cutoff is sampled HERE, just before the write, so a token an older
        # replica minted while the code was being consumed still falls at or before
        # it (Codex).
        revoke_now = datetime.now(UTC)
        recovery_cg, _cutoff = (await db.execute(
            update(User)
            .where(User.id == user_id)
            .values(
                mfa_enabled=False,
                mfa_secret_encrypted=None,
                mfa_last_totp_counter=None,
                mfa_enrolled_at=None,
                api_key_hash=None,
                revoked_at=func.greatest(func.coalesce(User.revoked_at, revoke_now), revoke_now),
                credential_generation=User.credential_generation + 1,
            )
            .returning(User.credential_generation, User.revoked_at)
        )).one()
        await db.execute(delete(MfaBackupCode).where(MfaBackupCode.user_id == user_id))
        await db.execute(
            update(MfaBreakGlassCode)
            .where(
                MfaBreakGlassCode.user_id == user_id,
                MfaBreakGlassCode.used_at.is_(None),
                MfaBreakGlassCode.revoked_at.is_(None),
            )
            .values(revoked_at=now)
        )
        # Burn the challenge jti so a stolen challenge + one valid code can't mint
        # repeated recoveries within the window. A wrong code never reaches here.
        # Claimed after the last statement that can wait on a lock, so a lock timeout
        # never leaves the challenge spent with the code still usable.
        if not await _claim_challenge(db, payload):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or expired MFA challenge.",
            )

        # The DEGRADED recovery session (amr without "mfa": never satisfies admin
        # step-up; mfa_enabled is now False so require_admin routes the user to
        # re-enrollment), committed with the consume and the teardown.
        fam = await stage_session(db, request, user_id, recovery_cg)
        # Signed before the commit: nothing fallible after the code is spent (Codex).
        token, refresh = create_token_pair(
            user_id, amr=["pwd", "break_glass"], fam=fam, cg=recovery_cg
        )
        await db.commit()
    except DBAPIError as exc:
        if getattr(exc.orig, "sqlstate", None) != _LOCK_NOT_AVAILABLE:
            raise
        # A lock wait timed out: nothing was committed or claimed; retryable.
        await db.rollback()
        raise revocation_unavailable_503()

    audit_log(request, "mfa_breakglass_used", user_id)
    return LoginResponse(access_token=token, refresh_token=refresh)


# How long a racer waits for the winner to publish its rotation result before
# concluding the token is genuinely a replay. Only ever paid on the loser of a
# concurrent refresh, never on the normal path.
_ROTATION_PUBLISH_WAIT_SECONDS = 1.5
_ROTATION_POLL_INTERVAL_SECONDS = 0.05
# A claim this young with no published pair may still be rotating (a winner waiting
# out a database lock): the loser is told to retry, not that the token is spent.
# A retry policy, not a proven bound: it covers the planned lock timeout and the
# pool wait, but lock_timeout applies per lock and is off by default, so a slower
# winner past it gets the old 401. Shorter than the replay grace window.
_ROTATION_IN_FLIGHT_SECONDS = 10


def _rotation_in_flight_503() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Session refresh in progress. Please retry.",
        headers={"Retry-After": "3", "Cache-Control": "no-store"},
    )


async def _release_refresh_claim(jti: str, claim: str) -> None:
    """Undo this request's claim on a refresh token it never rotated. Best-effort:
    if Redis fails too, the retry meets the in-flight 503, then the old 401."""
    import redis.exceptions as _redis_exceptions

    from src.api.middleware.auth_hardening import TokenBlacklist

    try:
        await TokenBlacklist.release_claim(jti, claim)
    except _redis_exceptions.RedisError:
        _logger.warning("refresh: could not release the claim on a failed rotation")


async def _await_rotation_result(jti: str) -> str | None:
    """Poll for the rotation result the winner of this jti is about to publish.

    Returns the cached pair as soon as it appears, or None once the wait lapses —
    at which point the token really is a replay from outside the grace window
    (or the winner died before publishing), and the caller rejects it.
    """
    import asyncio

    from src.api.middleware.auth_hardening import TokenBlacklist

    deadline = time.monotonic() + _ROTATION_PUBLISH_WAIT_SECONDS
    while True:
        cached = await TokenBlacklist.recall_rotation(jti)
        if cached:
            return cached
        if time.monotonic() >= deadline:
            return None
        await asyncio.sleep(_ROTATION_POLL_INTERVAL_SECONDS)


async def _still_valid(db: AsyncSession, user_id: str, payload: dict, session_cg: int) -> bool:
    """Whether the presented refresh token is still good as COMMITTED now: the
    account active, the generation unchanged, and for a token without one, the
    clock cutoff not past it. A column select reads fresh (bypasses the identity
    map) on the request's own connection."""
    from src.api.middleware.auth_hardening import cutoff_revokes

    row = (await db.execute(
        select(User.credential_generation, User.revoked_at)
        .where(User.id == user_id, User.is_active)
    )).first()
    if row is None or row.credential_generation != session_cg:
        return False
    return "cg" in payload or not cutoff_revokes(row.revoked_at, payload.get("iat", 0), payload)


def _parse_rotation(raw: str) -> dict | None:
    """A cached rotation result, or None if the entry is not a JSON object."""
    try:
        cached = json.loads(raw)
    except ValueError:
        return None
    return cached if isinstance(cached, dict) else None


def _cached_pair_is_current(cached: dict, presented_cg: int, generation: int | None) -> bool:
    """The presented token and both cached tokens carry the user's current
    generation (an older replica could have cached a pair minted without one)."""
    from jwt.exceptions import InvalidTokenError

    try:
        return generation is not None and presented_cg == generation and all(
            token_generation(decode(tok)) == generation
            for decode, tok in (
                (decode_secure_token, cached["access_token"]),
                (decode_refresh_token, cached["refresh_token"]),
            )
        )
    except (InvalidTokenError, ValueError, KeyError, TypeError):
        return False


async def refresh_tokens(
    body,
    request: Request,
    db: AsyncSession,
) -> TokenResponse:
    await rate_limit(request, zone="auth")
    from jwt.exceptions import InvalidTokenError
    try:
        payload = decode_refresh_token(body.refresh_token)
    except InvalidTokenError:
        # A5: catch ONLY the JWT error. `decode_secure_token` performs no
        # infra I/O, so an operational error (e.g. a SECRET_KEY rotation
        # mishap) must surface as a 500 — not be silently masked as a 401
        # "invalid token", which would hide the misconfiguration and erase
        # the distinction between "attacker sent garbage" and "our config
        # is broken".
        raise HTTPException(status_code=401, detail="Invalid or expired refresh token")

    if payload.get("purpose") != "refresh":
        raise HTTPException(status_code=401, detail="Not a refresh token")

    user_id = payload.get("sub")
    result = await db.execute(select(User).where(User.id == user_id, User.is_active))
    user = result.scalar_one_or_none()
    if not user:
        raise HTTPException(status_code=401, detail="User not found or inactive")
    # Revoked by version (a "sign out everywhere" since this token was granted).
    # The rotated pair carries the same generation, so a revocation committing
    # after this check leaves it dead too, cached replay copies included.
    try:
        session_cg = token_generation(payload)
    except ValueError:
        session_cg = -1
    if session_cg != user.credential_generation:
        raise HTTPException(status_code=401, detail="Refresh token revoked")

    # Refresh-token revocation + single-use rotation (A1).
    #   1. logout-all (user-level): any refresh token issued at/before the
    #      user's revoke timestamp is rejected — an attacker holding a stale
    #      refresh token cannot mint fresh access tokens after the user
    #      invalidated all sessions.
    #   2. A1 + race fix: ATOMICALLY consume this token's jti via SET NX.
    #      The NX succeeds exactly once, so a replay — OR a second /refresh
    #      racing the SAME token concurrently (the TOCTOU that a separate
    #      is_blacklisted()+add() leaves open: both racers pass the check
    #      before either writes) — loses the race and is rejected. This both
    #      rotates (single-use refresh tokens) and closes the race in one
    #      step. Once the victim's client refreshes, the attacker's stolen
    #      copy 401s, killing the session and surfacing the theft.
    # Revocation is a security boundary — if Redis is unavailable we cannot
    # prove the token wasn't revoked or already used, so surface 503.
    import redis.exceptions as _redis_exceptions

    from src.api.middleware.auth_hardening import (
        TokenBlacklist,
        cutoff_revokes,
        revocation_unavailable_503,
    )
    jti = payload.get("jti", "")
    fam: str | None = payload.get("fam") or None
    issued_at: int = payload.get("iat", 0)
    exp: int = payload.get("exp", 0)
    ttl = max(0, exp - int(time.time()))
    if not jti or ttl <= 0:
        raise HTTPException(status_code=401, detail="Invalid or expired refresh token")
    if "cg" not in payload and cutoff_revokes(user.revoked_at, issued_at, payload):
        raise HTTPException(status_code=401, detail="Refresh token revoked")
    # Only read so far: no connection is held through the Redis calls, nor while a
    # request that lost the race waits for the winner's pair.
    await db.commit()
    try:
        # This session was logged out, or burned by an earlier replay (A-1/A-5).
        if await TokenBlacklist.is_family_revoked(fam):
            raise HTTPException(status_code=401, detail="Refresh token revoked")
        claim = await TokenBlacklist.consume_once(jti, ttl)
        if not claim:
            # Already consumed. Inside the grace window this is almost always a
            # benign client race (parallel requests presenting the same token
            # before the first rotation's cookie propagated), not theft — so
            # hand back the SAME pair that consumption produced rather than
            # killing a healthy session. Outside the window it still 401s, which
            # is where a genuinely stolen token surfaces.
            #
            # Wait briefly rather than asking once. The winner claims the jti
            # BEFORE it mints the new pair, so between its SET NX and its
            # remember_rotation there is a real gap — a user lookup plus two JWT
            # signings. A racer that lands inside that gap would read an empty
            # cache and get the very 401 this window exists to prevent, which is
            # exactly the concurrent case we are fixing.
            replayed = await _await_rotation_result(jti)
            # Re-checked here, not only above: a logout (or a burned family)
            # landing during the wait must not be undone by handing back the
            # cached pair (Codex).
            if (
                replayed
                and not await TokenBlacklist.is_family_revoked(fam)
                and await _still_valid(db, user_id, payload, session_cg)
                and (cached := _parse_rotation(replayed)) is not None
                and _cached_pair_is_current(cached, session_cg, session_cg)
            ):
                return TokenResponse(
                    access_token=cached["access_token"],
                    refresh_token=cached["refresh_token"],
                )
            # Reuse detection (A-5). A token consumed longer ago than the grace
            # window is being presented again: either a thief or the victim
            # holds a stale copy, and nothing distinguishes them, so the whole
            # session family ends. Only when consumption is PROVEN old: a jti
            # consumed moments ago whose winner crashed before publishing its
            # pair, or one blacklisted by logout, is refused but burns nothing.
            # One read decides both questions below (Codex: two reads let a third
            # request's fresh claim turn "released" into "still taken").
            taken, consumed = await TokenBlacklist.claim_snapshot(jti)
            if (
                fam
                and consumed is not None
                and int(time.time()) - consumed > TokenBlacklist.REPLAY_GRACE_SECONDS
            ):
                await TokenBlacklist.revoke_family(fam)
                audit_log(request, "refresh_token_reuse", user_id, "session family revoked")
            # Nothing published, and either claimed moments ago (the winner may
            # still be waiting on the database) or no longer claimed at all (the
            # winner failed before minting and released it): the retry can still
            # rotate. A published pair refused above (revoked meanwhile) and a
            # logout's marker stay a 401.
            if not replayed and (
                (consumed is not None
                 and int(time.time()) - consumed <= _ROTATION_IN_FLIGHT_SECONDS)
                or not taken
            ):
                raise _rotation_in_flight_503()
            raise HTTPException(status_code=401, detail="Refresh token already used")
    except _redis_exceptions.RedisError:
        raise revocation_unavailable_503()

    # H2-P5: carry session strength + freshness across rotation UNCHANGED.
    #   - amr is sanitized (subset of {pwd,mfa,break_glass}; legacy tokens with
    #     no amr collapse to ["pwd"]). Refresh NEVER adds "mfa" (no silent
    #     escalation to a step-up-capable session without a real 2nd factor) and
    #     NEVER drops it (no silent downgrade of a legitimate MFA session).
    #   - auth_time is copied as-is so refresh does NOT reset step-up freshness;
    #     a stale MFA session must re-run /auth/login/mfa, not just /refresh, to
    #     pass step-up. Legacy tokens with no auth_time fall back to now() in the
    #     minter, but they also lack "mfa" in amr so step-up still fails them.
    propagated_amr = _sanitize_amr(payload.get("amr"))
    # FAIL-CLOSED freshness (Codex P1): copy a real auth_time verbatim, but if it
    # is missing/garbage on this refresh token, substitute 0 (the epoch — always
    # stale) rather than letting the minter stamp "now". Without this an
    # amr=["pwd","mfa"] refresh token with no/invalid auth_time would rotate into
    # a FRESH MFA-capable session and silently pass step-up freshness; with it,
    # such a token still keeps its "mfa" strength but is forced through a real
    # re-auth at /auth/login/mfa before it can clear step-up.
    propagated_auth_time = _coerce_auth_time(payload.get("auth_time"))
    if propagated_auth_time is None:
        propagated_auth_time = 0
    # The rotated pair stays in the presented token's session family; a legacy
    # token minted before families existed starts one here. The family's DB row
    # is authoritative for its life: signed out from Settings, or past the 30-day
    # absolute lifetime, ends it here (401); a family with no row is adopted.
    fam = fam or secrets.token_hex(16)
    try:
        await check_session_on_refresh(db, user.id, fam, session_cg)
    except Exception as exc:
        # Nothing was minted: a database that is busy or down must not spend the
        # token, or the client's retry is refused as a replay and, past the grace
        # window, burns the session. Its 401s (revoked, expired) keep the claim.
        redis_down = isinstance(exc, _redis_exceptions.RedisError)  # its row is already ended
        if redis_down or is_database_lock_contention(exc) or is_database_unavailable(exc):
            await _release_refresh_claim(jti, claim)
        if redis_down:
            raise revocation_unavailable_503() from None
        raise
    new_access, new_refresh = create_token_pair(
        user.id, amr=propagated_amr, auth_time=propagated_auth_time, fam=fam, cg=session_cg
    )
    # Record what this jti bought, so a replay racing inside the grace window
    # gets the same pair instead of a 401 that would end a healthy session.
    # Best-effort: the rotation itself already succeeded, and a Redis hiccup here
    # must not fail a request that is otherwise complete — it only means a
    # concurrent racer falls back to the strict "already used" answer.
    try:
        await TokenBlacklist.remember_rotation(
            jti,
            json.dumps({"access_token": new_access, "refresh_token": new_refresh}),
        )
    except _redis_exceptions.RedisError:
        pass
    # A logout that landed while this pair was being minted revoked its family;
    # answer that, rather than a 200 carrying tokens that are already dead.
    # Same for a "sign out everywhere" (logout-all, password or email change)
    # that committed after the check at the top: the new pair's iat is AFTER
    # that stamp, so without re-checking the PRESENTED token here it would
    # survive the revoke (Codex).
    try:
        if await TokenBlacklist.is_family_revoked(fam):
            raise HTTPException(status_code=401, detail="Refresh token revoked")
    except _redis_exceptions.RedisError:
        raise revocation_unavailable_503()
    # The pair carries session_cg, so a revocation that committed while it was
    # being minted already killed it: say so rather than answer 200 (Codex).
    if not await _still_valid(db, user_id, payload, session_cg):
        raise HTTPException(status_code=401, detail="Refresh token revoked")
    return TokenResponse(access_token=new_access, refresh_token=new_refresh)
