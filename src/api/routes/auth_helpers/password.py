"""Body logic for the password routes: POST /auth/change-password,
/auth/forgot-password, /auth/reset-password. Extracted VERBATIM from auth.py —
the route decorators + signatures stay in auth.py; these hold the moved bodies.
"""

import time

from fastapi import BackgroundTasks, HTTPException, Request, status
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from src.api.auth import (
    PASSWORD_BUSY,
    hash_password_async,
    password_work_slot,
    verify_password_async,
)
from src.api.middleware import audit_log, once_per, rate_limit
from src.api.schemas import ForgotPasswordRequest, PasswordChange, ResetPasswordRequest
from src.config import settings
from src.db import User
from src.utils.crypto import blind_index

from .tokens import _decode_reset_token, _mint_reset_token

# One password-reset email per address per 5 minutes. Chosen to cap an email bomb
# at ~12/hour per inbox instead of unlimited, while staying usable for someone who
# genuinely deleted the mail and retries. Longer would start punishing real users;
# the reset TOKEN itself lives 30 minutes, so a resend inside this window would
# not have invalidated the link they already have.
_RESET_EMAIL_MIN_INTERVAL = 300


async def _commit_new_password(
    db: AsyncSession, user: User, new_hash: str, *, expected_generation: int
) -> bool:
    """Write the new password, sign out every session and clear the API key, in ONE
    commit, only if the account's credential generation is still the one the caller
    validated against. Returns False (nothing written) when it moved.

    Every password change, reset and other revocation bumps the generation, so an
    unchanged one means the current hash and history the caller checked are still
    current: a concurrent change, reset or sign-out-everywhere can't be overwritten
    (Codex). The UPDATE's WHERE is re-evaluated after any row lock it waited on,
    so no bcrypt ever runs under the lock."""
    from sqlalchemy import update

    from src.api.middleware.auth_hardening import revoke_in_transaction
    from src.db.models import PasswordHistory

    user_id, old_hash = user.id, user.password_hash  # a rollback expires `user`
    if await revoke_in_transaction(db, user_id, expected_generation=expected_generation) is None:
        await db.rollback()
        return False
    await db.execute(
        update(User).where(User.id == user_id).values(password_hash=new_hash)
        .execution_options(synchronize_session=False)
    )
    db.add(PasswordHistory(user_id=user_id, password_hash=old_hash))
    await db.commit()
    return True


async def check_current_password(request: Request, user: User, password: str) -> None:
    """The account's password, or a 400. The caller holds a password_work_slot: a busy
    refusal must not spend the account's guesses, which every such check shares."""
    await rate_limit(request, zone="auth", identifier=f"reauth:{user.id}")
    if not await verify_password_async(password, user.password_hash):
        audit_log(request, "reauth_failed", user.id)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Current password is incorrect.",
        )


async def _last_password_hashes(user_id: str, db: AsyncSession) -> list[str]:
    from src.db.models import PasswordHistory

    return list((await db.execute(
        select(PasswordHistory.password_hash)
        .where(PasswordHistory.user_id == user_id)
        .order_by(PasswordHistory.created_at.desc())
        .limit(5)
    )).scalars())


async def _check_reuse(new_password: str, current: str, previous: list[str]) -> None:
    """Reject the current password and any of the last 5 (bcrypt off the loop)."""
    if await verify_password_async(new_password, current):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="New password cannot be the same as your current password.",
        )
    for old in previous:
        if await verify_password_async(new_password, old):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="New password cannot be one of your last 5 passwords.",
            )


async def change_user_password(
    body: PasswordChange,
    request: Request,
    current_user: User,
    db: AsyncSession,
) -> None:
    # The generation this session was authenticated at (get_auth_context checked
    # the token against it). Taken before any await: the fresh read below must not
    # adopt a generation a concurrent revocation committed since (Codex).
    authed = current_user.credential_generation
    await rate_limit(request, zone="auth")

    user = (await db.execute(
        select(User).where(User.id == current_user.id)
        .execution_options(populate_existing=True)
    )).scalar_one()
    snapshot = user.credential_generation
    if snapshot != authed:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Your account changed while this request ran. Sign in and try again.",
        )

    previous = await _last_password_hashes(user.id, db)
    # Only read so far: no connection is held while the hashes wait and run. What was
    # read is judged again by _commit_new_password.
    await db.commit()

    async with password_work_slot("login", detail=PASSWORD_BUSY):
        await check_current_password(request, user, body.current_password)
        await _check_reuse(body.new_password, user.password_hash, previous)
        new_hash = await hash_password_async(body.new_password, kind="login")

    # A2: a password change evicts every session, refresh token and the API key,
    # atomically with the new hash (see _commit_new_password).
    if not await _commit_new_password(db, user, new_hash, expected_generation=snapshot):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Your account changed while this request ran. Sign in and try again.",
        )
    audit_log(request, "password_changed", current_user.id)


async def forgot_user_password(
    body: ForgotPasswordRequest,
    request: Request,
    background_tasks: BackgroundTasks,
    db: AsyncSession,
) -> dict:
    await rate_limit(request, zone="auth")

    generic = {"message": "If that email exists, a reset link has been sent."}

    # H3: match by the email blind index (email is encrypted at rest).
    result = await db.execute(
        select(User).where(User.email_hmac == blind_index(body.email), User.is_active)
    )
    user = result.scalar_one_or_none()

    # Email-bomb guard. The per-IP limiter on line 106 is NOT load-bearing right
    # now: Railway's mesh moved to 100.64.0.0/10 (CGNAT), which is absent from
    # _TRUSTED_PROXY_NETWORKS, so client_ip() returns a peer address that rotates
    # per request and every call mints a fresh bucket. Until the origin is closed
    # to non-Cloudflare traffic we cannot trust ANY IP-derived key — the Railway
    # origin is currently reachable directly, so X-Forwarded-For is forgeable and
    # "fixing" the IP key would hand an attacker unlimited forged keys.
    #
    # once_per keys on the address instead, which an attacker cannot rotate, and
    # fails CLOSED on a Redis outage (suppressing a reset email beats letting a
    # bomb through). Without this, anyone could drive unlimited reset mail at a
    # known user's inbox and burn Resend quota and sender reputation.
    #
    # It gates the SEND ONLY. The response below is the same generic 200 either
    # way, with no distinguishing timing, so this leaks nothing about existence
    # and gives an attacker no signal that the bucket is full. Deliberately NOT a
    # 429: a visible per-address rejection would both leak existence and let
    # someone lock a real user out of password reset. (Codex)
    # `user` is deliberately NOT reassigned here — audit_log below must still
    # record the real user id for a suppressed attempt, otherwise a bombing run
    # becomes invisible to ops at exactly the moment it matters.
    #
    # once_per is called UNCONDITIONALLY, before the `user is not None` test, so
    # that both branches pay the same Redis round-trip. Short-circuiting on
    # `user is not None and await once_per(...)` would have made the round-trip
    # happen only for addresses that exist — a timing oracle that answers the
    # exact question the generic 200 is here to hide. (Codex caught this.)
    reset_key = f"pwreset:{blind_index(body.email)}"
    fresh = await once_per(reset_key, _RESET_EMAIL_MIN_INTERVAL)
    may_send = user is not None and fresh

    if may_send:
        token = _mint_reset_token(user.id, user.credential_generation)
        # Token in the URL FRAGMENT (#), not the query (?): a fragment is never
        # sent to a server (RFC 3986 §3.5), so this bearer reset token can't leak
        # via access logs or the Referer header. The FE reads it from
        # location.hash (and still accepts the legacy ?token= for links already in
        # inboxes) and scrubs it from the address bar.
        reset_link = f"{settings.FRONTEND_URL}/reset-password#token={token}"
        # Queue the email AFTER the response so the Resend call's latency can't
        # distinguish an existing account from a missing one. send_password_
        # reset_email soft-fails internally, so a delivery failure never
        # surfaces or disturbs the enumeration-safe 200.
        from src.workers.delivery import send_password_reset_email
        background_tasks.add_task(send_password_reset_email, body.email, reset_link)
        # NOT released on delivery failure, unlike the duplicate-signup notice in
        # registration.py. That is a considered difference, not an oversight:
        # send_password_reset_email returns None and swallows failures BY DESIGN
        # (so a Resend outage cannot leak account existence), so the caller cannot
        # detect one without changing that contract. The release matters there
        # because that gate is 86400s — a full day of denial. Here it is 300s, so
        # the worst case is a user whose mail failed waiting five minutes. Not
        # worth reworking a deliberately-silent sender for. (Codex raised it.)

    # audit_log records the attempt without leaking existence to the client.
    audit_log(request, "password_reset_requested", user.id if user else None)
    return generic


async def reset_user_password(
    body: ResetPasswordRequest,
    request: Request,
    db: AsyncSession,
) -> dict:
    await rate_limit(request, zone="auth")

    import jwt

    # Decode + verify. Catch ONLY the JWT error → generic 400. Any other
    # exception (e.g. a SECRET_KEY misconfiguration) must surface as 500,
    # not be masked as "invalid link" (mirrors the /refresh A5 reasoning).
    try:
        payload = _decode_reset_token(body.token)
    except jwt.InvalidTokenError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid or expired reset link",
        )

    user_id: str = payload.get("sub", "")
    jti: str = payload.get("jti", "")
    issued_at: int = payload.get("iat", 0)
    exp: int = payload.get("exp", 0)
    ttl = max(0, exp - int(time.time()))
    if not user_id or not jti or ttl <= 0:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid or expired reset link",
        )

    from src.api.middleware.auth_hardening import cutoff_revokes

    # Look up the subject and enforce the password-reuse policy BEFORE we burn
    # the single-use token or revoke sessions. Doing the validation first means
    # a policy rejection does NOT consume the link or log the user out — they
    # can retry the same link with a compliant password. The valid signed token
    # already proves the caller holds a link we emailed only to a real active
    # user, so this lookup is not an enumeration vector.
    result = await db.execute(select(User).where(User.id == user_id, User.is_active))
    user = result.scalar_one_or_none()
    if user is None:
        # Generic — never reveal whether the subject still exists/is active.
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid or expired reset link",
        )
    snapshot = user.credential_generation

    # RLS context: this route authenticates via the reset token (no
    # get_rls_db dependency), so set app.current_user_id manually now that the
    # subject is resolved. The password-reuse check below reads the tenant-
    # scoped password_history table — under the non-BYPASSRLS cutover role a
    # session with no GUC returns ZERO rows, silently skipping the reuse block
    # (security regression). session.info lets the after_begin listener
    # re-apply the GUC across the commit at the end. (Codex Phase-2a review.)
    db.sync_session.info["rls_user_id"] = str(user.id)
    await db.execute(
        text("SELECT set_config('app.current_user_id', :uid, true)"),
        {"uid": str(user.id)},
    )

    # The link is judged BEFORE any password is compared, so a dead link answers
    # nothing about the account's passwords (Codex). A link with a version is dead
    # once any revocation has bumped the generation since it was issued; the
    # commit below bumps it too, so it is single-use by construction. A link from
    # before migration 183 counts as generation 0 (plus the clock cutoff), so the
    # same compare-and-swap makes it single-use too; no Redis claim that a failed
    # commit could strand (Codex).
    from src.api.auth import token_generation

    try:
        link_cg = token_generation(payload) if "cg" in payload else None
    except ValueError:
        link_cg = -1
    invalid = HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid or expired reset link"
    )
    if link_cg is not None:
        if link_cg != snapshot:
            raise invalid
    # A legacy link counts as generation 0, like a legacy token: any revocation
    # since migration 183 kills it by version, whatever the clocks say (Codex).
    elif snapshot != 0 or cutoff_revokes(user.revoked_at, issued_at):
        raise invalid

    # Reuse policy (mirrors change_password): a reset link must NOT be a way
    # around the password-reuse rules. A rejection does NOT consume the link.
    previous = await _last_password_hashes(user.id, db)
    await db.commit()  # as in change_user_password
    async with password_work_slot("login", detail=PASSWORD_BUSY):
        await _check_reuse(body.new_password, user.password_hash, previous)
        new_hash = await hash_password_async(body.new_password, kind="login")

    # A reset is the canonical "I've been compromised" action: new password,
    # every session signed out and the API key cleared, in one commit, only if no
    # revocation (another reset, a logout-all) landed since the link was checked.
    if not await _commit_new_password(db, user, new_hash, expected_generation=snapshot):
        raise invalid
    audit_log(request, "password_reset", user.id)

    return {"message": "Your password has been reset. Please log in with your new password."}
