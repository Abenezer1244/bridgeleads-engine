"""Changing the account email: prove the password (and second factor), then prove
the NEW address, then switch.

  POST /auth/email/change   signed-in session + current password (+ MFA code when
                            enabled). Supersedes any earlier request, records a
                            NEW pending row (never rewrites one), emails the new
                            address a one-hour link and tells the current address
                            a change was requested. The answer is the same whether
                            or not the new address already has an account.
  POST /auth/email/confirm  the emailed token is the credential (the user may open
                            the link on another device). Switches the email, signs
                            out every session and clears the API key, and queues
                            the old-address notice + Stripe customer email sync on
                            the row (drained by beat, retried, never lost).

The token is bound to one pending row (sub) and its user (uid); a row is only
confirmable while 'pending' and unexpired, and confirming flips it atomically, so
a link works once and an older link can never confirm a newer request.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from datetime import UTC, datetime, timedelta

import jwt
from fastapi import BackgroundTasks, HTTPException, Request, status
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.api.middleware import MfaFailureGuard, audit_log, once_per, rate_limit, release_once
from src.api.middleware.auth_hardening import under_user_lock
from src.config import settings
from src.db.models import PendingEmailChange, User
from src.utils.crypto import blind_index, normalize_email

from .tokens import _consume_second_factor
from .user_sessions import bind_tenant

# v2: links carry the credential generation. A different audience from v1, so a
# build that does not check it rejects these links outright (Codex).
_TOKEN_AUDIENCE = "bridgeleads-email-change-v2"
_TOKEN_ISSUER = "bridgeleads"
_TOKEN_PURPOSE = "email_change"
_LINK_TTL = timedelta(hours=1)
# One verification email per target address per window, whoever asks.
_SEND_INTERVAL_SECONDS = 120
_GENERIC_CONFIRM_FAILURE = (
    "This link is invalid or has expired. Request a new one from Settings."
)


def _mint_token(pending_id: str, user_id: str, expires_at: datetime, cg: int) -> str:
    payload = {
        "sub": pending_id,
        "uid": str(user_id),
        # The credential generation the request was made at: any sign-out-everywhere
        # since (a password reset, logout-all) kills the link (Codex).
        "cg": cg,
        "jti": str(uuid.uuid4()),
        "iss": _TOKEN_ISSUER,
        "aud": _TOKEN_AUDIENCE,
        "purpose": _TOKEN_PURPOSE,
        "iat": int(time.time()),
        "exp": int(expires_at.timestamp()),
    }
    return jwt.encode(payload, settings.SECRET_KEY, algorithm="HS256")


def _decode_token(token: str) -> dict:
    payload = jwt.decode(
        token, settings.SECRET_KEY, algorithms=["HS256"],
        audience=_TOKEN_AUDIENCE, issuer=_TOKEN_ISSUER, options={"verify_exp": True},
    )
    if payload.get("purpose") != _TOKEN_PURPOSE or not payload.get("uid"):
        raise jwt.InvalidTokenError("not an email-change token")
    return payload


async def request_email_change(
    request: Request,
    background_tasks: BackgroundTasks,
    db: AsyncSession,
    user_id: str,
    authed: int,
    new_email: str,
    mfa_code: str | None,
) -> None:
    """Caller has already re-proved the password; `authed` is the generation the
    session was authenticated at, taken before that. Raises 400 only for problems
    the user can fix on their own account (missing/invalid code, same address)."""
    await rate_limit(request, zone="auth", identifier=f"email-change:{user_id}")
    # Users row first, held to the commit: no revocation can land between this
    # check and the pending row (and the link) it creates.
    user = (await db.execute(
        select(User).where(User.id == str(user_id)).with_for_update()
        .execution_options(populate_existing=True)
    )).scalar_one_or_none()
    if (user is None or not user.is_active or user.deletion_state is not None
            or user.credential_generation != authed):
        await db.rollback()
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Session revoked. Please sign in again.")
    new_email = normalize_email(new_email)
    new_hmac = blind_index(new_email)
    if new_hmac == user.email_hmac:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "That is already your email address.")

    user_id, current_email = str(user.id), user.email  # rollback/commit expire `user`
    if user.mfa_enabled:
        await under_user_lock(MfaFailureGuard.ensure_not_locked(user_id))
        if not mfa_code or not await _consume_second_factor(db, user, mfa_code):
            await db.rollback()
            await under_user_lock(MfaFailureGuard.record_failure(user_id))
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "Invalid two-factor code.")
        await under_user_lock(MfaFailureGuard.clear(user_id))

    # Called UNCONDITIONALLY so a taken address costs the same round-trip as a
    # free one (no timing oracle for "does this address have an account").
    gate = f"emailchg:{new_hmac}"
    fresh = await under_user_lock(once_per(gate, _SEND_INTERVAL_SECONDS))
    try:
        taken = (
            await db.execute(select(User.id).where(User.email_hmac == new_hmac))
        ).scalar_one_or_none() is not None

        # A throttled request must not strand a link already sent. Otherwise a taken
        # address does everything a free one does except mail a link to it: what the
        # account's owner can see must not tell them whether it has an account.
        expires_at = datetime.now(UTC) + _LINK_TTL
        pending_id = None
        if fresh:
            await bind_tenant(db, user_id)
            await db.execute(
                update(PendingEmailChange)
                .where(PendingEmailChange.user_id == user_id, PendingEmailChange.status == "pending")
                .values(status="superseded")
            )
            if not taken:
                pending_id = str(uuid.uuid4())
                db.add(PendingEmailChange(
                    id=pending_id, user_id=user_id, new_email=new_email, expires_at=expires_at
                ))
        try:
            # Always commit: it also keeps a consumed second-factor code consumed.
            await db.commit()
        except IntegrityError:
            # The one-pending-per-user index: a concurrent request won the race.
            await db.rollback()
            raise HTTPException(
                status.HTTP_409_CONFLICT, "Another email change is in progress. Try again."
            ) from None
    except BaseException as exc:  # a cancelled request too: it sent nothing either
        # Nothing committed, so no link goes out: give the address its cooldown back
        # so the retry the 409/503 asks for can send one. Rolled back first: no row
        # lock held over Redis.
        if fresh:
            if not isinstance(exc, asyncio.CancelledError):  # a cancelled session cleans up itself
                await db.rollback()
            await release_once(gate)
        raise

    if fresh:
        from src.workers.account_emails import send_email_change_requested_notice
        background_tasks.add_task(send_email_change_requested_notice, current_email)
    if pending_id is not None:
        from src.workers.account_emails import send_email_change_verification
        token = _mint_token(pending_id, user_id, expires_at, authed)
        # Fragment, not query: never reaches a server log or a Referer header.
        link = f"{settings.FRONTEND_URL}/confirm-email#token={token}"
        background_tasks.add_task(send_email_change_verification, new_email, link)
    audit_log(request, "email_change_requested", user_id)


async def confirm_email_change(request: Request, db: AsyncSession, token: str) -> None:
    from src.api.middleware.auth_hardening import revoke_in_transaction

    await rate_limit(request, zone="auth")
    try:
        payload = _decode_token(token)
    except jwt.InvalidTokenError:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, _GENERIC_CONFIRM_FAILURE) from None
    from src.api.auth import token_generation

    user_id = payload["uid"]
    try:
        link_cg = token_generation(payload) if "cg" in payload else None
    except ValueError:
        link_cg = None
    if link_cg is None:  # malformed, or a link sent before links carried one
        raise HTTPException(status.HTTP_400_BAD_REQUEST, _GENERIC_CONFIRM_FAILURE)
    await bind_tenant(db, user_id)

    # Users row first (one lock order with every other credential change), held to
    # the commit; a link from before any sign-out-everywhere is dead (Codex).
    user = (await db.execute(
        select(User).where(User.id == user_id, User.is_active,
                           User.deletion_state.is_(None)).with_for_update()
        .execution_options(populate_existing=True)
    )).scalar_one_or_none()
    if user is None or user.credential_generation != link_cg:
        await db.rollback()
        raise HTTPException(status.HTTP_400_BAD_REQUEST, _GENERIC_CONFIRM_FAILURE)

    now = datetime.now(UTC)  # after the lock wait: expiry is judged when we act
    # Flip pending -> confirmed atomically: a second click (or a racing one) finds
    # nothing to flip. Expiry is the row's, not only the token's.
    pending = (
        await db.execute(
            update(PendingEmailChange)
            .where(
                PendingEmailChange.id == payload["sub"],
                PendingEmailChange.user_id == user_id,
                PendingEmailChange.status == "pending",
                PendingEmailChange.expires_at > now,
            )
            .values(status="confirmed", confirmed_at=now)
            .returning(PendingEmailChange)
        )
    ).scalar_one_or_none()
    if pending is None:
        await db.rollback()
        raise HTTPException(status.HTTP_400_BAD_REQUEST, _GENERIC_CONFIRM_FAILURE)

    pending.old_email = user.email
    pending.notice_state = "pending"
    pending.stripe_state = "pending" if user.stripe_customer_id else "skipped"
    pending.next_outbox_attempt_at = now
    user.email = pending.new_email  # re-derives email_hmac (UNIQUE = the race guard)
    # Sign out everywhere and clear the API key in THIS transaction (below).
    try:
        await db.flush()
    except IntegrityError:
        # The address got an account after the link was sent. Same answer as any
        # other dead link, so the link holder learns nothing about that account.
        await db.rollback()
        raise HTTPException(status.HTTP_400_BAD_REQUEST, _GENERIC_CONFIRM_FAILURE) from None
    if await revoke_in_transaction(db, user_id, expected_generation=link_cg) is None:
        await db.rollback()
        raise HTTPException(status.HTTP_400_BAD_REQUEST, _GENERIC_CONFIRM_FAILURE)
    await db.commit()
    audit_log(request, "email_changed", user_id)
