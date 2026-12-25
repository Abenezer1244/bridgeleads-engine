"""Body logic for the MFA enrollment routes: POST /auth/mfa/setup, /auth/mfa/enable,
/auth/mfa/disable. Extracted VERBATIM from auth.py — the route decorators +
signatures stay in auth.py; these hold the moved bodies.
"""


from fastapi import HTTPException, Request, status
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from src.api.auth import PASSWORD_BUSY, password_work_slot
from src.api.middleware import MfaFailureGuard, audit_log, rate_limit
from src.api.middleware.auth_hardening import revoke_in_transaction, under_user_lock
from src.api.schemas import (
    MfaDisableRequest,
    MfaEnableRequest,
    MfaEnableResponse,
    MfaSetupResponse,
)
from src.db import User

from .password import check_current_password


async def _lock_user(db: AsyncSession, user_id: str, authed: int) -> User:
    """Lock the account row for an MFA change, as committed (populate_existing: the
    request's User may already sit in the identity map), and refuse if a sign-out
    everywhere has bumped the generation since this session was authenticated."""
    user = (await db.execute(
        select(User).where(User.id == user_id).with_for_update(key_share=True)
        .execution_options(populate_existing=True)
    )).scalar_one()
    if user.credential_generation != authed:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED,
                            detail="Session revoked. Please sign in again.")
    return user


async def mfa_setup_secret(
    request: Request,
    current_user: User,
    db: AsyncSession,
    authed: int,
) -> MfaSetupResponse:
    await rate_limit(request, zone="auth")
    from src.utils.crypto import encrypt_field
    from src.utils.mfa import generate_totp_secret, totp_provisioning_uri

    # FOR UPDATE: serialize concurrent setup/enable/disable for this user so a
    # race can't leave mfa_enabled=true with a mismatched secret or duplicate
    # backup-code sets (Codex H2-P2 review).
    user = await _lock_user(db, current_user.id, authed)
    if user.mfa_enabled:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="MFA is already enabled. Disable it first to re-enroll.",
        )
    secret = generate_totp_secret()
    user.mfa_secret_encrypted = encrypt_field(secret)
    await db.commit()
    audit_log(request, "mfa_setup", current_user.id)
    return MfaSetupResponse(
        secret=secret,
        provisioning_uri=totp_provisioning_uri(secret, user.email),
    )


async def mfa_enable_for_user(
    body: MfaEnableRequest,
    request: Request,
    current_user: User,
    db: AsyncSession,
) -> MfaEnableResponse:
    authed = current_user.credential_generation  # before any await (see _lock_user)
    await rate_limit(request, zone="auth")
    # Per-user throttle (not just per-IP): caps TOTP guessing across rotating IPs.
    await rate_limit(request, zone="auth", identifier=f"mfa-user:{current_user.id}")

    from src.db.models import MfaBackupCode, MfaBreakGlassCode
    from src.utils.crypto import decrypt_field
    from src.utils.mfa import generate_backup_codes, verify_totp_counter

    user = await _lock_user(db, current_user.id, authed)
    if user.mfa_enabled:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="MFA is already enabled.")
    if not user.mfa_secret_encrypted:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="No pending MFA setup. Call /auth/mfa/setup first.",
        )
    try:
        secret = decrypt_field(user.mfa_secret_encrypted)
    except Exception:
        user.mfa_secret_encrypted = None
        await db.commit()
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="MFA setup is invalid; please restart enrollment.",
        )
    enroll_counter = verify_totp_counter(secret, body.code)
    if enroll_counter is None:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid MFA code.")
    # Seed the replay counter with the enrollment code's timestep (H2-P4) so the
    # very code used to enable MFA cannot be replayed for the first login — the
    # forced re-login (sessions are revoked just below) will use a fresh code.
    user.mfa_last_totp_counter = enroll_counter

    plaintext_codes, hashes = generate_backup_codes()
    # Replace any prior codes (explicit user_id filter; RLS context also set).
    await db.execute(delete(MfaBackupCode).where(MfaBackupCode.user_id == current_user.id))
    for h in hashes:
        db.add(MfaBackupCode(user_id=current_user.id, code_hash=h))
    user.mfa_enabled = True
    # Database clock, read now (after the user lock), not the transaction start:
    # break-glass codes are accepted only if created at or after this instant, and
    # their created_at comes from the same clock (Codex).
    user.mfa_enrolled_at = func.clock_timestamp()
    # Codes issued for an earlier enrollment never carry over, whatever clock
    # stamped them (an older build left them unrevoked on disable) (Codex).
    await db.execute(
        update(MfaBreakGlassCode)
        .where(MfaBreakGlassCode.user_id == current_user.id,
               MfaBreakGlassCode.used_at.is_(None),
               MfaBreakGlassCode.revoked_at.is_(None))
        .values(revoked_at=func.clock_timestamp())
    )

    # Revoke ALL sessions and the API key so pre-MFA credentials can't survive
    # enrollment, in THIS transaction (the row is locked on our connection).
    await revoke_in_transaction(db, user.id, expected_generation=authed)
    await db.commit()
    audit_log(request, "mfa_enabled", current_user.id)
    return MfaEnableResponse(backup_codes=plaintext_codes)


async def mfa_disable_for_user(
    body: MfaDisableRequest,
    request: Request,
    current_user: User,
    db: AsyncSession,
) -> None:
    authed = current_user.credential_generation  # before any await (see _lock_user)
    await rate_limit(request, zone="auth")
    from src.db.models import MfaBackupCode, MfaBreakGlassCode
    from src.utils.crypto import decrypt_field
    from src.utils.mfa import verify_backup_code_hash, verify_totp_counter

    await db.commit()  # only read so far: no connection is held while the verify waits
    # The slot first: a busy refusal takes no account lock and spends no guess.
    async with password_work_slot("login", detail=PASSWORD_BUSY):
        # Per-user throttle (not just per-IP): caps 2nd-factor guessing across IPs
        # even after the password check passes.
        await rate_limit(request, zone="auth", identifier=f"mfa-user:{current_user.id}")
        if not current_user.mfa_enabled:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="MFA is not enabled.")
        await check_current_password(request, current_user, body.password)

    # A password change since then bumped the generation, which this refuses.
    user = await _lock_user(db, current_user.id, authed)
    if not user.mfa_enabled:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="MFA is not enabled.")

    # The same per-account second-factor lockout as the MFA login (A-3), or this
    # endpoint would be a second place to guess TOTP codes against the account.
    await under_user_lock(MfaFailureGuard.ensure_not_locked(user.id))

    # Second factor: TOTP, else an unused backup code. The TOTP must be REPLAY-
    # FRESH (counter strictly newer than the last consumed) — disabling MFA is a
    # sensitive 2nd-factor check, so a TOTP already used at login can't be
    # replayed to tear MFA down (Codex H2-P4). The row is FOR UPDATE-locked, so
    # the in-Python counter compare is race-safe (no concurrent writer).
    ok = False
    if user.mfa_secret_encrypted:
        try:
            counter = verify_totp_counter(decrypt_field(user.mfa_secret_encrypted), body.code)
        except Exception:
            counter = None
        if counter is not None and counter > (user.mfa_last_totp_counter or -1):
            user.mfa_last_totp_counter = counter
            ok = True
    if not ok:
        unused = (await db.execute(
            select(MfaBackupCode).where(
                MfaBackupCode.user_id == current_user.id,
                MfaBackupCode.used_at.is_(None),
            )
        )).scalars().all()
        ok = any(verify_backup_code_hash(body.code, c.code_hash) for c in unused)
    if not ok:
        await under_user_lock(MfaFailureGuard.record_failure(user.id))
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid MFA code.")
    await under_user_lock(MfaFailureGuard.clear(user.id))

    user.mfa_enabled = False
    user.mfa_secret_encrypted = None
    user.mfa_enrolled_at = None
    # Clear the replay counter so a future re-enrollment starts clean (it would
    # be re-seeded by /mfa/enable anyway, but don't leave stale state).
    user.mfa_last_totp_counter = None
    await db.execute(delete(MfaBackupCode).where(MfaBackupCode.user_id == current_user.id))
    # Operator recovery codes belong to the enrollment being torn down (Codex).
    await db.execute(
        update(MfaBreakGlassCode)
        .where(MfaBreakGlassCode.user_id == current_user.id,
               MfaBreakGlassCode.used_at.is_(None), MfaBreakGlassCode.revoked_at.is_(None))
        .values(revoked_at=func.clock_timestamp())
    )
    # A sensitive MFA state change kills every credential, the API key included
    # (its auth path never consults revoked_at), in THIS transaction; the user
    # re-issues a key via POST /api-key.
    await revoke_in_transaction(db, user.id, expected_generation=authed)
    await db.commit()
    audit_log(request, "mfa_disabled", current_user.id)
