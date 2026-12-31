"""Operator break-glass: fully reset a user's MFA (H2 Phase 5).

The HEAVIEST recovery lever: clears MFA entirely, destroys every backup and
break-glass code, and revokes all sessions + the API key. Use when an account
holder is fully locked out (lost authenticator AND has no usable break-glass
code). Authentication is by operator access to the production DB/env — there is
no in-app trigger for this.

After this runs the user logs in with their PASSWORD only (MFA is gone) and is
forced to re-enroll: admin routes return admin_mfa_enrollment_required until they
do.

Run on Railway against prod:
    railway run --service worker python scripts/reset_user_mfa.py \
        --email user@example.com --reason "lost device, verified by phone"

Safe to re-run, but every run signs the user out everywhere again (it bumps the
credential generation), including a retry after an uncertain commit: sessions
created since the last run end too.
"""
import argparse
import logging
import sys
from datetime import UTC, datetime

from sqlalchemy import delete, func, select, text, update

from src.db.models import MfaBackupCode, MfaBreakGlassCode, User
from src.db.session import SyncSessionLocal
from src.utils.crypto import blind_index

logging.basicConfig(level=logging.INFO)
logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
_log = logging.getLogger("reset_user_mfa")


def run(email: str, reason: str) -> int:
    # ONE transaction, users row first (the lock every credential change takes):
    # sign-out-everywhere (cutoff never backwards, generation bump), API-key clear,
    # MFA teardown and every backup / break-glass code die together or not at all,
    # so a failure can't leave the key or MFA alive after a partial revoke (Codex).
    # Nothing goes to Redis: the cutoff is read from the committed row.
    with SyncSessionLocal() as db:
        # H3: email is encrypted at rest — match on the blind index, in the lock.
        user_id = db.execute(
            select(User.id).where(User.email_hmac == blind_index(email))
            .with_for_update(key_share=True)
        ).scalar_one_or_none()
        if user_id is None:
            _log.error("No user with email %s — nothing reset.", email)
            return 2
        now = datetime.now(UTC)  # sampled after the lock
        # Bind the tenant before touching the per-user code tables (RLS-enforce safe).
        db.execute(
            text("SELECT set_config('app.current_user_id', :uid, true)"),
            {"uid": str(user_id)},
        )
        db.execute(
            update(User)
            .where(User.id == user_id)
            .values(
                mfa_enabled=False,
                mfa_secret_encrypted=None,
                mfa_last_totp_counter=None,
                mfa_enrolled_at=None,
                api_key_hash=None,
                revoked_at=func.greatest(func.coalesce(User.revoked_at, now), now),
                credential_generation=User.credential_generation + 1,
            )
        )
        db.execute(delete(MfaBackupCode).where(MfaBackupCode.user_id == user_id))
        db.execute(delete(MfaBreakGlassCode).where(MfaBreakGlassCode.user_id == user_id))
        db.commit()

    # LOUD audit to the operator log. Never logs secrets — reason is operator text.
    _log.info(
        "MFA RESET COMPLETE for user_id=%s email=%s at %s — reason=%r. "
        "User must re-enroll MFA on next login.",
        user_id, email, now.isoformat(), reason,
    )
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Operator break-glass: reset a user's MFA.")
    parser.add_argument("--email", required=True, help="Target user's email.")
    parser.add_argument(
        "--reason",
        required=True,
        help="Why this reset is being performed (for the audit log).",
    )
    args = parser.parse_args()
    if len(args.reason.strip()) < 3:
        sys.exit("--reason must be a meaningful explanation (>= 3 chars).")
    sys.exit(run(args.email.strip(), args.reason.strip()[:500]))


if __name__ == "__main__":
    main()
