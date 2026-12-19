"""Account deletion: the tombstone also clears users.verified_from_pending_id (189).

The purge's two definer functions (migration 113: record_deletion_progress at the
'tombstoned' step, complete_account_deletion) refuse to mark an account tombstoned or
completed while its users row still holds anything the tombstone clears. Migration 189
added verified_from_pending_id, which the tombstone (workers/account_deletion_beat.py)
now clears too, so both checks gain it, and the purge role (which the functions run as)
gets SELECT on the column.

The functions are rewritten from their live definitions: the one predicate line is
changed and nothing else, and the migration refuses unless that line occurs exactly once
in each (anything else means the function is not the one this migration knows). The
rewrite runs as the functions' owner, bridgeleads_purge, with the same temporary
hand-over as 112/113 (SET on the purge role + CREATE on public, both taken back in
this transaction; a superuser needs neither). Rerunnable: a function that already has
the new check is left alone. Downgrade takes the check and the grant back out.

Revision ID: 190
Revises: 189
Create Date: 2026-12-19
"""

from alembic import op
from sqlalchemy import text

revision = "190"
down_revision = "189"
branch_labels = None
depends_on = None

_FUNCTIONS = ("record_deletion_progress(uuid,uuid,text,text,text,text)",
              "complete_account_deletion(uuid,uuid)")
_WITHOUT = "OR u.referral_code IS NOT NULL"
_WITH = "OR u.referral_code IS NOT NULL OR u.verified_from_pending_id IS NOT NULL"


def _definitions(conn, find: str, keep: str) -> list[str]:
    """The definitions that still need ``find`` turned into ``keep``."""
    out = []
    for fn in _FUNCTIONS:
        d = conn.execute(text("SELECT pg_get_functiondef(to_regprocedure(:f))"),
                         {"f": f"public.{fn}"}).scalar()
        if d is None:
            raise RuntimeError(f"public.{fn} is missing; refusing to continue")
        if d.count(_WITH) == (1 if keep == _WITH else 0) and d.count(_WITHOUT) == 1:
            continue  # already in the wanted shape
        if d.count(find) != 1:
            raise RuntimeError(f"public.{fn} is not the function this migration knows")
        out.append(d.replace(find, keep))
    return out


def _apply(definitions: list[str], column_grant: str) -> None:
    for d in definitions:
        if "$m190$" in d or "$purge_check$" in d:
            raise RuntimeError("a function body uses this migration's quote tags")
    executes = "\n".join(f"EXECUTE $m190${d}$m190$;" for d in definitions)
    op.execute(f"""
        DO $purge_check$
        DECLARE
            v_super boolean;
        BEGIN
            {column_grant}
            SELECT rolsuper INTO v_super FROM pg_roles WHERE rolname = current_user;
            IF NOT v_super THEN
                EXECUTE format('GRANT bridgeleads_purge TO %I WITH SET TRUE, INHERIT FALSE',
                               current_user);
            END IF;
            GRANT CREATE ON SCHEMA public TO bridgeleads_purge;
            SET LOCAL ROLE bridgeleads_purge;
            {executes}
            RESET ROLE;
            REVOKE CREATE ON SCHEMA public FROM bridgeleads_purge;
            IF NOT v_super THEN
                EXECUTE format('REVOKE bridgeleads_purge FROM %I', current_user);
            END IF;
            -- As 113: nobody may be left able to act as the purge role.
            IF EXISTS (SELECT 1 FROM pg_auth_members m
                       WHERE m.roleid = 'bridgeleads_purge'::regrole
                         AND (m.member <> current_user::regrole
                              OR m.set_option OR m.inherit_option)) THEN
                RAISE EXCEPTION 'unexpected membership in bridgeleads_purge';
            END IF;
        END
        $purge_check$;
    """)


def upgrade() -> None:
    _apply(_definitions(op.get_bind(), _WITHOUT, _WITH),
           "GRANT SELECT (verified_from_pending_id) ON public.users TO bridgeleads_purge;")


def downgrade() -> None:
    _apply(_definitions(op.get_bind(), _WITH, _WITHOUT),
           "REVOKE SELECT (verified_from_pending_id) ON public.users FROM bridgeleads_purge;")
