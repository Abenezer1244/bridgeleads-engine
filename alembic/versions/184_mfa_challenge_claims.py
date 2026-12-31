"""MFA challenge claims in Postgres; the deletion claim bumps the credential version.

1. public.mfa_challenge_claims: one row per redeemed MFA / break-glass login
   challenge (its jti). The redeem INSERTs it in the SAME transaction that spends
   the factor or recovery code, so both commit or neither does. With the claim in
   Redis, a reply lost after SET NX landed left the challenge spent while the
   factor rolled back (Codex, docs/loadtest/PHASE1D.md). Not tenant data (no
   user_id), like stripe_webhook_events (095): the app may SELECT and INSERT; the
   system role SELECTs and DELETEs expired rows (hourly beat). `expires_at` is the
   challenge's exp plus a skew margin, so a row outlives every token that could
   still present its jti.

2. claim_account_deletion() (113, SECURITY DEFINER, owned by bridgeleads_purge) sets
   is_active = false when a purge starts; it now also bumps
   users.credential_generation (183), so the deactivation is a revocation like every
   other. Rewritten with 120's owner hand-over (owner, SECURITY DEFINER and ACL
   checked unchanged); the purge role gets SELECT/UPDATE on that one column.

3. user_sessions.credential_generation: the generation a session family's tokens
   carry (NULL for families recorded before). "Your devices" lists a family by
   comparing it with the user's generation, not its last_seen_at with a revoke
   cutoff stamped by another clock (Codex).

Grants and policies are role-guarded (CI has no runtime roles) and mirrored in
scripts/provision_rls_roles.sql and scripts/_cutover_step2_grants_policies.py.

Revision ID: 184
Revises: 183
Create Date: 2026-12-09
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy import text

revision = "184"
down_revision = "183"
branch_labels = None
depends_on = None

_FN = "public.claim_account_deletion(interval)"
_OLD = "UPDATE public.users SET deletion_state = 'purging', is_active = false"
_NEW = (
    "UPDATE public.users SET deletion_state = 'purging', is_active = false,"
    " credential_generation = credential_generation + 1"
)


def _fail(msg: str) -> None:
    raise RuntimeError(f"184: {msg}; nothing was changed")


def _guarded(role: str, stmt: str) -> str:
    return (f"IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN {stmt} "
            "END IF;")


def _fn_state(bind) -> tuple[str, str, bool, str]:
    return tuple(bind.execute(text(
        f"SELECT pg_get_functiondef('{_FN}'::regprocedure), pg_get_userbyid(proowner), prosecdef,"
        f" coalesce(array_to_string(proacl, ','), '') FROM pg_proc WHERE oid = '{_FN}'::regprocedure"
    )).one())


def _replace_as_owner(bind, definition: str) -> None:
    """CREATE OR REPLACE as bridgeleads_purge, 113/120's hand-over (owner, ACL kept)."""
    superuser = bind.execute(text("SELECT rolsuper FROM pg_roles WHERE rolname = current_user")).scalar()
    if not superuser:
        op.execute("GRANT bridgeleads_purge TO CURRENT_USER WITH SET TRUE, INHERIT FALSE")
    op.execute("GRANT CREATE ON SCHEMA public TO bridgeleads_purge")
    op.execute("SET LOCAL ROLE bridgeleads_purge")
    op.execute(definition)
    op.execute("RESET ROLE")
    op.execute("REVOKE CREATE ON SCHEMA public FROM bridgeleads_purge")
    if not superuser:
        op.execute("REVOKE bridgeleads_purge FROM CURRENT_USER")
    stray = bind.execute(text(
        "SELECT count(*) FROM pg_auth_members m WHERE m.roleid = 'bridgeleads_purge'::regrole"
        " AND (m.member <> current_user::regrole OR m.set_option OR m.inherit_option)"
    )).scalar()
    if stray:
        _fail("unexpected membership in bridgeleads_purge")


def _rewrite(bind, old: str, new: str) -> None:
    before, owner, secdef, acl = _fn_state(bind)
    if before.count(old) != 1:
        _fail(f"expected the purging UPDATE once in claim_account_deletion, found {before.count(old)}")
    after = before.replace(old, new)
    _replace_as_owner(bind, after)
    if _fn_state(bind) != (after, owner, secdef, acl):
        _fail("claim_account_deletion did not come back with the same owner/secdef/acl")


def upgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    bind = op.get_bind()

    op.create_table(
        "mfa_challenge_claims",
        sa.Column("jti", sa.Uuid(), primary_key=True),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "claimed_at", sa.DateTime(timezone=True),
            server_default=sa.func.now(), nullable=False,
        ),
    )
    op.create_index("ix_mfa_challenge_claims_expires_at", "mfa_challenge_claims", ["expires_at"])
    op.execute("ALTER TABLE public.mfa_challenge_claims ENABLE ROW LEVEL SECURITY")
    revokes = ["REVOKE ALL ON public.mfa_challenge_claims FROM PUBLIC;"]
    revokes += [_guarded(r, f"REVOKE ALL ON public.mfa_challenge_claims FROM {r};")
                for r in ("anon", "authenticated", "service_role",
                          "bridgeleads_app", "bridgeleads_system")]
    nl = "\n"
    op.execute(
        f"""
        DO $challenge_claims$
        BEGIN
            {nl.join(revokes)}
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_app') THEN
                GRANT SELECT, INSERT ON public.mfa_challenge_claims TO bridgeleads_app;
                CREATE POLICY mfa_challenge_claims_app_select ON public.mfa_challenge_claims
                    FOR SELECT TO bridgeleads_app USING (true);
                CREATE POLICY mfa_challenge_claims_app_insert ON public.mfa_challenge_claims
                    FOR INSERT TO bridgeleads_app WITH CHECK (true);
            END IF;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_system') THEN
                GRANT SELECT, DELETE ON public.mfa_challenge_claims TO bridgeleads_system;
                CREATE POLICY mfa_challenge_claims_system_select ON public.mfa_challenge_claims
                    FOR SELECT TO bridgeleads_system USING (true);
                CREATE POLICY mfa_challenge_claims_system_delete ON public.mfa_challenge_claims
                    FOR DELETE TO bridgeleads_system USING (true);
            END IF;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_purge') THEN
                GRANT SELECT (credential_generation), UPDATE (credential_generation)
                    ON public.users TO bridgeleads_purge;
            END IF;
        END
        $challenge_claims$;
        """
    )
    op.add_column("user_sessions", sa.Column("credential_generation", sa.BigInteger(), nullable=True))
    if bind.execute(text("SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_purge'")).first():
        _rewrite(bind, _OLD, _NEW)
    else:
        _fail("bridgeleads_purge (migration 112) is missing")


def downgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    bind = op.get_bind()
    _rewrite(bind, _NEW, _OLD)
    op.execute(
        """
        DO $challenge_claims_down$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_purge') THEN
                REVOKE SELECT (credential_generation), UPDATE (credential_generation)
                    ON public.users FROM bridgeleads_purge;
            END IF;
        END
        $challenge_claims_down$;
        """
    )
    op.drop_column("user_sessions", "credential_generation")
    op.drop_table("mfa_challenge_claims")
