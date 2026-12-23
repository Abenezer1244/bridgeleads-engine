"""api_keys: named, scoped public API keys (Public API Phase 2a).

One row per key (src/api/public_keys.py). The token is shown once; the row keeps
its public `key_id` (the lookup key, unique) and `secret_hash`, an HMAC of the
whole token under the server pepper `pepper_version`. Keys authenticate /api/v1
only. No DELETE for the app: a key is revoked by stamping `revoked_at`, so the row
stays as history; the user's own row going away (ON DELETE CASCADE) removes it.

RLS: the app reads, inserts and updates only its own tenant's keys (the
app.current_user_id GUC). The API must find a key BEFORE it knows the tenant, so
that one lookup goes through api_key_for_auth(key_id): SECURITY DEFINER, pinned
search_path, exactly one key_id in, only the columns verification needs out.
EXECUTE goes to bridgeleads_app alone. The app may UPDATE only last_used_at and
revoked_at; the system role (revocation sweeps) only revoked_at. A trigger makes
revocation final for every role, the owner included, and freezes the columns
that identify a key. Role-guarded grants and policies (CI has no runtime roles)
are mirrored in scripts/provision_rls_roles.sql and installed idempotently by
scripts/apply_rls_cutover_policies.sql, which runs after the roles exist.

Downgrade drops the table: every key stops working.

Revision ID: 192
Revises: 191
Create Date: 2026-12-19
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "192"
down_revision = "191"
branch_labels = None
depends_on = None

_GUC_PREDICATE = "user_id = NULLIF(current_setting('app.current_user_id', true), '')::uuid"


def upgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.create_table(
        "api_keys",
        sa.Column("id", UUID(as_uuid=False), primary_key=True),
        sa.Column(
            "user_id", UUID(as_uuid=False),
            sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=False,
        ),
        sa.Column("name", sa.String(64), nullable=False),
        sa.Column("key_id", sa.String(16), nullable=False),
        sa.Column("secret_hash", sa.String(64), nullable=False),
        sa.Column("pepper_version", sa.String(8), nullable=False),
        sa.Column("scopes", JSONB(), nullable=False),
        sa.Column("credential_generation", sa.BigInteger(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(),
                  nullable=False),
        sa.Column("last_used_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.UniqueConstraint("key_id", name="uq_api_keys_key_id"),
        sa.CheckConstraint("key_id ~ '^[a-z2-7]{16}$'", name="ck_api_keys_key_id"),
        sa.CheckConstraint("secret_hash ~ '^[0-9a-f]{64}$'", name="ck_api_keys_secret_hash"),
        sa.CheckConstraint("jsonb_typeof(scopes) = 'array'", name="ck_api_keys_scopes_array"),
        sa.CheckConstraint("length(btrim(name)) > 0", name="ck_api_keys_name"),
    )
    op.create_index("ix_api_keys_user_id", "api_keys", ["user_id"])
    op.execute("ALTER TABLE public.api_keys ENABLE ROW LEVEL SECURITY")
    op.execute(
        """
        CREATE FUNCTION public.api_keys_guard() RETURNS trigger
        LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
        BEGIN
            IF OLD.revoked_at IS NOT NULL AND NEW.revoked_at IS DISTINCT FROM OLD.revoked_at THEN
                RAISE EXCEPTION 'api_keys: a revoked key stays revoked' USING ERRCODE = '42501';
            END IF;
            IF NEW.id IS DISTINCT FROM OLD.id OR NEW.user_id IS DISTINCT FROM OLD.user_id
               OR NEW.key_id IS DISTINCT FROM OLD.key_id
               OR NEW.secret_hash IS DISTINCT FROM OLD.secret_hash
               OR NEW.pepper_version IS DISTINCT FROM OLD.pepper_version
               OR NEW.scopes IS DISTINCT FROM OLD.scopes
               OR NEW.credential_generation IS DISTINCT FROM OLD.credential_generation
               OR NEW.created_at IS DISTINCT FROM OLD.created_at
               OR NEW.expires_at IS DISTINCT FROM OLD.expires_at THEN
                RAISE EXCEPTION 'api_keys: a key is never rewritten, only revoked' USING ERRCODE = '42501';
            END IF;
            RETURN NEW;
        END
        $fn$;
        CREATE TRIGGER api_keys_guard BEFORE UPDATE ON public.api_keys
            FOR EACH ROW EXECUTE FUNCTION public.api_keys_guard();

        CREATE FUNCTION public.api_key_for_auth(p_key_id text)
        RETURNS TABLE (id uuid, user_id uuid, secret_hash text, pepper_version text,
                       scopes jsonb, credential_generation bigint,
                       expires_at timestamptz, revoked_at timestamptz)
        LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
            SELECT k.id, k.user_id, k.secret_hash, k.pepper_version, k.scopes,
                   k.credential_generation, k.expires_at, k.revoked_at
            FROM public.api_keys k WHERE k.key_id = p_key_id
        $fn$;
        REVOKE ALL ON FUNCTION public.api_key_for_auth(text) FROM PUBLIC;
        """
    )
    op.execute(
        f"""
        DO $api_keys$
        BEGIN
            REVOKE ALL ON public.api_keys FROM PUBLIC;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN
                REVOKE ALL ON public.api_keys FROM anon;
            END IF;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN
                REVOKE ALL ON public.api_keys FROM authenticated;
            END IF;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
                REVOKE ALL ON public.api_keys FROM service_role;
            END IF;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_app') THEN
                REVOKE ALL ON public.api_keys FROM bridgeleads_app;
                GRANT SELECT, INSERT ON public.api_keys TO bridgeleads_app;
                GRANT UPDATE (last_used_at, revoked_at) ON public.api_keys TO bridgeleads_app;
                GRANT EXECUTE ON FUNCTION public.api_key_for_auth(text) TO bridgeleads_app;
                CREATE POLICY api_keys_app_select ON public.api_keys
                    FOR SELECT TO bridgeleads_app USING ({_GUC_PREDICATE});
                CREATE POLICY api_keys_app_insert ON public.api_keys
                    FOR INSERT TO bridgeleads_app WITH CHECK ({_GUC_PREDICATE});
                CREATE POLICY api_keys_app_update ON public.api_keys
                    FOR UPDATE TO bridgeleads_app
                    USING ({_GUC_PREDICATE}) WITH CHECK ({_GUC_PREDICATE});
            END IF;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_system') THEN
                REVOKE ALL ON public.api_keys FROM bridgeleads_system;
                GRANT SELECT ON public.api_keys TO bridgeleads_system;
                GRANT UPDATE (revoked_at) ON public.api_keys TO bridgeleads_system;
                CREATE POLICY api_keys_system_select ON public.api_keys
                    FOR SELECT TO bridgeleads_system USING (true);
                CREATE POLICY api_keys_system_update ON public.api_keys
                    FOR UPDATE TO bridgeleads_system USING (true) WITH CHECK (true);
            END IF;
        END
        $api_keys$;
        """
    )


def downgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.drop_table("api_keys")
    op.execute("DROP FUNCTION IF EXISTS public.api_key_for_auth(text)")
    op.execute("DROP FUNCTION IF EXISTS public.api_keys_guard()")
