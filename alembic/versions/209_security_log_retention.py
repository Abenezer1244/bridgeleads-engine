"""purge_audit_events(): the only way the workers can delete the security log.

Ships unused: SECURITY_LOG_RETENTION_DAYS is 0 (off). bridgeleads_system gets EXECUTE on
this function and still no DELETE on audit_events, so a mistyped setting or a faulty job
cannot remove the last 90 days: the floor is in here, not only in the settings.

SECURITY DEFINER, run as the owner of the schema like 197, 199 and 201: under FORCE RLS
that role must bypass RLS (scripts/apply_rls_force.sql checks it). Mirrored in
scripts/provision_rls_roles.sql and scripts/_cutover_step2_grants_policies.py.

Revision ID: 209
Revises: 208
Create Date: 2026-12-29
"""
from alembic import op

revision = "209"
down_revision = "208"
branch_labels = None
depends_on = None

_FN = "public.purge_audit_events(integer, integer)"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(f"""
        CREATE FUNCTION public.purge_audit_events(p_days integer, p_batch integer) RETURNS integer
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
        DECLARE
            v_deleted integer;
        BEGIN
            IF p_days IS NULL OR p_days < 90 THEN
                RAISE EXCEPTION 'purge_audit_events keeps at least 90 days';
            END IF;
            DELETE FROM public.audit_events WHERE id IN (
                SELECT a.id FROM public.audit_events a
                 WHERE a.created_at < now() - make_interval(days => p_days)
                 ORDER BY a.created_at
                 LIMIT least(greatest(coalesce(p_batch, 1), 1), 5000)
                 FOR UPDATE SKIP LOCKED);
            GET DIAGNOSTICS v_deleted = ROW_COUNT;
            RETURN v_deleted;
        END
        $fn$;
        REVOKE ALL ON FUNCTION {_FN} FROM PUBLIC;
        DO $g$
        DECLARE r text;
        BEGIN
            FOR r IN SELECT rolname FROM pg_roles WHERE rolname IN
                ('anon', 'authenticated', 'service_role', 'bridgeleads_app', 'bridgeleads_system')
            LOOP
                EXECUTE format('REVOKE ALL ON FUNCTION {_FN} FROM %I', r);
            END LOOP;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_system') THEN
                GRANT EXECUTE ON FUNCTION {_FN} TO bridgeleads_system;
            END IF;
        END $g$;
    """)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(f"DROP FUNCTION {_FN}")
