"""Let the app manage webhook endpoints (Public API P4c-1).

App role: its own endpoints only (RLS), and only the columns management needs. It cannot
change where an endpoint points, invent a disabled or rotated state at creation, or touch
an event or a delivery. Role-guarded like 192, mirrored in scripts/provision_rls_roles.sql
and scripts/apply_rls_cutover_policies.sql.

Switching an endpoint off, by its owner or by the worker, cancels every delivery it still
owes, leased ones included: cancel_webhook_deliveries() clears the lease, so a sender that
is still out can store nothing, and switching the endpoint back on resurrects nothing. A
request already on its way still arrives. SECURITY DEFINER because the app holds nothing on
deliveries; it runs as the owner of the schema, like publish_webhook_event() (197).

Revision ID: 199
Revises: 198
Create Date: 2026-12-22
"""
from alembic import op
from sqlalchemy import text

revision = "199"
down_revision = "198"
branch_labels = None
depends_on = None

_TENANT = "user_id = NULLIF(current_setting('app.current_user_id', true), '')::uuid"
_APP_SQL = f"""
    GRANT SELECT, DELETE ON public.webhook_endpoints TO bridgeleads_app;
    GRANT INSERT (id, user_id, url, description, event_types, secret)
        ON public.webhook_endpoints TO bridgeleads_app;
    GRANT UPDATE (description, event_types, enabled, disabled_reason, failing_since,
                  secret, prev_secret, prev_secret_expires_at)
        ON public.webhook_endpoints TO bridgeleads_app;
    CREATE POLICY webhook_endpoints_app_select ON public.webhook_endpoints
        FOR SELECT TO bridgeleads_app USING ({_TENANT});
    CREATE POLICY webhook_endpoints_app_insert ON public.webhook_endpoints
        FOR INSERT TO bridgeleads_app WITH CHECK ({_TENANT});
    CREATE POLICY webhook_endpoints_app_update ON public.webhook_endpoints
        FOR UPDATE TO bridgeleads_app USING ({_TENANT}) WITH CHECK ({_TENANT});
    CREATE POLICY webhook_endpoints_app_delete ON public.webhook_endpoints
        FOR DELETE TO bridgeleads_app USING ({_TENANT});
"""


def _if_app(sql: str) -> None:
    op.execute(f"""DO $g$ BEGIN
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_app') THEN {sql} END IF;
    END $g$;""")


def upgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.execute("""
        CREATE FUNCTION public.cancel_webhook_deliveries() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
        BEGIN
            UPDATE public.webhook_deliveries
               SET status = 'cancelled', last_error = 'endpoint_disabled',
                   claimed_at = NULL, claim_token = NULL
             WHERE endpoint_id = NEW.id AND user_id = NEW.user_id
               AND status IN ('pending', 'sending');
            RETURN NULL;
        END
        $fn$;
        REVOKE ALL ON FUNCTION public.cancel_webhook_deliveries() FROM PUBLIC;
        DO $g$
        DECLARE r text;
        BEGIN
            FOR r IN SELECT rolname FROM pg_roles WHERE rolname IN
                ('anon', 'authenticated', 'service_role', 'bridgeleads_app', 'bridgeleads_system')
            LOOP
                EXECUTE format('REVOKE ALL ON FUNCTION public.cancel_webhook_deliveries() FROM %I', r);
            END LOOP;
        END $g$;
        CREATE TRIGGER webhook_endpoints_disabled AFTER UPDATE OF enabled ON public.webhook_endpoints
            FOR EACH ROW WHEN (OLD.enabled AND NOT NEW.enabled)
            EXECUTE FUNCTION public.cancel_webhook_deliveries();
    """)
    _if_app(_APP_SQL)


def downgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    for verb in ("select", "insert", "update", "delete"):
        op.execute(f"DROP POLICY IF EXISTS webhook_endpoints_app_{verb} ON public.webhook_endpoints")
    _if_app("REVOKE ALL ON public.webhook_endpoints FROM bridgeleads_app;")
    op.execute("DROP TRIGGER webhook_endpoints_disabled ON public.webhook_endpoints")
    op.execute("DROP FUNCTION public.cancel_webhook_deliveries()")
