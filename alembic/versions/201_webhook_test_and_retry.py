"""Test sends and one manual retry per delivery (Public API P4c-3).

The app role still cannot write an event or a delivery. Two SECURITY DEFINER functions do
the two things it may ask for, for the tenant in app.current_user_id and nobody without one:

create_webhook_test(endpoint): one webhook.test event and its delivery. NULL if the endpoint
is not theirs, is off, or still has a test under way: a worker outage must not pile them up.

retry_webhook_delivery(endpoint, delivery): puts an exhausted or cancelled delivery back in
the queue for one more full cycle. Once per delivery (retried_at), at most 30 days after the
event, never a test, and only while the endpoint is on and subscribed. 30 days bounds the
request, not the cycle's last attempt.

Both lock the endpoint before the delivery, as settling does. Callers lock the account
first, which keeps retention out. The owner is the schema's, like 197 and 199.

Mirrored in scripts/provision_rls_roles.sql and scripts/_cutover_step2_grants_policies.py;
scripts/apply_rls_force.sql checks the owner.

Revision ID: 201
Revises: 200
Create Date: 2026-12-22
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy import text

revision = "201"
down_revision = "200"
branch_labels = None
depends_on = None

_TENANT = "NULLIF(current_setting('app.current_user_id', true), '')::uuid"
_TEST = "public.create_webhook_test(uuid)"
_RETRY = "public.retry_webhook_delivery(uuid, uuid)"
_DEFINER = "LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp"


def upgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.add_column("webhook_deliveries", sa.Column("retried_at", sa.DateTime(timezone=True)))
    op.execute(f"""
        CREATE FUNCTION public.create_webhook_test(p_endpoint uuid) RETURNS uuid
        {_DEFINER} AS $fn$
        DECLARE
            v_uid uuid := {_TENANT};
            v_event uuid := gen_random_uuid();
            v_delivery uuid := gen_random_uuid();
        BEGIN
            PERFORM 1 FROM public.webhook_endpoints e
              WHERE e.id = p_endpoint AND e.user_id = v_uid AND e.enabled FOR UPDATE;
            IF NOT FOUND OR EXISTS (
                SELECT 1 FROM public.webhook_deliveries d JOIN public.webhook_events ev ON ev.id = d.event_id
                 WHERE d.endpoint_id = p_endpoint AND d.status IN ('pending', 'sending')
                   AND ev.type = 'webhook.test') THEN
                RETURN NULL;
            END IF;
            -- Already fanned out: it is addressed to this endpoint alone.
            INSERT INTO public.webhook_events (id, user_id, type, source_id, data, fanned_out_at)
            VALUES (v_event, v_uid, 'webhook.test', v_event,
                    jsonb_build_object('endpoint_id', p_endpoint), now());
            INSERT INTO public.webhook_deliveries (id, user_id, event_id, endpoint_id)
            VALUES (v_delivery, v_uid, v_event, p_endpoint);
            RETURN v_delivery;
        END
        $fn$;

        CREATE FUNCTION public.retry_webhook_delivery(p_endpoint uuid, p_delivery uuid) RETURNS boolean
        {_DEFINER} AS $fn$
        DECLARE
            v_uid uuid := {_TENANT};
            v_types jsonb;
        BEGIN
            SELECT e.event_types INTO v_types FROM public.webhook_endpoints e
             WHERE e.id = p_endpoint AND e.user_id = v_uid AND e.enabled FOR UPDATE;
            IF NOT FOUND THEN
                RETURN false;
            END IF;
            -- An ended delivery holds no lease (ck_webhook_deliveries_lease), and no endpoint
            -- can subscribe to webhook.test (ck_webhook_endpoints_event_types).
            UPDATE public.webhook_deliveries d
               SET status = 'pending', attempts = 0, next_attempt_at = now(), retried_at = now(),
                   last_status_code = NULL, last_error = NULL
              FROM public.webhook_events ev
             WHERE d.id = p_delivery AND d.endpoint_id = p_endpoint AND d.user_id = v_uid
               AND d.status IN ('exhausted', 'cancelled') AND d.retried_at IS NULL
               AND ev.id = d.event_id AND v_types ? ev.type
               AND ev.created_at > now() - interval '30 days';
            RETURN FOUND;
        END
        $fn$;

        REVOKE ALL ON FUNCTION {_TEST}, {_RETRY} FROM PUBLIC;
        DO $g$
        DECLARE r text;
        BEGIN
            FOR r IN SELECT rolname FROM pg_roles WHERE rolname IN
                ('anon', 'authenticated', 'service_role', 'bridgeleads_app', 'bridgeleads_system')
            LOOP
                EXECUTE format('REVOKE ALL ON FUNCTION {_TEST}, {_RETRY} FROM %I', r);
            END LOOP;
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_app') THEN
                GRANT EXECUTE ON FUNCTION {_TEST}, {_RETRY} TO bridgeleads_app;
                GRANT SELECT (retried_at) ON public.webhook_deliveries TO bridgeleads_app;
            END IF;
        END $g$;
    """)


def downgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.execute(f"DROP FUNCTION {_TEST}, {_RETRY}")
    op.drop_column("webhook_deliveries", "retried_at")
