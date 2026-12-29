"""Nothing is sent to a webhook address until its owner proves they receive there.

A new endpoint starts switched off, with disabled_reason 'unverified'. Until verified_at is
set it can be sent test events only, and their body carries a code its owner gives back
(src/api/webhook_endpoints.py). The CHECK holds that whatever the application does.

An endpoint that is already here has proved nothing: it is switched off, and what it was
still owed is cancelled by 199's trigger.

create_webhook_test() (201) also accepts an endpoint that is not verified yet. Replaced in
place, so it keeps its owner and grants.

Rollout: this migration first (the release step), then API, worker, beat and webhooks
together. While old and new overlap, an older sender cancels a new endpoint's test (send
another) and an older API instance cannot switch a new endpoint on; neither can send it an
event. Rolling the code back needs the downgrade too, or no new endpoint can be switched on.

Mirrored in scripts/provision_rls_roles.sql and scripts/_cutover_step2_grants_policies.py.

Revision ID: 210
Revises: 209
Create Date: 2026-12-29
"""
from alembic import op

revision = "210"
down_revision = "209"
branch_labels = None
depends_on = None


def _create_webhook_test(allowed: str) -> str:
    """201's function, with who may be sent a test."""
    return f"""
        CREATE OR REPLACE FUNCTION public.create_webhook_test(p_endpoint uuid) RETURNS uuid
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
        DECLARE
            v_uid uuid := NULLIF(current_setting('app.current_user_id', true), '')::uuid;
            v_event uuid := gen_random_uuid();
            v_delivery uuid := gen_random_uuid();
        BEGIN
            PERFORM 1 FROM public.webhook_endpoints e
              WHERE e.id = p_endpoint AND e.user_id = v_uid AND {allowed} FOR UPDATE;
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
        $fn$;"""


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        ALTER TABLE public.webhook_endpoints ADD COLUMN verified_at timestamptz;
        UPDATE public.webhook_endpoints SET enabled = false, disabled_reason = 'unverified';
    """)
    op.execute("""
        ALTER TABLE public.webhook_endpoints
            ALTER COLUMN enabled SET DEFAULT false,
            ALTER COLUMN disabled_reason SET DEFAULT 'unverified',
            ADD CONSTRAINT ck_webhook_endpoints_verified CHECK (NOT enabled OR verified_at IS NOT NULL);
        DO $g$ BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_app') THEN
                GRANT UPDATE (verified_at) ON public.webhook_endpoints TO bridgeleads_app;
            END IF;
        END $g$;
    """)
    op.execute(_create_webhook_test("(e.enabled OR e.verified_at IS NULL)"))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(_create_webhook_test("e.enabled"))
    op.execute("""
        ALTER TABLE public.webhook_endpoints
            DROP COLUMN verified_at,  -- and its CHECK
            ALTER COLUMN enabled SET DEFAULT true,
            ALTER COLUMN disabled_reason DROP DEFAULT;
    """)
