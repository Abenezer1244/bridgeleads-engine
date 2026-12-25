"""A webhook event goes only to the endpoints that wanted it when it happened.

webhook_events.recipients holds the activation of every endpoint that was on and subscribed
when the event was recorded; the dispatcher sends to nobody else. An endpoint gets a new
activation each time it is switched off, by its owner or by the worker, so what was recorded
before that never reaches it again, not even an event whose transaction was still open then.

The webhook tables are empty in production and stay so until PUBLIC_API_ENABLED is on: this
must deploy before that, and every worker of the release before it must be gone by then
(an old dispatcher ignores recipients). The functions keep their owner and privileges (CREATE OR REPLACE).

Revision ID: 204
Revises: 203
Create Date: 2026-12-25
"""
from alembic import op
from sqlalchemy import text

revision = "204"
down_revision = "203"
branch_labels = None
depends_on = None

_ISO = ("CASE WHEN NEW.{c} ~ '^[0-9]{{2}}/[0-9]{{2}}/[0-9]{{4}}$' THEN"
        " right(NEW.{c}, 4) || '-' || left(NEW.{c}, 2) || '-' || substr(NEW.{c}, 4, 2) END")


def _publish(declare: str, wanted: str, column: str, value: str) -> None:
    """publish_webhook_event() as 197 has it, but for who the event is for."""
    op.execute(f"""
        CREATE OR REPLACE FUNCTION public.publish_webhook_event() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER
        SET search_path = pg_catalog, pg_temp
        SET lock_timeout = '250ms'
        SET timezone = 'UTC' AS $fn$
        DECLARE
            v_type text;
            v_data jsonb;
            v_state text;{declare}
        BEGIN
            BEGIN
                IF TG_TABLE_NAME = 'jobs' THEN
                    v_type := CASE NEW.status WHEN 'done' THEN 'run.completed'
                                              WHEN 'failed' THEN 'run.failed'
                                              ELSE 'run.cancelled' END;
                ELSE
                    v_type := CASE NEW.status WHEN 'failed' THEN 'batch.failed'
                                              ELSE 'batch.completed' END;
                END IF;
                {wanted}
                    RETURN NULL;
                END IF;
                SELECT u.deletion_state INTO v_state FROM public.users u
                 WHERE u.id = NEW.user_id FOR KEY SHARE;
                IF v_state IN ('purging', 'deleted') THEN
                    RETURN NULL;
                END IF;
                IF TG_TABLE_NAME = 'jobs' THEN
                    v_data := jsonb_build_object(
                        'run_id', NEW.id, 'scraper_id', NEW.scraper_config_id,
                        'status', NEW.status,
                        'trigger', CASE WHEN NEW.trigger IN ('manual', 'scheduled', 'test', 'api')
                                        THEN NEW.trigger ELSE 'unknown' END,
                        -- record_count is the billed count only in the write that sets done.
                        'new_leads', CASE WHEN NEW.status = 'done' THEN NEW.record_count END,
                        'date_from', {_ISO.format(c="date_from")},
                        'date_to', {_ISO.format(c="date_to")},
                        'started_at', NEW.started_at, 'finished_at', NEW.finished_at);
                ELSE
                    v_data := jsonb_build_object(
                        'batch_id', NEW.batch_id, 'batch_run_id', NEW.id,
                        'status', NEW.status, 'partial', NEW.status = 'partial',
                        'new_leads', CASE
                            WHEN json_typeof(NEW.delivery_counts -> 'leads_total') = 'number'
                                THEN (NEW.delivery_counts ->> 'leads_total')::integer
                            WHEN NEW.status = 'done' THEN 0 END,
                        'failure_count', CASE WHEN json_typeof(NEW.failed_children) = 'array'
                                              THEN json_array_length(NEW.failed_children) ELSE 0 END,
                        'completed_at', NEW.completed_at);
                END IF;
                INSERT INTO public.webhook_events (id, user_id, type, source_id, data{column})
                VALUES (gen_random_uuid(), NEW.user_id, v_type, NEW.id, v_data{value})
                ON CONFLICT ON CONSTRAINT uq_webhook_events_source DO NOTHING;
            EXCEPTION WHEN OTHERS THEN
                RAISE WARNING 'webhook event not recorded: %.% sqlstate %',
                    TG_TABLE_NAME, NEW.id, SQLSTATE;
            END;
            RETURN NULL;
        END
        $fn$;
    """)


def upgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.execute("""
        ALTER TABLE public.webhook_endpoints
            ADD COLUMN activation uuid NOT NULL DEFAULT gen_random_uuid();
        ALTER TABLE public.webhook_events
            ADD COLUMN recipients uuid[] NOT NULL DEFAULT '{}';
        CREATE FUNCTION public.new_webhook_activation() RETURNS trigger
        LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
        BEGIN
            NEW.activation := gen_random_uuid();
            RETURN NEW;
        END
        $fn$;
        REVOKE ALL ON FUNCTION public.new_webhook_activation() FROM PUBLIC;
        CREATE TRIGGER webhook_endpoints_activation BEFORE UPDATE OF enabled ON public.webhook_endpoints
            FOR EACH ROW WHEN (OLD.enabled AND NOT NEW.enabled)
            EXECUTE FUNCTION public.new_webhook_activation();
    """)
    _publish(
        declare="\n            v_to uuid[];",
        wanted="""SELECT array_agg(e.activation) INTO v_to FROM public.webhook_endpoints e
                 WHERE e.user_id = NEW.user_id AND e.enabled AND e.event_types ? v_type;
                IF v_to IS NULL THEN""",
        column=", recipients", value=", v_to")


def downgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    _publish(
        declare="",
        wanted="""IF NOT EXISTS (SELECT 1 FROM public.webhook_endpoints e
                                WHERE e.user_id = NEW.user_id AND e.enabled
                                  AND e.event_types ? v_type) THEN""",
        column="", value="")
    op.execute("""
        DROP TRIGGER webhook_endpoints_activation ON public.webhook_endpoints;
        DROP FUNCTION public.new_webhook_activation();
        ALTER TABLE public.webhook_events DROP COLUMN recipients;
        ALTER TABLE public.webhook_endpoints DROP COLUMN activation;
    """)
