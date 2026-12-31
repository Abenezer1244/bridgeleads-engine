"""Record a webhook event when a run or batch run ends (Public API P4a).

Runs end in about ten places (worker, watchdog, dispatcher, cancel route, scripts), and
scheduled runs of an unavailable record type are INSERTED already failed. A trigger sees
them all, in the writer's own transaction: a rolled-back ending records nothing.

Recording is best effort, on purpose. The run's own ending carries its billing and
delivery, so publish_webhook_event() catches its errors and only warns (source id and
SQLSTATE, no data): a webhook fault never undoes a finished run. A statement timeout or
a lost connection still ends the whole transaction, as it would without this.

Locks: the writer already holds the run's row. Recording takes KEY SHARE on the owner,
which account deletion holds FOR UPDATE while it waits for that run's row, so waiting
here without a limit could deadlock. lock_timeout 250 ms (a setting of the function
only) is below PostgreSQL's 1 s deadlock check: past it, the event is given up.

Only when the owner has an enabled endpoint subscribed to that type; none can exist
before P4c, so until then this records nothing. Runs that are part of a batch record
nothing: the batch does. Data is ids, counts and dates.

SECURITY DEFINER: the application role ends runs too (cancel) and must not be able to
write events itself. The owner needs BYPASSRLS before FORCE
(scripts/apply_rls_force.sql checks it) and must never be bridgeleads_purge, which the
deletion fence lets through.

Downgrade drops the triggers and the function; recorded events stay.

Revision ID: 197
Revises: 196
Create Date: 2026-12-22
"""
from alembic import op
from sqlalchemy import text

revision = "197"
down_revision = "196"
branch_labels = None
depends_on = None

_JOB_END = "('done', 'failed', 'cancelled')"
# Resolved run dates are MM/DD/YYYY strings; the API speaks ISO.
_ISO = ("CASE WHEN NEW.{c} ~ '^[0-9]{{2}}/[0-9]{{2}}/[0-9]{{4}}$' THEN"
        " right(NEW.{c}, 4) || '-' || left(NEW.{c}, 2) || '-' || substr(NEW.{c}, 4, 2) END")


def upgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.execute(f"""
        CREATE FUNCTION public.publish_webhook_event() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER
        SET search_path = pg_catalog, pg_temp
        SET lock_timeout = '250ms'
        SET timezone = 'UTC' AS $fn$
        DECLARE
            v_type text;
            v_data jsonb;
            v_state text;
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
                IF NOT EXISTS (SELECT 1 FROM public.webhook_endpoints e
                                WHERE e.user_id = NEW.user_id AND e.enabled
                                  AND e.event_types ? v_type) THEN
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
                INSERT INTO public.webhook_events (id, user_id, type, source_id, data)
                VALUES (gen_random_uuid(), NEW.user_id, v_type, NEW.id, v_data)
                ON CONFLICT ON CONSTRAINT uq_webhook_events_source DO NOTHING;
            EXCEPTION WHEN OTHERS THEN
                RAISE WARNING 'webhook event not recorded: %.% sqlstate %',
                    TG_TABLE_NAME, NEW.id, SQLSTATE;
            END;
            RETURN NULL;
        END
        $fn$;
        REVOKE ALL ON FUNCTION public.publish_webhook_event() FROM PUBLIC;
        DO $g$
        DECLARE r text;
        BEGIN
            FOR r IN SELECT rolname FROM pg_roles WHERE rolname IN
                ('anon', 'authenticated', 'service_role', 'bridgeleads_app', 'bridgeleads_system')
            LOOP
                EXECUTE format('REVOKE ALL ON FUNCTION public.publish_webhook_event() FROM %I', r);
            END LOOP;
        END $g$;

        CREATE TRIGGER jobs_webhook_event_ins AFTER INSERT ON public.jobs FOR EACH ROW
            WHEN (NEW.status IN {_JOB_END} AND NEW.trigger <> 'batch')
            EXECUTE FUNCTION public.publish_webhook_event();
        CREATE TRIGGER jobs_webhook_event_upd AFTER UPDATE OF status ON public.jobs FOR EACH ROW
            WHEN (OLD.status NOT IN {_JOB_END} AND NEW.status IN {_JOB_END}
                  AND NEW.trigger <> 'batch')
            EXECUTE FUNCTION public.publish_webhook_event();
        CREATE TRIGGER batch_runs_webhook_event_ins AFTER INSERT ON public.batch_runs FOR EACH ROW
            WHEN (NEW.status IN ('done', 'partial', 'failed'))
            EXECUTE FUNCTION public.publish_webhook_event();
        CREATE TRIGGER batch_runs_webhook_event_upd AFTER UPDATE OF status ON public.batch_runs
            FOR EACH ROW
            WHEN (OLD.status NOT IN ('done', 'partial', 'failed', 'cancelled')
                  AND NEW.status IN ('done', 'partial', 'failed'))
            EXECUTE FUNCTION public.publish_webhook_event();
    """)


def downgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    for table in ("jobs", "batch_runs"):
        for when in ("ins", "upd"):
            op.execute(f"DROP TRIGGER IF EXISTS {table}_webhook_event_{when} ON public.{table}")
    op.execute("DROP FUNCTION IF EXISTS public.publish_webhook_event()")
