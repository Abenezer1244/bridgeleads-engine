"""What the final review of the public API found in the database (Public API P10).

1. results.enrichment_data is json, which stores a \\u0000 escape or half a surrogate pair that
   every ->> on the row then refuses: one such row would break an account's lead feed, results
   page and exports until someone repaired it. A trigger drops them as they are written,
   whichever of the many writers it was. (Production held none on 2026-12-24.)
2. 197's trigger gives up after 250 ms rather than hold up a run, and the event was lost. Two
   more triggers let src/workers/webhooks.py ask again: a no-change status update under
   app.webhook_republish. The unique (user, type, source) keeps it to one event, and
   it is dated when the run ended: an endpoint added since is not sent it.
3. webhook_events.created_at was the start of the run's transaction, so an endpoint added
   before the run ended could look newer than its event and get nothing. An endpoint's was the
   start of its own, before the wait for the account's lock.

4. webhook_endpoints.last_failed_at, so an hour's alert counts who failed in that hour and not
   an endpoint that failed yesterday and has had nothing to send since.

Runs write jobs and results in one transaction, so the tables are locked together or not at
all, never waiting for one while holding another: that could deadlock with a customer's run.

Revision ID: 203
Revises: 202
Create Date: 2026-12-24
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy import text

revision = "203"
down_revision = "202"
branch_labels = None
depends_on = None

_AGAIN = "current_setting('app.webhook_republish', true) = 'on' AND OLD.status = NEW.status"
_REPUBLISH = {
    "jobs": "NEW.status IN ('done', 'failed', 'cancelled') AND NEW.trigger <> 'batch'",
    "batch_runs": "NEW.status IN ('done', 'partial', 'failed')",
}


def _lock(mode: str) -> None:
    """All the tables at one instant, tried for up to a minute."""
    op.execute(text(f"""
        DO $$
        BEGIN
            FOR i IN 1..600 LOOP
                BEGIN
                    LOCK TABLE public.webhook_events, public.webhook_endpoints IN ACCESS EXCLUSIVE MODE NOWAIT;
                    LOCK TABLE public.results, public.jobs, public.batch_runs IN {mode} MODE NOWAIT;
                    RETURN;
                EXCEPTION WHEN lock_not_available THEN  -- gives back whichever it did get
                    PERFORM pg_sleep(0.1);
                END;
            END LOOP;
            RAISE EXCEPTION 'migration 203: the tables stayed busy for a minute; run it again';
        END $$;
    """))


def upgrade() -> None:
    _lock("SHARE ROW EXCLUSIVE")
    op.get_bind().exec_driver_sql(r"""
        CREATE FUNCTION public.readable_enrichment_data() RETURNS trigger
        LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
        BEGIN
            -- Kept: an escaped backslash (so the text "\u0000" survives) and a whole surrogate
            -- pair. The longest match wins, so only a NUL or half a pair is dropped.
            NEW.enrichment_data := regexp_replace(NEW.enrichment_data::text,
                '(\\\\|\\u[dD][89abAB][0-9a-fA-F]{2}\\u[dD][c-fC-F][0-9a-fA-F]{2})'
                '|\\u(?:0000|[dD][89a-fA-F][0-9a-fA-F]{2})', '\1', 'g')::json;
            RETURN NEW;
        END
        $fn$;
        CREATE TRIGGER results_readable_enrichment_data
            BEFORE INSERT OR UPDATE OF enrichment_data ON public.results FOR EACH ROW
            WHEN (NEW.enrichment_data::text ~ '\\u(0000|[dD][89a-fA-F])')
            EXECUTE FUNCTION public.readable_enrichment_data();
    """.replace("%", "%%"))
    for table, ended in _REPUBLISH.items():
        op.execute(text(f"CREATE TRIGGER {table}_webhook_event_again AFTER UPDATE OF status ON public.{table} "
                        f"FOR EACH ROW WHEN ({_AGAIN} AND {ended}) EXECUTE FUNCTION public.publish_webhook_event()"))
    for table in ("webhook_events", "webhook_endpoints"):
        op.execute(f"ALTER TABLE public.{table} ALTER COLUMN created_at SET DEFAULT clock_timestamp()")
    op.execute(text("""
        CREATE FUNCTION public.date_republished_event() RETURNS trigger
        LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
        BEGIN
            NEW.created_at := coalesce(NEW.data ->> 'finished_at', NEW.data ->> 'completed_at',
                                       NEW.created_at::text)::timestamptz;
            RETURN NEW;
        END
        $fn$;
        CREATE TRIGGER webhook_events_republished BEFORE INSERT ON public.webhook_events FOR EACH ROW
            WHEN (current_setting('app.webhook_republish', true) = 'on')
            EXECUTE FUNCTION public.date_republished_event();
    """))
    op.add_column("webhook_endpoints", sa.Column("last_failed_at", sa.DateTime(timezone=True)))
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_system') THEN
                GRANT UPDATE (last_failed_at) ON public.webhook_endpoints TO bridgeleads_system;
            END IF;
        END $$;
    """)


def downgrade() -> None:
    _lock("ACCESS EXCLUSIVE")
    op.drop_column("webhook_endpoints", "last_failed_at")
    op.execute("DROP TRIGGER IF EXISTS webhook_events_republished ON public.webhook_events")
    op.execute("DROP FUNCTION IF EXISTS public.date_republished_event()")
    for table in ("webhook_events", "webhook_endpoints"):
        op.execute(f"ALTER TABLE public.{table} ALTER COLUMN created_at SET DEFAULT now()")
    for table in _REPUBLISH:
        op.execute(f"DROP TRIGGER IF EXISTS {table}_webhook_event_again ON public.{table}")
    op.execute("DROP TRIGGER IF EXISTS results_readable_enrichment_data ON public.results")
    op.execute("DROP FUNCTION IF EXISTS public.readable_enrichment_data()")
