"""What the final review of the public API found in the database (Public API P10).

1. results.enrichment_data is json, which stores a \\u0000 escape or half a surrogate pair that
   every ->> on the row then refuses: one such row would break an account's lead feed, results
   page and exports until someone repaired it. A trigger drops them as they are written,
   whichever of the many writers it was. (Production held none on 2026-12-24.)
2. 197's trigger gives up after 250 ms rather than hold up a run, and the event was lost. Two
   more triggers let src/workers/webhooks.py ask again: a no-change status update under
   app.webhook_republish. The unique (user, type, source) keeps it to one event.
3. webhook_events.created_at was the start of the run's transaction, so an endpoint added
   before the run ended could look newer than its event and get nothing.

Runs write jobs and results in one transaction, so the tables are locked together or not at
all, never waiting for one while holding another: that could deadlock with a customer's run.

Revision ID: 203
Revises: 202
Create Date: 2026-12-24
"""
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
    """All four tables at one instant, tried for up to a minute."""
    op.execute(text(f"""
        DO $$
        BEGIN
            FOR i IN 1..600 LOOP
                BEGIN
                    LOCK TABLE public.webhook_events IN ACCESS EXCLUSIVE MODE NOWAIT;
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
        DECLARE v text := NEW.enrichment_data::text;
        BEGIN
            -- An even run of backslashes before it: the escape itself, not the text "\u0000".
            v := regexp_replace(v, '(?<!\\)((?:\\\\)*)\\u0000', '\1', 'g');
            IF NOT pg_input_is_valid(v, 'jsonb') THEN  -- half a surrogate pair
                v := regexp_replace(v, '(?<!\\)((?:\\\\)*)\\u[dD][89a-fA-F][0-9a-fA-F]{2}', '\1', 'g');
            END IF;
            NEW.enrichment_data := v::json;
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
    op.execute("ALTER TABLE public.webhook_events ALTER COLUMN created_at SET DEFAULT clock_timestamp()")


def downgrade() -> None:
    _lock("ACCESS EXCLUSIVE")
    op.execute("ALTER TABLE public.webhook_events ALTER COLUMN created_at SET DEFAULT now()")
    for table in _REPUBLISH:
        op.execute(f"DROP TRIGGER IF EXISTS {table}_webhook_event_again ON public.{table}")
    op.execute("DROP TRIGGER IF EXISTS results_readable_enrichment_data ON public.results")
    op.execute("DROP FUNCTION IF EXISTS public.readable_enrichment_data()")
