"""Index DONE jobs by (user_id, scraper_config_id, created_at, id) for GET /analytics/summary.

The dashboard summary finds each scraper's FIRST PRODUCTIVE RUN: its
earliest-created DONE job with a qualifying lead. With only (user_id, created_at)
the lookup walks the account's whole run history in date order, discarding other
scrapers' runs, once per scraper: quadratic for an account with many scrapers
added over time. This partial index lets each lookup read just that scraper's
DONE runs, already in (created_at, id) order, and stop at the first productive one.

Built CONCURRENTLY in an autocommit block so the jobs table is never locked for
writes, dropping a dead INVALID leftover from an interrupted earlier build first
(same pattern as 130 and 178).

Revision ID: 182
Revises: 181
Create Date: 2026-12-04
"""

from alembic import op
from sqlalchemy import text

revision = "182"
down_revision = "181"
branch_labels = None
depends_on = None

_INDEX = "ix_jobs_user_config_done_created"
_CREATE = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {_INDEX} "
    "ON public.jobs (user_id, scraper_config_id, created_at, id) WHERE status = 'done'"
)
_INVALID_CHECK = text(
    "SELECT 1 FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid "
    "JOIN pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = 'public' AND c.relname = :name AND NOT i.indisvalid"
)


def upgrade() -> None:
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        conn.execute(text("SET lock_timeout = '5s'"))
        try:
            if conn.execute(_INVALID_CHECK, {"name": _INDEX}).first():
                conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_INDEX}"))
            conn.execute(text(_CREATE))
        finally:
            conn.execute(text("RESET lock_timeout"))


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.get_bind().execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_INDEX}"))
