"""Index jobs (user_id, status, finished_at) for GET /jobs/completed-count.

The dashboard's "Scrapes completed today" asks how many of an account's runs
finished successfully in the viewer's day. The existing (user_id, created_at)
index cannot bound a finished_at range, so without this the count could walk an
account's whole run history on every dashboard poll (Codex review).

Built CONCURRENTLY in an autocommit block so the jobs table is never locked for
writes, dropping a dead INVALID leftover from an interrupted earlier build first
(same pattern as 130).

Revision ID: 178
Revises: 176 (re-chain onto the current head at merge time: 177 is taken by the
in-flight feat/dedup-by-record-type branch; verify a single head before deploy)
Create Date: 2026-11-30
"""

from alembic import op
from sqlalchemy import text

revision = "178"
down_revision = "176"
branch_labels = None
depends_on = None

_INDEX = "ix_jobs_user_status_finished"
_CREATE = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {_INDEX} "
    "ON public.jobs (user_id, status, finished_at)"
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
