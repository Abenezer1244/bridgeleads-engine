"""Send a finished run's email and webhook even when its worker dies first.

jobs.delivery_channels names what a run still has to queue (its email, its webhook). It is
set in the same transaction that marks the run done; each leaves it once queued. A sweep
queues what is still there past jobs.delivery_due_at.

Nullable columns without a default rewrite nothing. The partial index is built
CONCURRENTLY, as its own statement, like 178.

Revision ID: 203
Revises: 202
Create Date: 2026-12-25
"""
from alembic import op
from sqlalchemy import text

revision = "203"
down_revision = "202"
branch_labels = None
depends_on = None

_INDEX = "ix_jobs_delivery_due"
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
            conn.execute(text(
                "ALTER TABLE public.jobs ADD COLUMN IF NOT EXISTS delivery_due_at timestamptz, "
                "ADD COLUMN IF NOT EXISTS delivery_channels text[]"))
            if conn.execute(_INVALID_CHECK, {"name": _INDEX}).first():
                conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_INDEX}"))
            conn.execute(text(
                f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {_INDEX} ON public.jobs "
                "(delivery_due_at) WHERE delivery_due_at IS NOT NULL"))
        finally:
            conn.execute(text("RESET lock_timeout"))


def downgrade() -> None:
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_INDEX}"))
        conn.execute(text("ALTER TABLE public.jobs DROP COLUMN IF EXISTS delivery_due_at, "
                          "DROP COLUMN IF EXISTS delivery_channels"))
