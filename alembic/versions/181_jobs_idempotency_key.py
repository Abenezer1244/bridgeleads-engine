"""Idempotent run start: jobs.idempotency_key + a per-user unique index.

POST /jobs already refuses a second ACTIVE run per scraper (migration 104), but a
client whose create response was lost and that retries after the first run has
FINISHED started a second run. The client now sends an idempotency key with the
create; a replay with the same key returns the original job instead of starting
another. Keys are unique per user, for as long as the job row lives.

Two steps, each restartable:
  1. ADD COLUMN (nullable, no default: a catalog-only change) under a short
     lock_timeout, in its own transaction, so the table lock is released before
  2. CREATE UNIQUE INDEX CONCURRENTLY in an autocommit block, dropping an INVALID
     leftover from an interrupted earlier build first (pattern of 130/178).
The index is partial (idempotency_key IS NOT NULL): rows created without a key,
which is every existing row and every scheduled or batch run, are not indexed.
Listed in alembic/env.py CONCURRENT_INDEXES so autogenerate never proposes a
blocking create.

Downgrade: roll back the code that sends/reads the key FIRST, then drop the index
concurrently and the column under a short lock_timeout. Dropping the column
erases replay history (a later retry could start a second run).

Revision ID: 181
Revises: 180
Create Date: 2026-12-04
"""

from alembic import op
from sqlalchemy import text

revision = "181"
down_revision = "180"
branch_labels = None
depends_on = None

_INDEX = "uq_jobs_user_idempotency_key"
_CREATE = (
    f"CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS {_INDEX} "
    "ON public.jobs (user_id, idempotency_key) WHERE idempotency_key IS NOT NULL"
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
            # Its own (autocommit) statement: the brief ACCESS EXCLUSIVE lock of
            # ADD COLUMN is released before the long concurrent build starts.
            conn.execute(text(
                "ALTER TABLE public.jobs ADD COLUMN IF NOT EXISTS idempotency_key VARCHAR(64)"
            ))
            if conn.execute(_INVALID_CHECK, {"name": _INDEX}).first():
                conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_INDEX}"))
            conn.execute(text(_CREATE))
        finally:
            conn.execute(text("RESET lock_timeout"))


def downgrade() -> None:
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_INDEX}"))
        conn.execute(text("SET lock_timeout = '5s'"))
        try:
            conn.execute(text("ALTER TABLE public.jobs DROP COLUMN IF EXISTS idempotency_key"))
        finally:
            conn.execute(text("RESET lock_timeout"))
