"""Idempotent run start: jobs.idempotency_key + a per-user unique index.

POST /jobs already refuses a second ACTIVE run per scraper (migration 104), but a
client whose create response was lost and that retries after the first run has
FINISHED started a second run. The client now sends an idempotency key with the
create; a replay with the same key returns the original job instead of starting
another. Keys are unique per user, for as long as the job row lives.

Two steps, each restartable (an interrupted run is simply run again):
  1. ADD COLUMN IF NOT EXISTS (nullable, no default: a catalog-only change) under
     a short lock_timeout, as its own autocommitted statement, so the table lock
     is released before
  2. CREATE UNIQUE INDEX CONCURRENTLY. An index of this name that is INVALID (an
     interrupted earlier build) or of another shape is dropped and rebuilt first.
The index is partial (idempotency_key IS NOT NULL): rows created without a key,
which is every existing row and every scheduled or batch run, are not indexed.
Listed in alembic/env.py CONCURRENT_INDEXES so autogenerate never proposes a
blocking create.

Downgrade: roll back the code that sends/reads the key FIRST, and finish the
downgrade before keyed code is deployed again. It drops the index concurrently and
then the column, both under a short lock_timeout. Dropping the column erases
replay history (a later retry could start a second run).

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
# The server's own rendering of the index this migration builds: anything else of
# this name on public.jobs is rebuilt.
_INDEX_DEF = (
    f"CREATE UNIQUE INDEX {_INDEX} ON public.jobs USING btree (user_id, idempotency_key) "
    "WHERE (idempotency_key IS NOT NULL)"
)
_CREATE = (
    f"CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS {_INDEX} "
    "ON public.jobs (user_id, idempotency_key) WHERE idempotency_key IS NOT NULL"
)
_EXISTING = text(
    "SELECT pg_get_indexdef(i.indexrelid), i.indisvalid FROM pg_class c "
    "JOIN pg_index i ON i.indexrelid = c.oid "
    "JOIN pg_class t ON t.oid = i.indrelid "
    "JOIN pg_namespace n ON n.oid = t.relnamespace "
    "WHERE n.nspname = 'public' AND t.relname = 'jobs' AND c.relname = :name"
)


def _add_column(conn) -> None:
    conn.execute(text("SET lock_timeout = '5s'"))
    try:
        conn.execute(text(
            "ALTER TABLE public.jobs ADD COLUMN IF NOT EXISTS idempotency_key VARCHAR(64)"
        ))
    finally:
        conn.execute(text("RESET lock_timeout"))


def _build_index(conn) -> None:
    existing = conn.execute(_EXISTING, {"name": _INDEX}).first()
    if existing is not None and (not existing[1] or existing[0] != _INDEX_DEF):
        conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_INDEX}"))
    conn.execute(text("SET lock_timeout = '5s'"))
    try:
        conn.execute(text(_CREATE))
    finally:
        conn.execute(text("RESET lock_timeout"))


def _drop(conn) -> None:
    conn.execute(text("SET lock_timeout = '5s'"))
    try:
        conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_INDEX}"))
        conn.execute(text("ALTER TABLE public.jobs DROP COLUMN IF EXISTS idempotency_key"))
    finally:
        conn.execute(text("RESET lock_timeout"))


def upgrade() -> None:
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        _add_column(conn)
        _build_index(conn)


def downgrade() -> None:
    with op.get_context().autocommit_block():
        _drop(op.get_bind())
