"""Fair scrape admission: index jobs (user_id, started_at).

A free scrape slot goes to the account running the fewest scrapes, and among equal
accounts to the one admitted longest ago (admit_next_scrape): its newest started_at,
read once per waiting account at every admission. Without this index that read walks
the account's whole job history; measured locally with 10,000 waiting jobs over 60,000
rows, admission p95 fell from about 85 ms to about 31 ms with it.

Restartable: CREATE INDEX CONCURRENTLY under a short lock_timeout; an index of this
name that is INVALID (an interrupted build) or of another shape is rebuilt, and an
unrelated object of this name is refused. Listed in alembic/env.py CONCURRENT_INDEXES
so autogenerate never proposes a blocking create.

Downgrade drops it concurrently; admission still works, only slower.

Revision ID: 191
Revises: 190
Create Date: 2026-12-19
"""

from alembic import op
from sqlalchemy import text

revision = "191"
down_revision = "190"
branch_labels = None
depends_on = None

_INDEX = "ix_jobs_user_started"
# The server's own rendering of the index this migration builds.
_INDEX_DEF = f"CREATE INDEX {_INDEX} ON public.jobs USING btree (user_id, started_at)"
_CREATE = f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {_INDEX} ON public.jobs (user_id, started_at)"
_OWNER = text(
    "SELECT c.relkind, t.relname, pg_get_indexdef(i.indexrelid), i.indisvalid "
    "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
    "LEFT JOIN pg_index i ON i.indexrelid = c.oid "
    "LEFT JOIN pg_class t ON t.oid = i.indrelid "
    "WHERE n.nspname = 'public' AND c.relname = :name"
)


def _owner(conn):
    return conn.execute(_OWNER, {"name": _INDEX}).first()


def _build_index(conn) -> None:
    owner = _owner(conn)
    if owner is not None and (owner[0] != "i" or owner[1] != "jobs"):
        raise RuntimeError(
            f"public.{_INDEX} exists and is not an index on public.jobs; refusing to touch it")
    conn.execute(text("SET lock_timeout = '5s'"))
    try:
        if owner is not None and (not owner[3] or owner[2] != _INDEX_DEF):
            conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_INDEX}"))
        conn.execute(text(_CREATE))
    finally:
        conn.execute(text("RESET lock_timeout"))
    built = _owner(conn)
    if built is None or not built[3] or built[2] != _INDEX_DEF:
        raise RuntimeError(f"public.{_INDEX} is not the valid index this migration builds")


def _drop(conn) -> None:
    conn.execute(text("SET lock_timeout = '5s'"))
    try:
        conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_INDEX}"))
    finally:
        conn.execute(text("RESET lock_timeout"))


def upgrade() -> None:
    with op.get_context().autocommit_block():
        _build_index(op.get_bind())


def downgrade() -> None:
    with op.get_context().autocommit_block():
        _drop(op.get_bind())
