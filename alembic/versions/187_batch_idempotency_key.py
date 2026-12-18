"""Idempotent batch create: scraper_batches.idempotency_key + request_fingerprint
and a per-user unique index.

POST /batches had no repeat protection: a client whose create response was lost
(a timeout, a double click, a proxy retry) and that sent the request again created
a second batch, fanning out into a second set of paid scrapes. The client now sends
an idempotency key with the create; a replay with the same key and the same request
returns the original batch instead of creating another. The fingerprint (sha256 of
the request without the key) tells a replay from a different request reusing a key,
which is refused. Keys are unique per user, for as long as the batch row lives.

Same shape as migration 181 (jobs), each step restartable (an interrupted run is
simply run again):
  1. ADD COLUMN IF NOT EXISTS x2 (nullable, no default: catalog-only changes) under
     a short lock_timeout, autocommitted, so the table lock is released before
  2. CREATE UNIQUE INDEX CONCURRENTLY. An index of this name that is INVALID (an
     interrupted earlier build) or of another shape is dropped and rebuilt first.
The index is partial (idempotency_key IS NOT NULL): existing rows and scheduled or
keyless creates are not indexed. Listed in alembic/env.py CONCURRENT_INDEXES.

Downgrade: roll back the code that sends/reads the key FIRST. It drops the index
concurrently and then both columns, under a short lock_timeout. Dropping them erases
replay history (a later retry could create a second batch).

Revision ID: 187
Revises: 186
Create Date: 2026-12-13
"""

from alembic import op
from sqlalchemy import text

revision = "187"
down_revision = "186"
branch_labels = None
depends_on = None

_INDEX = "uq_scraper_batches_user_idempotency_key"
# The server's own rendering of the index this migration builds: anything else of
# this name on public.scraper_batches is rebuilt.
_INDEX_DEF = (
    f"CREATE UNIQUE INDEX {_INDEX} ON public.scraper_batches USING btree "
    "(user_id, idempotency_key) WHERE (idempotency_key IS NOT NULL)"
)
_CREATE = (
    f"CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS {_INDEX} "
    "ON public.scraper_batches (user_id, idempotency_key) WHERE idempotency_key IS NOT NULL"
)
# Whatever owns this name in the public schema: (kind, table it indexes or NULL,
# indexdef or NULL, valid or NULL). An unrelated object of this name would silently
# satisfy CREATE INDEX IF NOT EXISTS; it is refused instead.
_OWNER = text(
    "SELECT c.relkind, t.relname, pg_get_indexdef(i.indexrelid), i.indisvalid "
    "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
    "LEFT JOIN pg_index i ON i.indexrelid = c.oid "
    "LEFT JOIN pg_class t ON t.oid = i.indrelid "
    "WHERE n.nspname = 'public' AND c.relname = :name"
)


def _add_columns(conn) -> None:
    conn.execute(text("SET lock_timeout = '5s'"))
    try:
        conn.execute(text(
            "ALTER TABLE public.scraper_batches "
            "ADD COLUMN IF NOT EXISTS idempotency_key VARCHAR(64), "
            "ADD COLUMN IF NOT EXISTS request_fingerprint VARCHAR(64)"
        ))
    finally:
        conn.execute(text("RESET lock_timeout"))


def _owner(conn):
    return conn.execute(_OWNER, {"name": _INDEX}).first()


def _build_index(conn) -> None:
    owner = _owner(conn)
    if owner is not None and (owner[0] != "i" or owner[1] != "scraper_batches"):
        raise RuntimeError(
            f"public.{_INDEX} exists and is not an index on public.scraper_batches; "
            "refusing to touch it"
        )
    conn.execute(text("SET lock_timeout = '5s'"))
    try:
        if owner is not None and (not owner[3] or owner[2] != _INDEX_DEF):
            # INVALID (an interrupted build) or another shape: rebuild it.
            conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_INDEX}"))
        conn.execute(text(_CREATE))
    finally:
        conn.execute(text("RESET lock_timeout"))
    built = _owner(conn)
    if built is None or not built[3] or built[2] != _INDEX_DEF:
        raise RuntimeError(f"public.{_INDEX} is not the valid unique index this migration builds")


def _drop(conn) -> None:
    conn.execute(text("SET lock_timeout = '5s'"))
    try:
        conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_INDEX}"))
        conn.execute(text(
            "ALTER TABLE public.scraper_batches "
            "DROP COLUMN IF EXISTS request_fingerprint, DROP COLUMN IF EXISTS idempotency_key"
        ))
    finally:
        conn.execute(text("RESET lock_timeout"))


def upgrade() -> None:
    with op.get_context().autocommit_block():
        conn = op.get_bind()
        _add_columns(conn)
        _build_index(conn)


def downgrade() -> None:
    with op.get_context().autocommit_block():
        _drop(op.get_bind())
