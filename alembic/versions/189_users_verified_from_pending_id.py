"""Signup reconciliation: users.verified_from_pending_id + a unique index.

Verifying an email link creates the account and deletes the link's pending row in one
commit. A client that never saw that answer (its own or a proxy's timeout, a 503 after
a lost commit acknowledgement) retries the same link, finds no pending row, and was
told the link is invalid although its account exists. The account now records the
pending row (the link) it was created from, so that retry is told the email is already
verified and to sign in. NULL for every account created before this, and for legacy
(no-verification) signups.

Two steps, each restartable (an interrupted run is simply run again):
  1. ADD COLUMN IF NOT EXISTS (nullable, no default: a catalog-only change) under a
     short lock_timeout, as its own autocommitted statement, so the table lock is
     released before
  2. CREATE UNIQUE INDEX CONCURRENTLY (partial: NOT NULL rows only). An index of this
     name that is INVALID (an interrupted build) or of another shape is rebuilt.
Listed in alembic/env.py CONCURRENT_INDEXES so autogenerate never proposes a blocking
create.

Downgrade: roll back the code that writes/reads the column FIRST. It drops the index
concurrently and then the column, under a short lock_timeout; replayed links then get
the generic answer again.

Revision ID: 189
Revises: 188
Create Date: 2026-12-19
"""

from alembic import op
from sqlalchemy import text

revision = "189"
down_revision = "188"
branch_labels = None
depends_on = None

_INDEX = "uq_users_verified_from_pending_id"
# The server's own rendering of the index this migration builds: anything else of
# this name on public.users is rebuilt.
_INDEX_DEF = (
    f"CREATE UNIQUE INDEX {_INDEX} ON public.users USING btree "
    "(verified_from_pending_id) WHERE (verified_from_pending_id IS NOT NULL)"
)
_CREATE = (
    f"CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS {_INDEX} "
    "ON public.users (verified_from_pending_id) WHERE verified_from_pending_id IS NOT NULL"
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
            "ALTER TABLE public.users ADD COLUMN IF NOT EXISTS verified_from_pending_id UUID"
        ))
    finally:
        conn.execute(text("RESET lock_timeout"))


def _owner(conn):
    return conn.execute(_OWNER, {"name": _INDEX}).first()


def _build_index(conn) -> None:
    owner = _owner(conn)
    if owner is not None and (owner[0] != "i" or owner[1] != "users"):
        raise RuntimeError(
            f"public.{_INDEX} exists and is not an index on public.users; refusing to touch it"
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
        conn.execute(text("ALTER TABLE public.users DROP COLUMN IF EXISTS verified_from_pending_id"))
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
