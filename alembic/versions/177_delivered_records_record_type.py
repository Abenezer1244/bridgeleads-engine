"""delivered_records.record_type: the record type a billing claim was made for (177).

Phase 1 of "dedup scoped by record type" (owner decision 2026-11-30). Today a claim is
UNIQUE(user_id, dedup_hash), so a property delivered as probate makes the same property
in that user's later tax run an "already delivered" copy. dedup_hash itself is FROZEN
(property_identity.legacy_strong_signature), so the claim gets a scope column instead.

This revision only ADDS the column, nullable and empty. Nothing reads it and the unique
key is unchanged, so billing behaves exactly as before. There is deliberately NO backfill
here (Codex, NO-GO on an earlier draft): until every worker writes the scope, an old
worker can still move a claim to another run (dedup claim transfer), so any type written
now could go stale. The cutover revision, run after old workers drain, re-resolves EVERY
claim (typed or not), marks the ones no route can type '*' (legacy: blocks every type),
verifies none is left NULL, then swaps the unique key.

Lock safety: a nullable ADD COLUMN with no default is catalog-only (no rewrite) but takes
a brief ACCESS EXCLUSIVE lock, bounded by lock_timeout so a boot migration fails fast
instead of queueing claim writes. IF NOT EXISTS makes a retry after a partial run safe.

Revision ID: 177
Revises: 176 (re-chain onto the current head at merge time; verify a single head)
Create Date: 2026-11-30
"""
from alembic import op
from sqlalchemy import text

revision = "177"
down_revision = "176"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.execute(text("ALTER TABLE delivered_records ADD COLUMN IF NOT EXISTS record_type varchar(64)"))
    shape = op.get_bind().execute(text(
        "SELECT data_type, character_maximum_length, is_nullable "
        "FROM information_schema.columns "
        "WHERE table_schema = current_schema() AND table_name = 'delivered_records' "
        "  AND column_name = 'record_type'"
    )).one()
    if tuple(shape) != ("character varying", 64, "YES"):
        raise RuntimeError(f"delivered_records.record_type exists with an unexpected shape {tuple(shape)}")


def downgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.execute(text("ALTER TABLE delivered_records DROP COLUMN IF EXISTS record_type"))
