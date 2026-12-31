"""dialer_deliveries.touched_at: when a row was last queued or claimed.

The drain claims each row ('pending' -> 'sending') before its POST, so two drains of one
job cannot send a contact twice. The sweep needs to know how long a row has been pending
or sending to recover one whose task was lost. Nullable, no backfill: a NULL row was
queued before this shipped and is left alone (it may be months old).

Revision ID: 185
Revises: 184
Create Date: 2026-12-10
"""
import sqlalchemy as sa
from alembic import op

revision = "185"
down_revision = "184"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column("dialer_deliveries",
                  sa.Column("touched_at", sa.DateTime(timezone=True), nullable=True))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("dialer_deliveries", "touched_at")
