"""Index each account's due deliveries and waiting events (Public API P4b).

The dispatcher takes each account's oldest rows, so a long backlog on one account never
has to be read to find another's. Both tables are empty when this runs (196 is new
and nothing can create an endpoint yet), so no CONCURRENTLY.

Revision ID: 198
Revises: 197
Create Date: 2026-12-22
"""
import sqlalchemy as sa
from alembic import op

revision = "198"
down_revision = "197"
branch_labels = None
depends_on = None

_NAME = "ix_webhook_deliveries_owner_due"
_EVENTS = "ix_webhook_events_owner_unfanned"


def upgrade() -> None:
    op.create_index(_NAME, "webhook_deliveries", ["user_id", "next_attempt_at", "id"],
                    postgresql_where=sa.text("status = 'pending'"))
    op.create_index(_EVENTS, "webhook_events", ["user_id", "created_at"],
                    postgresql_where=sa.text("fanned_out_at IS NULL"))


def downgrade() -> None:
    op.drop_index(_EVENTS, table_name="webhook_events")
    op.drop_index(_NAME, table_name="webhook_deliveries")
