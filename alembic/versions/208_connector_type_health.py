"""county_connectors.type_health: what the canary last saw for each record type.

health_status is one word for a connector's every record type, so it could not say which
type was broken or how: a refused portal, a changed page and a proven-empty week all read
the same. One entry per type:
{state, detail, records, checked_at, last_success_at, failing_since}.
The column is written by the canary only and never shown to customers.

Revision ID: 208
Revises: 207
Create Date: 2026-12-26
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "208"
down_revision = "207"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")  # fail fast, never queue readers behind it
    op.add_column("county_connectors",
                  sa.Column("type_health", JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("county_connectors", "type_health")
