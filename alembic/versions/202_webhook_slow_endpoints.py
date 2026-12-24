"""Customers whose servers are slow no longer hold up everyone's webhooks (Public API P9).

webhook_endpoints.slow_until: set for an hour by a slow answer or a timeout, cleared by a
quick one. The dispatcher has at most one delivery to such endpoints out at a time. Only the
worker writes it.

The dispatcher now takes the oldest due deliveries of each endpoint, not of each account, so
198's account index is replaced by one per endpoint.

No CONCURRENTLY, and the old index goes at once: the webhook tables are empty in production and
stay so until PUBLIC_API_ENABLED is on (counted 2026-12-24). This must deploy before that.

Mirrored in scripts/provision_rls_roles.sql and scripts/_cutover_step2_grants_policies.py.

Revision ID: 202
Revises: 201
Create Date: 2026-12-24
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy import text

revision = "202"
down_revision = "201"
branch_labels = None
depends_on = None

_OLD = "ix_webhook_deliveries_owner_due"
_NEW = "ix_webhook_deliveries_endpoint_due"
_PENDING = text("status = 'pending'")


def _system(statement: str) -> None:
    op.execute(f"""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_system') THEN {statement} END IF;
        END $$;
    """)


def upgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.add_column("webhook_endpoints", sa.Column("slow_until", sa.DateTime(timezone=True)))
    _system("GRANT UPDATE (slow_until) ON public.webhook_endpoints TO bridgeleads_system;")
    op.create_index(_NEW, "webhook_deliveries", ["endpoint_id", "next_attempt_at", "id"], postgresql_where=_PENDING)
    op.drop_index(_OLD, table_name="webhook_deliveries")


def downgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.create_index(_OLD, "webhook_deliveries", ["user_id", "next_attempt_at", "id"], postgresql_where=_PENDING)
    op.drop_index(_NEW, table_name="webhook_deliveries")
    op.drop_column("webhook_endpoints", "slow_until")
