"""stripe_webhook_events: the bridgeleads_system policy the FORCE cutover requires.

scripts/apply_rls_force.sql refuses to force any table that has no
bridgeleads_system policy, so a table missing one would be default-denied for that
role the moment FORCE lands. Migration 095 gave this ledger only its two
bridgeleads_app policies (SELECT, INSERT), so the cutover script stopped on it.

Only the policy is added, no grant: the ledger is read and written by the Stripe
webhook handler as bridgeleads_app, and nothing running as bridgeleads_system
touches it. Without a grant the policy admits nothing; it exists so the cutover
can force this table like every other. The app policies and grants are untouched.

Idempotent and skipped where the role does not exist (a fresh local database
before provision_rls_roles.sql), as migration 158 does.

Revision ID: 188
Revises: 187
Create Date: 2026-12-19
"""

from alembic import op

revision = "188"
down_revision = "187"
branch_labels = None
depends_on = None

POLICY = "stripe_webhook_events_system"


def upgrade() -> None:
    op.execute(
        f"""
        DO $swe_system$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_system') THEN
                DROP POLICY IF EXISTS {POLICY} ON public.stripe_webhook_events;
                CREATE POLICY {POLICY} ON public.stripe_webhook_events
                    FOR ALL TO bridgeleads_system USING (true) WITH CHECK (true);
            END IF;
        END
        $swe_system$;
        """
    )


def downgrade() -> None:
    # Re-blocks scripts/apply_rls_force.sql; lift FORCE on this table first if it is on.
    op.execute(f"DROP POLICY IF EXISTS {POLICY} ON public.stripe_webhook_events")
