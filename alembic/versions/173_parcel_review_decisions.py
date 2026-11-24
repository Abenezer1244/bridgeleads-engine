"""Operator decisions on a recording's review-candidate parcel. (173)

A recorder scraper that cannot read a recording's parcel but finds exactly one parcel
the index points to keeps it as a REVIEW candidate (Benton EagleWeb, #675): the row
reads `ambiguous` with `apn_candidates`, and is never attached on its own (owner
decision 2026-11-24). An operator compares the candidate with the recorded image and
decides here, once per recording. This revision only RECORDS decisions; the scraper
hook (Phase 2) will apply an approval on the next run, BEFORE the run saves and dedups
the row, so claim, enrichment, billing and delivery all go through the normal pipeline (Codex consult: patching a finished row
could bill a property twice under a second dedup key).

One row per recording (state, county, instrument). A decision is a fact about a public
record, not about an account, so it is shared by every account that scrapes the county.
It names no person: instrument number, parcel, reason code, reviewer account id.
Write-once: the worker role may read and insert, never update or delete.

Shared, system-only table, like nts_recorder_documents (158): RLS enabled, the system
role granted in a role-existence guard (CI has no roles); FORCE is applied on prod by
scripts/apply_rls_force.sql, which lists this table.

Revision ID: 173
Revises: 172
Create Date: 2026-11-24
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "173"
down_revision = "172"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "parcel_review_decisions",
        sa.Column("id", UUID(as_uuid=False), primary_key=True),
        sa.Column("state", sa.String(2), nullable=False),
        sa.Column("county", sa.String(64), nullable=False),
        sa.Column("instrument_number", sa.String(32), nullable=False),
        sa.Column("decision", sa.String(16), nullable=False),
        sa.Column("parcel_id", sa.String(32), nullable=True),
        sa.Column("reason", sa.String(32), nullable=True),
        sa.Column("reviewed_by", UUID(as_uuid=False), nullable=False),
        sa.Column("reviewed_at", sa.DateTime(timezone=True), server_default=sa.func.now(),
                  nullable=False),
        sa.UniqueConstraint("state", "county", "instrument_number",
                            name="uq_parcel_review_decisions_recording"),
        sa.CheckConstraint("decision IN ('approved', 'rejected')",
                           name="ck_parcel_review_decisions_decision"),
        # An approval names its parcel; a rejection names a fixed reason code (never free
        # text that could name someone) and no parcel. Codes: parcel_review.REJECT_REASONS.
        sa.CheckConstraint(
            "(decision = 'approved' AND parcel_id IS NOT NULL AND reason IS NULL) OR "
            "(decision = 'rejected' AND parcel_id IS NULL AND reason IS NOT NULL "
            " AND reason IN ('wrong_parcel', 'not_determinable'))",
            name="ck_parcel_review_decisions_shape",
        ),
    )

    op.execute("ALTER TABLE parcel_review_decisions ENABLE ROW LEVEL SECURITY")
    op.execute(
        """
        DO $prd_rls$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_system') THEN
                -- Write-once: a decision may already have been applied to a run, so the
                -- worker may read and add one, never change or remove it (Codex). No
                -- UPDATE/DELETE policy, so RLS refuses both even under a blanket grant.
                GRANT SELECT, INSERT ON parcel_review_decisions TO bridgeleads_system;
                REVOKE UPDATE, DELETE ON parcel_review_decisions FROM bridgeleads_system;
                DROP POLICY IF EXISTS parcel_review_decisions_system_read ON parcel_review_decisions;
                CREATE POLICY parcel_review_decisions_system_read ON parcel_review_decisions
                    FOR SELECT TO bridgeleads_system USING (true);
                DROP POLICY IF EXISTS parcel_review_decisions_system_add ON parcel_review_decisions;
                CREATE POLICY parcel_review_decisions_system_add ON parcel_review_decisions
                    FOR INSERT TO bridgeleads_system WITH CHECK (true);
            END IF;
        END
        $prd_rls$;
        """
    )


def downgrade() -> None:
    op.execute("DROP POLICY IF EXISTS parcel_review_decisions_system_read ON parcel_review_decisions")
    op.execute("DROP POLICY IF EXISTS parcel_review_decisions_system_add ON parcel_review_decisions")
    op.drop_table("parcel_review_decisions")
