"""king_filing_deliveries: which King filings an account has been charged for (206).

The duplicate check works per property (delivered_records). It cannot tell a new filing on
a delivered property from the old one, nor see that one recorder filing came back under the
other record type. This keeps, per account, the filing numbers each charge covered, written
in the charge's own transaction by src/workers/tasks_helpers/king_filings.py while one of
its two switches is on (both are off by default; until then the table stays empty).

results rows can be purged, and the filing number goes with them: hence a table of its own.
Holds no name and no address. Worker-only, like delivered_records.

Revision ID: 206
Revises: 205
Create Date: 2026-12-26
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import UUID

revision = "206"
down_revision = "205"
branch_labels = None
depends_on = None


def _guarded(role: str, stmt: str) -> str:
    return (f"IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN {stmt} "
            "END IF;")


def upgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.create_table(
        "king_filing_deliveries",
        sa.Column("user_id", UUID(as_uuid=False),
                  sa.ForeignKey("users.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("filing_key", sa.String(160), primary_key=True),
        sa.Column("record_type", sa.String(64), primary_key=True),
        sa.Column("dedup_hash", sa.String(64), primary_key=True),
        sa.Column("event_date", sa.Date(), nullable=True),
        # No foreign keys: the record must outlive the run and the row.
        sa.Column("job_id", UUID(as_uuid=False), nullable=False),
        sa.Column("delivered_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.func.now()),
    )
    op.create_index("ix_king_filing_deliveries_user_hash", "king_filing_deliveries",
                    ["user_id", "dedup_hash"])
    op.execute("ALTER TABLE public.king_filing_deliveries ENABLE ROW LEVEL SECURITY")
    revokes = ["REVOKE ALL ON public.king_filing_deliveries FROM PUBLIC;"]
    revokes += [_guarded(r, f"REVOKE ALL ON public.king_filing_deliveries FROM {r};")
                for r in ("anon", "authenticated", "service_role",
                          "bridgeleads_app", "bridgeleads_system")]
    nl = "\n"
    op.execute(
        f"""
        DO $king_filing_grants$
        BEGIN
            {nl.join(revokes)}
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_system') THEN
                GRANT SELECT, INSERT ON public.king_filing_deliveries TO bridgeleads_system;
                DROP POLICY IF EXISTS king_filing_deliveries_system ON public.king_filing_deliveries;
                CREATE POLICY king_filing_deliveries_system ON public.king_filing_deliveries
                    FOR ALL TO bridgeleads_system USING (true) WITH CHECK (true);
            END IF;
        END
        $king_filing_grants$;
        """
    )


def downgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.drop_table("king_filing_deliveries")
