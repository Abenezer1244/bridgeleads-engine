"""shared_scrapes: one day's county scrape, reused by runs asking the same question.

System-only, like nts_notices (058) and probate_notices (160): the copy names people, so
the API roles get nothing. Short-lived (src/workers/shared_scrape.py): deleted within
minutes of expiring. A privacy rule that activates deletes every copy in its own
transaction, under the lock a save holds (SECURITY DEFINER: whoever activates a rule has no
access to the table). Empty while SHARED_SCRAPE_TYPES is.

Revision ID: 186
Revises: 185
Create Date: 2026-12-11
"""
import sqlalchemy as sa
from alembic import op

revision = "186"
down_revision = "185"
branch_labels = None
depends_on = None

_LOCK_KEY = 7_135_000_002  # src/workers/shared_scrape.py
_API_ROLES = ("anon", "authenticated", "service_role", "bridgeleads_app")


def upgrade() -> None:
    op.create_table(
        "shared_scrapes",
        sa.Column("key", sa.String(64), primary_key=True),
        sa.Column("payload", sa.Text, nullable=False),
        sa.Column("generation", sa.Integer, nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(),
                  nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.execute("ALTER TABLE shared_scrapes ENABLE ROW LEVEL SECURITY")
    revokes = "\n".join(
        f"IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{r}') THEN "
        f"REVOKE ALL ON shared_scrapes FROM {r}; END IF;" for r in _API_ROLES)
    op.execute(f"""
        DO $ss$
        BEGIN
            REVOKE ALL ON shared_scrapes FROM PUBLIC;
            {revokes}
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_system') THEN
                GRANT SELECT, INSERT, UPDATE, DELETE ON shared_scrapes TO bridgeleads_system;
                CREATE POLICY shared_scrapes_system ON shared_scrapes
                    FOR ALL TO bridgeleads_system USING (true) WITH CHECK (true);
            END IF;
        END
        $ss$;
    """)
    op.execute(f"""
        CREATE FUNCTION public.shared_scrapes_forget() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
        BEGIN
            PERFORM pg_advisory_xact_lock({_LOCK_KEY});
            DELETE FROM public.shared_scrapes;
            RETURN NULL;
        END
        $fn$
    """)
    op.execute("REVOKE ALL ON FUNCTION public.shared_scrapes_forget() FROM PUBLIC")
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("CREATE TRIGGER shared_scrapes_forget AFTER INSERT ON public.privacy_suppressions "
               "FOR EACH ROW WHEN (NEW.state = 'active') "
               "EXECUTE FUNCTION public.shared_scrapes_forget()")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP TRIGGER shared_scrapes_forget ON public.privacy_suppressions")
    op.execute("DROP FUNCTION public.shared_scrapes_forget()")
    op.drop_table("shared_scrapes")
