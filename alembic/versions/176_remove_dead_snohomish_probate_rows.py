"""Remove the two dead, inactive Snohomish probate connector rows.

Both point at the Snohomish recorder (snoco.org/RecordedDocuments), which has required
a login since 2026-03-02 and whose terms ban automated access; neither has ever run a
job. One names src.scrapers.king_wa_probate.SnohomishWaProbateScraper (inserted by 006),
a class this change deletes; the other is a pre-registry 'template' row with an empty
scraper_class that exists only in production. Registry and canary read active rows only.

Matched exactly, never by pattern (Codex): Snohomish/WA, INACTIVE, the exact recorder
URL and record-type set, plus the exact dead class for 006's row, or the empty class
AND the production id (verified read-only 2026-11-27) for the template row. Any other
row, including a lookalike, is untouched. Data DELETE only, idempotent.

Downgrade is a no-op: the rows carried no state worth restoring, and restoring 006's
row would name a class that no longer exists.

Revision ID: 176
Revises: 172 (re-chain onto the current head at merge time; 173-175 are taken on
other in-flight branches; verify a single head before deploy)
Create Date: 2026-11-28
"""

from alembic import op

revision = "176"
down_revision = "172"
branch_labels = None
depends_on = None

_DEAD_CLASS = "src.scrapers.king_wa_probate.SnohomishWaProbateScraper"
_RECORDER_URL = "https://www.snoco.org/RecordedDocuments/"
_TEMPLATE_ROW_ID = "7561bdc9-d600-4c58-ba22-5f446d3db936"

_COMMON = (
    "lower(county) = 'snohomish' AND lower(state) = 'wa' AND active = false "
    f"AND base_url = '{_RECORDER_URL}'"
)


def upgrade() -> None:
    op.execute(f"""
        DELETE FROM county_connectors
        WHERE {_COMMON}
          AND (
            (scraper_class = '{_DEAD_CLASS}'
             AND record_types::jsonb = '["probate"]'::jsonb)
            OR
            (id::text = '{_TEMPLATE_ROW_ID}' AND coalesce(scraper_class, '') = ''
             AND record_types::jsonb = '["probate", "pre_foreclosure"]'::jsonb)
          )
    """)


def downgrade() -> None:
    pass
