"""job_degradations: name the sources a run could not collect (207).

A King code-violation run merges several cities and ships the ones that answered. Which
city failed was only a line in the job log, so a batch holding such a run read "done".
``detail`` keeps the names for the batch summary, under a new reason 'sources_missing'.
County and city names only, never exception text.

Revision ID: 207
Revises: 206
Create Date: 2026-12-26
"""
from alembic import op
from sqlalchemy import text

revision = "207"
down_revision = "206"
branch_labels = None
depends_on = None

_BEFORE = (
    "enrichment", "nts_match", "survivor_reelection",
    "claim_transfer", "skip_trace_enqueue", "property_key", "property_membership",
    "owner_flags", "claim_release",
)
_NEW = "sources_missing"


def _set_reasons(reasons: tuple[str, ...]) -> None:
    op.drop_constraint("ck_job_degradations_reason", "job_degradations", type_="check")
    op.create_check_constraint(
        "ck_job_degradations_reason", "job_degradations",
        f"reason IN ({', '.join(repr(r) for r in reasons)})")


def _grant(verb: str, preposition: str) -> None:
    op.execute(f"""
        DO $degradation_detail$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bridgeleads_system') THEN
                {verb} UPDATE (detail) ON public.job_degradations {preposition} bridgeleads_system;
            END IF;
        END $degradation_detail$;
    """)


def upgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.execute("ALTER TABLE public.job_degradations ADD COLUMN detail varchar(300)")
    _set_reasons((*_BEFORE, _NEW))
    _grant("GRANT", "TO")


def downgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.execute(f"DELETE FROM public.job_degradations WHERE reason = '{_NEW}'")  # noqa: S608 -- module constant
    _set_reasons(_BEFORE)
    op.execute("ALTER TABLE public.job_degradations DROP COLUMN detail")
