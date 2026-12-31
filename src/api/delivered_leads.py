"""The leads an account has been delivered: exactly the rows the dashboard lists as a
finished run's new leads (GET /jobs/{id}/results, default view, no filters).

One helper, read by the public API's list and detail routes. Every rule comes from the
dashboard's own predicates: a finished (``done``, so billed) run, the ``new`` list
(not a duplicate, not privacy-suppressed), the shown rule (an address, not held, qualified)
and the tax recency cap. Nothing here bills, reserves quota or queues a lookup.

Delivery time: a held row a later sweep released (src/workers/cv_late_delivery.py)
counts from its release stamp, every other row from its run's finish. The stamp is cast
only when it is a well-formed ISO time Postgres accepts (one bad stamp must never abort
an account's whole list); a stamp without an offset is UTC, as the dashboard reads it.
A finished run with no finish time (legacy data; the done transition writes both
together) falls back to the run's start, so the order and cursors stay total.
"""

from __future__ import annotations

from datetime import date

from sqlalchemy import and_, case, func, literal, select

from src.api.lead_actionability import shown_condition
from src.api.results_category import list_condition
from src.api.tax_filters import tax_cap_condition
from src.db.models import Job, Result, ScraperConfig

LATE_DELIVERY_KEY = "late_delivery"  # src/workers/cv_late_delivery.py LATE_KEY

# Years 1900-2099 only: any wider and a valid Postgres time can fall outside what Python
# (asyncpg) can decode, which would fail the whole page.
_ISO = r"^(19|20)\d{2}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})?$"
_HAS_OFFSET = r"(Z|[+-]\d{2}:\d{2})$"


def delivered_at_expr():
    stamp = Result.enrichment_data.op("->")(LATE_DELIVERY_KEY).op("->>")("delivered_at")
    with_offset = case((stamp.op("~")(_HAS_OFFSET), stamp), else_=stamp + literal("+00:00"))
    late = case(
        (and_(stamp.op("~")(_ISO),
              func.pg_input_is_valid(with_offset, literal("timestamptz"))),
         func.cast(with_offset, Job.finished_at.type)),
        else_=None,
    )
    return func.coalesce(late, Job.finished_at, Job.started_at, Job.created_at)


def delivered_leads(user_id: str, today: date, *columns):
    """SELECT ``columns`` (plus delivered_at, labelled) over the account's delivered leads."""
    return (
        select(*columns, delivered_at_expr().label("delivered_at"))
        .select_from(Result)
        .join(Job, and_(Job.id == Result.job_id, Job.user_id == user_id))
        .join(ScraperConfig, and_(ScraperConfig.id == Job.scraper_config_id,
                                  ScraperConfig.user_id == user_id))
        .where(
            Result.user_id == user_id,
            Job.status == "done",
            list_condition("new"),
            shown_condition(),
            tax_cap_condition(today),
        )
    )
