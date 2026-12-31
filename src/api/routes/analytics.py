"""Dashboard analytics (Phase 3): one user-scoped summary endpoint.

Aggregates the leads (`results`) table over a calendar-day window in
ANALYTICS_TIMEZONE. Every query filters by current_user.id (RLS belt + filter
suspenders) and excludes duplicates. record_type/county come from a LEFT JOIN
through jobs -> scraper_configs (tenant-scoped on every hop); missing metadata
buckets as 'unknown'. No PII is read: phone/email presence is a NULL check on
the encrypted scalar columns. Queries run sequentially on the one async session
(the session is not concurrency-safe).

The trend, the record-type mix, the county ranking and the first-run figures all
come from ONE grouped statement, so they always describe the same set of leads: a
job finishing between two separate statements used to make their totals disagree.
"""
from collections import defaultdict
from datetime import date, datetime, time, timedelta
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BeforeValidator
from sqlalchemy import and_, false, func, literal, literal_column, select, true
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from src.api.auth import CurrentUser
from src.api.deps import get_rls_db
from src.api.lead_actionability import actionable_condition
from src.api.middleware import rate_limit
from src.api.schemas import (
    AnalyticsSummary,
    CountyCount,
    FirstRun,
    FirstRunDay,
    OngoingComparison,
    PeriodTotals,
    RecordTypeCount,
    SkipTraceStats,
    TrendPoint,
)
from src.config.settings import settings
from src.db.models import Job, Result, ScraperConfig

router = APIRouter(prefix="/analytics", tags=["analytics"])

_TOP_COUNTIES = 8


def _coerce_window(value: object) -> object:
    """Coerce the ?window= query string so the Literal[30, 90] validates.

    Query values always arrive as strings, and pydantic v2 does NOT str->int
    coerce Literal members — so '?window=30' would 422 ("Input should be 30 or
    90") even though 30 is valid. Coerce digit strings to int here; leave any
    other input untouched so genuinely invalid values (e.g. '45', 'foo') still
    422 against the Literal.
    """
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return value


# 30/90-day window. BeforeValidator runs pre-Literal, preserving the 30|90
# enum in the OpenAPI schema (so the generated frontend types are unchanged).
WindowDays = Annotated[Literal[30, 90], BeforeValidator(_coerce_window), Query()]


# One grouped row of the summary statement: local day, county (lower, or None),
# state (upper, or None), record type ('unknown' when missing), whether the lead
# came from its scraper's first productive run, the lead count, and the local day
# the earliest first productive run among the row's scrapers was queued.
SummaryRow = tuple[date, str | None, str | None, str, bool, int, date | None]


def _rollup(
    rows: list[SummaryRow], start: date, window: int
) -> tuple[list[TrendPoint], list[RecordTypeCount], list[CountyCount], list[FirstRun], OngoingComparison]:
    """Every figure from the same grouped rows. Several rows share a day (they
    differ by county, type or first-run), so every count is ADDED, never assigned.

    The rows reach back two windows before today. Days from `start` feed the
    window's figures; the comparison reads its own complete-day periods from the
    same rows (yesterday feeds both, today only the window).

    by_county: known counties ranked once by window total, then county, then state
    (missing state last); the top 8 kept, the rest summed into ONE 'other' row, and
    every row with a missing county summed into ONE 'unknown' row (it used to be one
    'unknown' per state). Order: named, then 'other', then 'unknown'.
    first_runs: grouped by county + state + type BEFORE the fold, so a first run in
    a county folded into 'other' is still listed. Each keeps its leads per day, so a
    day's first-run leads can be named even when the merged scrapers' first runs
    fall on different days."""
    day_total: dict[date, int] = defaultdict(int)
    day_first: dict[date, int] = defaultdict(int)
    by_type: dict[str, int] = defaultdict(int)
    by_place: dict[tuple[str, str | None], int] = defaultdict(int)
    unknown = 0
    runs: dict[tuple[str | None, str | None, str], dict[date, int]] = defaultdict(lambda: defaultdict(int))
    today = start + timedelta(days=window - 1)
    cur = (today - timedelta(days=window), today - timedelta(days=1))
    prev = (today - timedelta(days=2 * window), today - timedelta(days=window + 1))
    totals = {cur: [0, 0], prev: [0, 0]}
    first_ever: date | None = None
    for day, county, state, rt, first, n, first_at in rows:
        for (lo, hi), t in totals.items():
            if lo <= day <= hi:
                t[0] += n
                t[1] += n if first else 0
                # Only scrapers with leads in a period speak for its history: a
                # lead today must not change a comparison of two closed periods.
                if first_at is not None and (first_ever is None or first_at < first_ever):
                    first_ever = first_at
        if day < start:
            continue
        day_total[day] += n
        by_type[rt] += n
        if county is None:
            unknown += n
        else:
            by_place[(county, state)] += n
        if first:
            day_first[day] += n
            runs[(county, state, rt)][day] += n

    trend = []
    for i in range(window):
        d = start + timedelta(days=i)
        trend.append(TrendPoint(date=d.isoformat(), leads=day_total[d], first_run_leads=day_first[d]))

    by_record_type = [
        RecordTypeCount(record_type=rt, leads=n)
        for rt, n in sorted(by_type.items(), key=lambda kv: (-kv[1], kv[0]))
    ]

    ranked = sorted(by_place.items(), key=lambda kv: (-kv[1], kv[0][0], kv[0][1] is None, kv[0][1] or ""))
    by_county = [CountyCount(county=c, state=st, leads=n) for (c, st), n in ranked[:_TOP_COUNTIES]]
    other = sum(n for _, n in ranked[_TOP_COUNTIES:])
    if other:
        by_county.append(CountyCount(county="other", state=None, leads=other))
    if unknown:
        by_county.append(CountyCount(county="unknown", state=None, leads=unknown))

    first_runs = sorted(
        (
            FirstRun(
                county=c, state=st, record_type=rt,
                first_day=min(per_day).isoformat(), leads=sum(per_day.values()),
                days=[FirstRunDay(date=d.isoformat(), leads=n) for d, n in sorted(per_day.items())],
            )
            for (c, st, rt), per_day in runs.items()
        ),
        key=lambda r: (r.first_day, -r.leads, r.county is None, r.county or "",
                       r.state is None, r.state or "", r.record_type),
    )
    comparison = OngoingComparison(
        current=PeriodTotals(start=cur[0].isoformat(), end=cur[1].isoformat(),
                             leads=totals[cur][0], first_run_leads=totals[cur][1]),
        previous=PeriodTotals(start=prev[0].isoformat(), end=prev[1].isoformat(),
                              leads=totals[prev][0], first_run_leads=totals[prev][1]),
        history_complete=first_ever is not None and first_ever <= prev[0],
    )
    return trend, by_record_type, by_county, first_runs, comparison


@router.get("/summary", response_model=AnalyticsSummary)
async def analytics_summary(
    request: Request,
    current_user: CurrentUser,
    window: WindowDays = 30,
    db: AsyncSession = Depends(get_rls_db),
) -> AnalyticsSummary:
    uid = current_user.id
    # Auth and the RLS bind ran SQL, so a transaction is open. End it before waiting
    # on Redis: a stalled limiter must not hold a database connection per dashboard
    # load. The after_begin listener re-binds RLS when the first query opens the next.
    await db.commit()
    # Per-route throttle (2 aggregate queries per call). Matches the read-endpoint
    # pattern in jobs.py; the app rate-limits per-route, not via global middleware.
    await rate_limit(request, zone="general", identifier=uid)
    tz_name = settings.ANALYTICS_TIMEZONE
    tz = ZoneInfo(tz_name)

    now_tz = datetime.now(tz)
    today = now_tz.date()
    start = today - timedelta(days=window - 1)
    local_day = func.date(func.timezone(tz_name, Result.created_at))

    def leads_since(first_day: date) -> tuple:
        # Redundant bare-column lower bound (1-day TZ slack) so the partial
        # (user_id, created_at) index range is usable; local_day does the exact filter.
        since_dt = datetime.combine(first_day, time.min, tzinfo=tz) - timedelta(days=1)
        return (
            Result.user_id == uid,
            Result.is_duplicate.is_(False),
            # Standing product rule: a row with no property AND no mailing address is
            # not a lead anywhere the customer looks (see lead_actionability).
            actionable_condition(),
            # A run that never finished delivered nothing, so its rows are not leads
            # the customer has. Without this, a job that scraped 17k records and then
            # failed on the plan cap still counted every one of them on the dashboard
            # -- rows the customer was never charged for, never emailed, and cannot
            # download, because /download requires an export_key the failed run never
            # wrote. Found 2026-09-08 when repairing that exact incident made the
            # same leads count twice: once on the failed run and once on the
            # completed run that now owns them (Codex).
            Result.job_id.in_(
                select(Job.id).where(Job.user_id == uid, Job.status == "done")
            ),
            Result.created_at >= since_dt,
            local_day >= first_day,
            # Upper bound at today's local day so a future-dated created_at (clock
            # skew) can't inflate by_record_type/county/skip_trace beyond the trend
            # (which only spans start..today) — keeps every aggregate's total consistent.
            local_day <= today,
        )

    base = leads_since(start)

    # 1. The window's leads, then each of their scrapers' FIRST PRODUCTIVE RUN: the
    # earliest-created DONE job (created_at, then id) with at least one qualifying
    # lead, all time. A DONE job whose rows are all duplicates or not actionable is
    # skipped. created_at is queue order: a later-queued job that finishes first
    # owns the first-run leads until the earlier one completes with a qualifying
    # lead. One ordered probe per scraper (LATERAL ... LIMIT 1), so a scraper with
    # hundreds of runs stops at its first productive one.
    # The statement reaches back two windows before today: the window's figures
    # read days from `start`, and the ongoing comparison reads complete-day periods
    # from the same rows (_rollup).
    win = (
        select(Result.job_id.label("job_id"), local_day.label("day"))
        .where(*leads_since(today - timedelta(days=2 * window)))
        .cte("win")
    )
    cfg = (
        select(Job.scraper_config_id.label("config_id"))
        .select_from(win.join(Job, and_(Job.id == win.c.job_id, Job.user_id == uid)))
        .distinct()
        .cte("cfg")
    )
    run = aliased(Job, name="run")
    # The plain `results` table, not an alias: actionable_condition() is written
    # against it (qualified_condition() names it literally). Correlated only to the
    # candidate run, so the predicate is tested on that run's own rows.
    qualifying = (
        select(literal(1))
        .select_from(Result)
        .where(
            Result.job_id == run.id,
            Result.user_id == uid,
            Result.is_duplicate.is_(False),
            actionable_condition(),
        )
        .correlate(run)
    )
    first_run = (
        select(run.id.label("job_id"), run.created_at.label("created_at"))
        .where(
            run.user_id == uid,
            run.scraper_config_id == cfg.c.config_id,
            # A SQL literal, not a bound parameter: a generic prepared plan can only
            # use the partial index (migration 182, WHERE status = 'done') when the
            # predicate is visible in the statement itself.
            run.status == literal_column("'done'"),
            qualifying.exists(),
        )
        .order_by(run.created_at, run.id)
        .limit(1)
        .lateral("first_run")
    )
    # MATERIALIZED: the planner estimates `win` at about one row (the actionable
    # predicate defeats its estimate), and an inlined lookup was re-run for every
    # lead in a nested loop: 36k probes instead of 40 on a synthetic account
    # (EXPLAIN, 2026-12-04). Computed once, it is one probe per scraper.
    first_jobs = (
        select(cfg.c.config_id, first_run.c.job_id, first_run.c.created_at)
        .select_from(cfg.join(first_run, true()))
        .cte("first_jobs")
        .prefix_with("MATERIALIZED")
    )

    # Grouped by (day, scraper, first run) BEFORE the scraper metadata is joined:
    # the planner under-estimates `win` and joined scraper_configs once per lead
    # through the user_id index (about 400 ms for 12k leads on a 200-scraper
    # synthetic account, EXPLAIN 2026-12-04); grouped first, that join sees a
    # few rows per day.
    # Joined once, by scraper: whether the lead's job IS its first productive run,
    # and when that run was queued (for the comparison's history gate).
    is_first = func.coalesce(first_jobs.c.job_id == win.c.job_id, false())
    grouped = (
        select(
            win.c.day.label("day"),
            Job.scraper_config_id.label("config_id"),
            is_first.label("first_run"),
            func.count().label("n"),
            func.min(first_jobs.c.created_at).label("first_at"),
        )
        .select_from(
            win.outerjoin(Job, and_(Job.id == win.c.job_id, Job.user_id == uid))
            .outerjoin(first_jobs, first_jobs.c.config_id == Job.scraper_config_id)
        )
        .group_by(win.c.day, Job.scraper_config_id, is_first)
        .subquery("grouped")
    )
    county_col = func.lower(ScraperConfig.county)
    state_col = func.upper(ScraperConfig.state)
    rt_col = func.coalesce(ScraperConfig.record_type, "unknown")
    rows = (
        await db.execute(
            select(
                grouped.c.day, county_col, state_col, rt_col, grouped.c.first_run,
                func.sum(grouped.c.n), func.date(func.timezone(tz_name, func.min(grouped.c.first_at))),
            )
            .select_from(
                grouped.outerjoin(
                    ScraperConfig,
                    and_(ScraperConfig.id == grouped.c.config_id, ScraperConfig.user_id == uid),
                )
            )
            .group_by(grouped.c.day, county_col, state_col, rt_col, grouped.c.first_run)
        )
    ).all()
    trend, by_record_type, by_county, first_runs, comparison = _rollup(
        [(r[0], r[1], r[2], r[3], bool(r[4]), int(r[5]), r[6]) for r in rows], start, window
    )

    # 4. skip_trace — results only; presence = scalar primary IS NOT NULL.
    # Verified: phone/email absent == SQL NULL in the skip-trace writer.
    # tracerfy_ingest sets phone=None when no phones found (not an encrypted
    # empty string), so IS NOT NULL is a true presence test.
    # enriched = skip_trace_status='hit' (the real terminal status for a found
    # contact); 'done' is never written by the pipeline.
    # A row purged by the §7 retention sweep moves to 'purged' and so drops out of
    # `enriched` — deliberately. `enriched` here means "has contact data now",
    # which is what the phone/email percentages below already measure. Counting a
    # row whose phone we deleted would make this the one number on the dashboard
    # that disagrees with the other three.
    st = (
        await db.execute(
            select(
                func.count().label("total"),
                func.count().filter(Result.skip_trace_status == "hit").label("enriched"),
                func.count().filter(Result.phone.isnot(None)).label("phone"),
                func.count().filter(Result.email.isnot(None)).label("email"),
            ).where(*base)
        )
    ).one()
    total = st.total or 0
    skip_trace = SkipTraceStats(
        total=total,
        enriched=st.enriched or 0,
        phone_pct=round(100 * (st.phone or 0) / total) if total else 0,
        email_pct=round(100 * (st.email or 0) / total) if total else 0,
    )

    return AnalyticsSummary(
        window_days=window,
        timezone=tz_name,
        trend=trend,
        by_record_type=by_record_type,
        by_county=by_county,
        skip_trace=skip_trace,
        first_runs=first_runs,
        ongoing_comparison=comparison,
    )
