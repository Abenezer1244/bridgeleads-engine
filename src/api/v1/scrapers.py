"""GET /api/v1/scrapers[/{id}] (scrapers:read) and /api/v1/runs[/{id}] (runs:read). P3c-1.

Read-only. A scraper is one of the account's active scraper configs; its settings
(delivery targets and secrets, enrichment, schedule) are never returned. A run is one of
its jobs, kept listable after its scraper is deleted: ``scraper_id`` is a historical
reference that may no longer resolve.

``run_eligibility`` answers "could this scraper start a run through the API now": the
dashboard's own evaluator (slot, plan, account) plus the public API's rule that a run it
starts has no side effect beyond the scrape itself (``api_runnable``). It describes the
scraper and the account, whatever scopes the calling key holds. Messages are fixed text:
the evaluator's own can carry the account's usage numbers, which need usage:read.
"""

from __future__ import annotations

import uuid
from datetime import date, datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field
from sqlalchemy import and_, func, literal, select, tuple_

from src.api import public_keys as pk
from src.api.config_eligibility import config_run_eligibility
from src.api.cursors import InvalidCursorError, decode_cursor, encode_cursor
from src.api.delivered_leads import delivered_leads
from src.api.v1.auth import Db, require_api_key, still_allowed
from src.api.v1.errors import V1Error, statement_deadline
from src.config.constants import ALL_RECORD_TYPES, API_TRIGGER, JobStatus
from src.db.models import Job, Result, ScraperConfig

router = APIRouter()

# Delivery keys that only shape a file (no message leaves BridgeLeads because of them).
_HARMLESS_DELIVER_KEYS = frozenset({"formats", "csv_layout"})
_PUBLIC_TRIGGERS = frozenset({"manual", "scheduled", "batch", "test", "api"})
_ENRICHMENT_KEYS = frozenset({"property_lookup", "skip_tracing"})  # EnrichmentConfig

# Required by every v1 create.
IdempotencyKey = Annotated[str, Header(
    alias="Idempotency-Key", min_length=8, max_length=64, pattern=r"^[A-Za-z0-9_-]+$",
    description="One per intended create (a UUID). Retrying with the same key returns "
                "what it created instead of a second one.")]


def one_idempotency_key(request: Request) -> None:
    """FastAPI reads the last of repeated headers: refuse an ambiguous request."""
    if len(request.headers.getlist("idempotency-key")) != 1:
        raise V1Error(422, "invalid_request", "Send exactly one Idempotency-Key header.")


_ELIGIBILITY_MESSAGES = {
    "api_run_unsupported": "This scraper has settings the API cannot run (delivery, "
                           "contact lookups, a schedule or a batch). Run it from the dashboard.",
    "config_inactive": "This scraper is unavailable.",
    "run_in_flight": "This scraper already has a run in progress.",
    "not_entitled": "Your current plan does not include this scraper.",
    "frozen": "Your account cannot start runs right now.",
    "ended": "Your paid access has ended.",
    "over_limit": "Your account has reached its record limit.",
}


def api_runnable(config: ScraperConfig) -> bool:
    """A run the API starts on ``config`` would do nothing but scrape: no batch, no
    recurring schedule, no paid lookup, no delivery (email, webhook, dialer). Any shape
    it does not recognize fails closed. P3c-2's POST re-checks it before enqueueing."""
    if config.batch_id is not None or config.skip_trace_enabled:
        return False
    schedule, enrichment, deliver = config.schedule, config.enrichment, config.deliver
    if not isinstance(schedule, dict) or schedule.get("frequency", "manual") != "manual":
        return False
    if isinstance(enrichment, list):  # legacy rows: a list of enabled lookups
        if not all(item == "property_lookup" for item in enrichment):
            return False
    elif not (isinstance(enrichment, dict) and enrichment.keys() <= _ENRICHMENT_KEYS
              and all(isinstance(v, bool) for v in enrichment.values())
              and not enrichment.get("skip_tracing")):
        return False
    if not isinstance(deliver, dict):
        return False
    return not any(value for key, value in deliver.items() if key not in _HARMLESS_DELIVER_KEYS)


class RunEligibility(BaseModel):
    can_run: bool
    code: str | None = Field(description="Why not, when can_run is false.")
    message: str | None
    resumes_at: datetime | None = Field(description="When an over_limit block lifts.")


class Scraper(BaseModel):
    id: str
    name: str
    county: str
    state: str
    record_type: str
    created_at: datetime
    updated_at: datetime
    run_eligibility: RunEligibility


class ScraperList(BaseModel):
    data: list[Scraper]
    has_more: bool
    next_cursor: str | None


class Run(BaseModel):
    id: str
    scraper_id: str = Field(description="May name a scraper that has since been deleted.")
    status: JobStatus
    trigger: Literal["manual", "scheduled", "batch", "test", "api", "unknown"]
    county: str
    state: str
    record_type: str
    date_from: date | None
    date_to: date | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    lead_count: int | None = Field(description=(
        "Done runs only: the leads GET /leads?run_id= lists now. A live count; late "
        "deliveries and privacy removals change it."))


class RunList(BaseModel):
    data: list[Run]
    has_more: bool
    next_cursor: str | None


def _cursor(value: str | None):
    if value is None:
        return None
    try:
        return decode_cursor(value)
    except InvalidCursorError:
        raise V1Error(422, "invalid_cursor", "The cursor is not valid.") from None


def _after(cursor, created, row_id):
    when, last_id = cursor
    return tuple_(created, row_id) < tuple_(
        literal(when, ScraperConfig.created_at.type), literal(last_id, row_id.type))


def _page(rows: list, limit: int) -> tuple[list, bool, str | None]:
    has_more = len(rows) > limit
    rows = rows[:limit]
    return rows, has_more, (encode_cursor(rows[-1].created_at, str(rows[-1].id))
                            if has_more else None)


async def _scrapers(db, auth: pk.AuthenticatedKey, configs: list) -> list[Scraper]:
    answers = await config_run_eligibility(db, auth.user, configs, auth.at)  # once per page
    out = []
    for c in configs:
        a = answers[c.id]
        code = a.code if not a.can_run else None
        if a.can_run and not api_runnable(c):
            code = "api_run_unsupported"
        out.append(Scraper(
            id=str(c.id), name=c.name, county=(c.county or "").lower(),
            state=(c.state or "").upper(), record_type=c.record_type,
            created_at=c.created_at, updated_at=c.updated_at,
            run_eligibility=RunEligibility(
                can_run=code is None, code=code,
                message=_ELIGIBILITY_MESSAGES.get(code, "This scraper cannot run now.")
                if code else None,
                resumes_at=a.resumes_at if code == "over_limit" else None),
        ))
    return out


def _owned_configs(user_id: str):
    return select(ScraperConfig).where(ScraperConfig.user_id == user_id, ScraperConfig.active)


@router.get("/scrapers", response_model=ScraperList)
async def list_scrapers(
    auth: Annotated[pk.AuthenticatedKey, Depends(require_api_key("scrapers:read"))],
    db: Db,
    county: Annotated[str | None, Query(min_length=1, max_length=64,
                                        pattern=r"^[A-Za-z][A-Za-z _'.-]*$")] = None,
    state: Annotated[str | None, Query(pattern=r"^[A-Za-z]{2}$")] = None,
    record_type: Annotated[str | None, Query(max_length=32)] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    cursor: Annotated[str | None, Query(max_length=200)] = None,
) -> ScraperList:
    if record_type is not None and record_type not in ALL_RECORD_TYPES:
        raise V1Error(422, "invalid_record_type", "Unknown record_type.")
    before = _cursor(cursor)
    query = _owned_configs(auth.user.id)
    if county is not None:
        query = query.where(func.lower(ScraperConfig.county) == county.lower())
    if state is not None:
        query = query.where(func.upper(ScraperConfig.state) == state.upper())
    if record_type is not None:
        query = query.where(ScraperConfig.record_type == record_type)
    if before is not None:
        query = query.where(_after(before, ScraperConfig.created_at, ScraperConfig.id))
    query = query.order_by(ScraperConfig.created_at.desc(), ScraperConfig.id.desc())
    async with statement_deadline(db):
        rows = list((await db.execute(query.limit(limit + 1))).scalars())
        rows, has_more, next_cursor = _page(rows, limit)
        data = await _scrapers(db, auth, rows)
    return ScraperList(data=data, has_more=has_more, next_cursor=next_cursor)


@router.get("/scrapers/{scraper_id}", response_model=Scraper)
async def get_scraper(
    scraper_id: uuid.UUID,
    auth: Annotated[pk.AuthenticatedKey, Depends(require_api_key("scrapers:read"))],
    db: Db,
) -> Scraper:
    async with statement_deadline(db):
        config = (await db.execute(_owned_configs(auth.user.id)
                                   .where(ScraperConfig.id == str(scraper_id)))).scalar()
        if config is None:
            raise V1Error(404, "scraper_not_found", "No scraper with that id.")
        return (await _scrapers(db, auth, [config]))[0]


def _iso_date(value: Any) -> date | None:
    """Stored as MM/DD/YYYY (older rows may differ): anything unreadable is null."""
    if not isinstance(value, str):
        return None
    for fmt in ("%m/%d/%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(value.strip(), fmt).date()
        except ValueError:
            continue
    return None


def _runs_query(user_id: str):
    # Tenant-matched on the job AND its scraper, active or not (history stays listable);
    # a job pointing at another account's scraper fails closed, as in GET /leads.
    return (select(Job, ScraperConfig.county, ScraperConfig.state, ScraperConfig.record_type)
            .join(ScraperConfig, and_(ScraperConfig.id == Job.scraper_config_id,
                                      ScraperConfig.user_id == user_id))
            .where(Job.user_id == user_id))


async def _runs(db, user_id: str, today: date, rows: list) -> list[Run]:
    # Plain user id and date, never auth.user: a run start may have rolled the session
    # back, which expires every ORM object loaded before it.
    done = [str(r.Job.id) for r in rows if r.Job.status == JobStatus.DONE.value]
    counts: dict[str, int] = {}
    if done:
        delivered = (delivered_leads(user_id, today, Result.job_id)
                     .where(Result.job_id.in_(done)).subquery())
        counts = {str(job_id): n for job_id, n in (await db.execute(
            select(delivered.c.job_id, func.count()).group_by(delivered.c.job_id))).all()}
    return [Run(
        id=str(r.Job.id), scraper_id=str(r.Job.scraper_config_id), status=r.Job.status,
        trigger=r.Job.trigger if r.Job.trigger in _PUBLIC_TRIGGERS else "unknown",
        county=(r.county or "").lower(), state=(r.state or "").upper(),
        record_type=r.record_type, date_from=_iso_date(r.Job.date_from),
        date_to=_iso_date(r.Job.date_to), created_at=r.Job.created_at,
        started_at=r.Job.started_at, finished_at=r.Job.finished_at,
        lead_count=counts.get(str(r.Job.id), 0) if str(r.Job.id) in done else None,
    ) for r in rows]


@router.get("/runs", response_model=RunList)
async def list_runs(
    auth: Annotated[pk.AuthenticatedKey, Depends(require_api_key("runs:read"))],
    db: Db,
    scraper_id: uuid.UUID | None = None,
    status: JobStatus | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    cursor: Annotated[str | None, Query(max_length=200)] = None,
) -> RunList:
    before = _cursor(cursor)
    query = _runs_query(auth.user.id)
    if scraper_id is not None:
        query = query.where(Job.scraper_config_id == str(scraper_id))
    if status is not None:
        query = query.where(Job.status == status.value)
    if before is not None:
        query = query.where(_after(before, Job.created_at, Job.id))
    query = query.order_by(Job.created_at.desc(), Job.id.desc())
    async with statement_deadline(db):
        rows = list((await db.execute(query.limit(limit + 1))).all())
        has_more = len(rows) > limit
        rows = rows[:limit]
        data = await _runs(db, auth.user.id, auth.at.date(), rows)
    last = rows[-1].Job if has_more else None
    return RunList(data=data, has_more=has_more,
                   next_cursor=encode_cursor(last.created_at, str(last.id)) if last else None)


@router.get("/runs/{run_id}", response_model=Run)
async def get_run(
    run_id: uuid.UUID,
    auth: Annotated[pk.AuthenticatedKey, Depends(require_api_key("runs:read"))],
    db: Db,
) -> Run:
    async with statement_deadline(db):
        rows = list((await db.execute(_runs_query(auth.user.id)
                                      .where(Job.id == str(run_id)))).all())
        if not rows:
            raise V1Error(404, "run_not_found", "No run with that id.")
        return (await _runs(db, auth.user.id, auth.at.date(), rows))[0]


# ── starting a run (runs:write) ───────────────────────────────────────────────

_REFUSALS = {  # 402 account refusals, by their code (src/api/errors.py RUN_REFUSAL_CODES)
    "frozen": "Your account cannot start runs right now.",
    "ended": "Your paid access has ended.",
    "over_limit": "Your account has reached its record limit.",
}


def _require_api_runnable(config: ScraperConfig) -> None:
    if not api_runnable(config):
        raise V1Error(422, "api_run_unsupported", _ELIGIBILITY_MESSAGES["api_run_unsupported"])


def _v1_refusal(exc: HTTPException) -> V1Error:
    """The dashboard's run-start refusal as a v1 error: a fixed code and sentence, never
    its detail (upgrade copy, usage numbers, the holding job's id)."""
    detail = exc.detail if isinstance(exc.detail, dict) else {}
    match exc.status_code:
        case 404:
            return V1Error(404, "scraper_not_found", "No scraper with that id.")
        case 409 if detail.get("code") == "run_in_flight":
            return V1Error(409, "run_in_flight", _ELIGIBILITY_MESSAGES["run_in_flight"])
        case 422 if detail.get("code") == "idempotency_key_reused":
            return V1Error(422, "idempotency_key_reused",
                           "This Idempotency-Key was already used for a different run request.")
        case 422:
            return V1Error(422, "connector_unavailable",
                           "This scraper's county source is not available right now.")
        case 402:
            code = getattr(exc, "code", None)
            if code in _REFUSALS:
                return V1Error(402, code, _REFUSALS[code])
            if detail:  # the structured entitlement 402 (entitlements.plan_limit_http)
                return V1Error(402, "not_entitled", _ELIGIBILITY_MESSAGES["not_entitled"])
            return V1Error(402, "run_refused", "This run cannot start.")
        case 429:
            return V1Error(429, "rate_limited", "Too many requests.",
                           headers={k: v for k, v in (exc.headers or {}).items()
                                    if k.lower() == "retry-after"})
    if exc.status_code >= 500:
        raise exc  # the v1 5xx handler answers with generic text
    return V1Error(exc.status_code, "run_refused", "This run cannot start.")


@router.post("/scrapers/{scraper_id}/runs", response_model=Run, status_code=201,
             responses={200: {"model": Run, "description": "A replay: the run this "
                              "Idempotency-Key already started, in its current state."}})
async def start_scraper_run(
    scraper_id: uuid.UUID,
    request: Request,
    response: Response,
    auth: Annotated[pk.AuthenticatedKey, Depends(require_api_key("runs:write"))],
    db: Db,
    idempotency_key: IdempotencyKey,
) -> Run:
    """Start a run of an API-runnable scraper (run_eligibility.code is not
    api_run_unsupported). The run only scrapes: its leads are not emailed, sent to a
    webhook or dialer, or looked up. 201 for a new run, 200 for a replay."""
    one_idempotency_key(request)
    from src.api.routes.jobs import start_run

    user_id, today = auth.user.id, auth.at.date()  # plain values: see _runs
    try:
        job, _config, replayed = await start_run(
            db, auth.user, str(scraper_id), API_TRIGGER, request, idempotency_key,
            require=_require_api_runnable,
            still_allowed=lambda: still_allowed(db, auth, "runs:write"))
    except V1Error:
        raise
    except HTTPException as exc:
        raise _v1_refusal(exc) from None
    run_id = str(job.id)
    async with statement_deadline(db):
        # populate_existing: the session already holds this job (expire_on_commit=False), and
        # a replay must show what the worker did since, as GET /runs/{id} does.
        rows = list((await db.execute(_runs_query(user_id).where(Job.id == run_id)
                                      .execution_options(populate_existing=True))).all())
        run = (await _runs(db, user_id, today, rows))[0]
    if replayed:
        response.status_code = 200
    return run
