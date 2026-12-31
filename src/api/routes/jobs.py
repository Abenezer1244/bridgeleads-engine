"""Job routes: CRUD + SSE live log stream."""

import asyncio
import concurrent.futures
import functools
import html
import json
import math
import secrets
import threading
import time
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, get_args

import redis as _sync_redis
import redis.exceptions as _redis_exceptions
from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials
from sqlalchemy import (
    ColumnElement,
    String,
    and_,
    false,
    func,
    not_,
    or_,
    select,
    text,
    tuple_,
    type_coerce,
    update,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.api import sse_leases
from src.api.auth import CurrentUser, get_auth_context
from src.api.deps import get_db, get_rls_db
from src.api.dialer_filters import dialer_ready_conditions
from src.api.download_spool import ClosingStreamingResponse, DownloadSpool, spooled_csv
from src.api.entitlements import raise_plan_features, skip_trace_violation
from src.api.errors import (
    is_database_lock_contention,
    is_database_unavailable,
    no_store_errors,
    run_refusal_http,
)
from src.api.lead_actionability import (
    ADDRESS_PLACEHOLDER,
    DELIVERY_EXCLUDED_KEY,
    NOT_QUALIFIED,
    actionable_condition,
    has_address_condition,
    not_privacy_suppressed_condition,
    shown_condition,
)
from src.api.lead_qualification import (
    HOLD_KEY,
    is_subject,
    policy_of,
    qualification_reasons,
    qualification_state,
)
from src.api.middleware import audit_log, rate_limit, sanitize_search
from src.api.owner_filters import build_owner_conditions
from src.api.quota import run_eligibility
from src.api.results_category import (
    DEFAULT_RESULTS_CATEGORY,
    ResultsCategory,
    ResultsListCategory,
    already_delivered_condition,
    download_rows_select,
    list_condition,
)
from src.api.results_sort import DEFAULT_RESULTS_SORT, ResultsSort, results_order_by
from src.api.routes.auth_helpers.registration import _integrity_error_fields
from src.api.run_breakdown import (
    breakdown_from_job,
    customer_view,
    live_breakdown,
    read_partition_async,
)
from src.api.schemas import (
    RUN_START_402_RESPONSES,
    AlreadyDeliveredContacts,
    AuctionCoverage,
    ContactLookupAction,
    ContactLookupConfirmErrorResponse,
    ContactLookupConfirmRequest,
    ContactLookupExcluded,
    ContactLookupList,
    ContactLookupOutcomes,
    ContactLookupPause,
    ContactLookupQuote,
    ContactLookupQuoteRequest,
    ContactLookupStatus,
    ContactLookupSummary,
    ContactLookupUnavailableResponse,
    DuplicateSource,
    IdempotencyKeyReusedResponse,
    JobCompletedCount,
    JobCompletedCountRefused,
    JobCreate,
    JobResponse,
    LogLine,
    PlainRefusalResponse,
    QualificationReason,
    RequestValidationErrorResponse,
    ResultRow,
    ResultsPage,
    RunBreakdown,
)
from src.api.task_publish import publish
from src.api.tax_filters import build_tax_conditions, tax_cap_condition
from src.config import settings
from src.config.constants import (
    AUCTION_PUBLICATION_LAG_DAYS,
    CANCELLABLE_STATUSES,
    SKIP_TRACE_ADDON_PLANS,
    normalize_plan,
    scrape_queue_for_plan,
)
from src.config.lookup_pricing import CURRENCY as LOOKUP_CURRENCY
from src.config.lookup_pricing import PRICING_VERSION as LOOKUP_PRICING_VERSION
from src.config.lookup_pricing import included_lookups_remaining, unit_price_cents
from src.db import Job, JobLog, Result, ScraperConfig, User
from src.db import session as db_session
from src.utils.logger import setup_logger
from src.utils.owner_basis import owner_name_basis
from src.utils.owner_pending import is_king_run, is_king_tax, owner_name_pending
from src.utils.skip_trace_pause_state import UNKNOWN as PAUSE_UNKNOWN
from src.utils.skip_trace_pause_state import PauseState, read_pause_state

_logger = setup_logger("api.jobs")

# Rows per cursor FETCH when a job's lead CSV is built (download_export): small
# enough to keep the API's memory flat, large enough not to round-trip per row.
_DOWNLOAD_STREAM_ROWS = 500

# Live log stream (GET /jobs/{id}/logs).
_SSE_TERMINAL_STATUSES = frozenset({"done", "failed", "cancelled"})
_SSE_MAX_DURATION_SECONDS = 1800
_SSE_ADMISSION_SECONDS = 5  # a stream may wait this long for Redis to grant its slot
_SSE_STATUS_CHECK_SECONDS = 60
# How often the stream sends a comment line when the job is quiet.
#
# A scrape can produce nothing for minutes at a time — 401 consecutive seconds on
# the run that prompted this work — and until now the connection sent no bytes
# either. A dropped TCP connection is indistinguishable from a quiet one until
# something is written, so the client's "LIVE" indicator could sit green on a
# stream that had been dead for minutes, which is worse than showing nothing.
#
# A `:` comment is the SSE-native way to say "still here". It carries no event,
# clients skip it by spec, and this one is deliberately about the TRANSPORT only:
# it proves the stream is open, never that the worker is making progress. That
# second question is answered by progress_stalled on the job itself, and the two
# must not be conflated — a healthy connection to a dead worker is exactly the
# state the whole Live Run rework exists to stop misreporting.
_SSE_KEEPALIVE_SECONDS = 15
# How long a stream whose job is over keeps listening for its last lines: the worker marks
# a job done before it writes its closing line and publishes the end.
_SSE_END_GRACE_SECONDS = 5
_SSE_TIMEOUT_EVENT = "data: {\"type\": \"timeout\"}\n\n"
# Stored lines read (and held) at a time when a log is replayed.
_LOG_PAGE_ROWS = 500
# A finished job's replay holds no lease; it is cut when one step (the next page read, or a
# send to a client that stopped reading) takes longer than this.
_REPLAY_STEP_SECONDS = 30
_SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "X-Accel-Buffering": "no",  # Disable nginx buffering for SSE
}

router = APIRouter(prefix="/jobs", tags=["jobs"])

# A stored phone/email "has content" when it holds a character outside this class.
# The leads table (FE `nonBlank`) tests the SAME class, so a row whose cell shows a
# contact is never summarised as "not looked up". Not PostgreSQL trim(): it strips
# only spaces, while JS String.trim() also strips tabs and newlines. Blanks are
# normalised to NULL at bind; this catches legacy plaintext stored before that
# (dialer_filters.py). A presence test only, never a match on the value. The column
# is coerced to plain String so the pattern binds as text, not through the
# encrypting type.
_CONTENT_PATTERN = r"[^ \t\n\r\f\v]"


def _has_content(column) -> ColumnElement[bool]:
    return func.coalesce(type_coerce(column, String), "").regexp_match(_CONTENT_PATTERN)


_HAS_CONTACT = or_(_has_content(Result.phone), _has_content(Result.email))
_STATUS = Result.skip_trace_status

# AlreadyDeliveredContacts buckets: disjoint predicates, counted in one statement.
# A lead still marked not_attempted that carries a contact is a legacy answered row
# (traced before the status existed): it counts as found, as the leads table shows it.
_CONTACT_BUCKETS = (
    ("found", or_(_STATUS == "hit", and_(_STATUS == "not_attempted", _HAS_CONTACT))),
    ("none_found", _STATUS == "miss"),
    ("looking", _STATUS.in_(("queued", "submitted"))),
    ("failed", _STATUS == "errored"),
    ("not_looked_up", and_(_STATUS == "not_attempted", not_(_HAS_CONTACT))),
    ("removed", _STATUS == "purged"),
)


def _run_delivered(job: Job) -> bool:
    """Whether this run's rows may leave the building (audit 2026-09-25, N-03).

    `done` is the only billed state: the quota reservation and the charge commit
    with it, and a cancelled or failed run is never charged. Segments and the
    batch combined export already apply the same rule (2026-09-08). `done` is
    terminal (`_set_status` never moves a job out of it), so this cannot flip back.
    """
    return job.status == "done"


def _undelivered_run_409() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail={
            "code": "run_not_finished",
            "message": "This run has not finished, so there is nothing to download yet.",
        },
    )


def _snapshot_breakdown(job: Job) -> tuple[RunBreakdown | None, bool]:
    """The run-count breakdown the worker froze on this row, and whether a stored
    one was REJECTED.

    A stored snapshot that does not add up cannot happen by construction; if one
    ever does, nothing is shown rather than numbers that contradict each other, and
    the reason is logged (ids only, no row data). Rejected is not "absent": the
    caller must not fall back to the live partition for it, which could show
    post-backfill numbers in place of the run's own (fail closed, Codex 2c r4).
    """
    values, problem = breakdown_from_job(job)
    if problem is not None:
        _logger.warning("Job %s: stored run-count breakdown rejected (%s)", job.id, problem)
    return ((RunBreakdown(**customer_view(values)) if values is not None else None),
            problem is not None)


def _job_response(job: Job, config: ScraperConfig | None) -> JobResponse:
    """A JobResponse with the fields that live on the job's scraper config.

    The one place both the list and the single-job endpoints fill them. GET
    /jobs/{id} used to skip this, so record_type came back null there and the
    Results page could not tell an auction-lead job (its "Notice Date" header).
    """
    resp = JobResponse.model_validate(job)
    resp.breakdown, _rejected = _snapshot_breakdown(job)
    resp.breakdown_basis = "snapshot" if resp.breakdown is not None else None
    if config is not None:
        resp.scraper_name = config.name
        resp.county = config.county
        resp.state = config.state
        resp.record_type = config.record_type
        resp.batch_id = config.batch_id  # None for standalone; set for batch children
    return resp


@router.get("", response_model=list[JobResponse])
async def list_jobs(
    current_user: CurrentUser,
    exclude_batch_children: bool = Query(
        False,
        description=(
            "Exclude jobs that belong to a batch (their config carries a batch_id). "
            "The Results page sets this so a batch's child scrapes don't consume the "
            "newest-100 window. The batch shows as one combined row instead."
        ),
    ),
    scraper_config_id: uuid.UUID | None = Query(
        None,
        description=(
            "Only this scraper's runs, filtered before the newest-100 limit, so a "
            "scraper's runs are found however many newer runs the account has."
        ),
    ),
    db: AsyncSession = Depends(get_rls_db),
) -> list[JobResponse]:
    stmt = select(Job).where(Job.user_id == current_user.id)
    if scraper_config_id is not None:
        stmt = stmt.where(Job.scraper_config_id == str(scraper_config_id))
    if exclude_batch_children:
        # Filter batch children out BEFORE the LIMIT (Codex P1) — annotating
        # batch_id post-fetch would let a large batch's children fill the window
        # and push standalone exports out of the response.
        stmt = stmt.join(
            ScraperConfig, ScraperConfig.id == Job.scraper_config_id
        ).where(
            # Belt-and-suspenders tenant scope on the join (Codex): RLS + the
            # Job.user_id filter already bound it, but every joined table carries
            # its own user_id predicate in this codebase.
            ScraperConfig.user_id == current_user.id,
            ScraperConfig.batch_id.is_(None),
        )
    result = await db.execute(stmt.order_by(Job.created_at.desc()).limit(100))
    jobs = result.scalars().all()

    # Batch-load scraper configs for all jobs in one query
    config_ids = list({j.scraper_config_id for j in jobs})
    config_map: dict[str, ScraperConfig] = {}
    if config_ids:
        configs_result = await db.execute(
            select(ScraperConfig).where(
                ScraperConfig.id.in_(config_ids),
                ScraperConfig.user_id == current_user.id,  # defense-in-depth owner filter
            )
        )
        config_map = {str(c.id): c for c in configs_result.scalars().all()}

    responses = []
    for j in jobs:
        responses.append(
            _job_response(j, config_map.get(str(j.scraper_config_id)))
        )
    return responses


# A calendar day is 23 to 25 hours across a DST change; the cap keeps this a
# "one day" count. Migration 178's (user_id, status, finished_at) index bounds the scan.
COMPLETED_COUNT_MAX_SPAN = timedelta(hours=26)
_COMPLETED_COUNT_BAD_WINDOW = (
    "start and end must be ISO 8601 times with a UTC offset, end after start and at "
    "most 26 hours later."
)


def _utc_instant(value: str | None) -> datetime:
    """An offset-bearing ISO 8601 time as UTC, or a 422 with a fixed message (never
    the rejected input). Parsed here rather than by FastAPI so every refusal carries
    the route's no-store header; a date at the edge of the calendar (0001 at +14:00)
    overflows the conversion and is refused, not a 500."""
    try:
        parsed = datetime.fromisoformat(value) if value else None
        if parsed is None or parsed.tzinfo is None:
            raise ValueError
        return parsed.astimezone(UTC)
    except (ValueError, OverflowError):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=_COMPLETED_COUNT_BAD_WINDOW
        ) from None


def _window_param(name: str, description: str) -> dict:
    return {
        "name": name, "in": "query", "required": True, "description": description,
        "schema": {"type": "string", "format": "date-time", "title": name.capitalize()},
    }


# Declared before GET /{job_id}, which would otherwise take "completed-count" as an id.
# The bounds are parsed in the body (so every refusal is no-store and echo-free), which
# makes FastAPI see them as optional; the published contract says what the route needs.
@router.get(
    "/completed-count",
    response_model=JobCompletedCount,
    responses={422: {"model": JobCompletedCountRefused}},
    openapi_extra={"parameters": [
        _window_param("start", "Inclusive start: ISO 8601 with a UTC offset."),
        _window_param("end", "Exclusive end: ISO 8601 with a UTC offset, at most 26 hours after start."),
    ]},
)
async def count_completed_jobs(
    request: Request,
    current_user: CurrentUser,
    response: Response,
    # Published by openapi_extra above as required date-times.
    start: str | None = Query(None, include_in_schema=False),
    end: str | None = Query(None, include_in_schema=False),
    db: AsyncSession = Depends(get_rls_db),
) -> JobCompletedCount:
    """Runs of the caller that finished successfully in [start, end).

    The dashboard sends the viewer's local midnight and the next one, so "today"
    is the viewer's day, not a server zone. GET /jobs returns only the newest 100
    runs, so counting that page undercounted a busy day. Batch children count
    one by one, as they do on the dashboard card.
    """
    response.headers["Cache-Control"] = "no-store"
    user_id = str(current_user.id)
    # Auth and the RLS bind ran SQL, so a transaction is open. End it before waiting
    # on Redis: a stalled limiter must not hold a database connection per dashboard
    # poll. The after_begin listener re-binds RLS when the count opens the next one.
    await db.commit()
    with no_store_errors():
        # Own per-user bucket; a stalled limiter proceeds (a read buys nothing and
        # a polling dashboard must not flap to 503), as the lookup reads do.
        try:
            await asyncio.wait_for(
                rate_limit(request, zone="dashboard_read", identifier=user_id),
                _LOOKUP_REDIS_CALL_BOUND_S,
            )
        except TimeoutError:
            _logger.warning("completed-count: rate limiter stalled; proceeding")
        start_utc, end_utc = _utc_instant(start), _utc_instant(end)
        span = end_utc - start_utc
        if span <= timedelta(0) or span > COMPLETED_COUNT_MAX_SPAN:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=_COMPLETED_COUNT_BAD_WINDOW,
            )
        count = (
            await db.execute(
                select(func.count())
                .select_from(Job)
                .where(
                    Job.user_id == user_id,
                    Job.status == "done",
                    Job.finished_at >= start_utc,
                    Job.finished_at < end_utc,
                )
            )
        ).scalar_one()
    return JobCompletedCount(count=count)


# ─── One active run per scraper (UX audit F-003, migration 104) ──────────────
# The partial unique index is the authority; the pre-check below only turns the
# common case into a clear 409 before any other work.
ONE_ACTIVE_JOB_INDEX = "uq_jobs_one_active_per_config"
# Migration 181: one job per (user, idempotency key).
IDEMPOTENCY_KEY_INDEX = "uq_jobs_user_idempotency_key"


class IdempotencyRaceError(Exception):
    """A concurrent create with the same idempotency key committed first. The
    session is rolled back; the caller re-reads that job and replays it."""


def _run_in_flight_http(job_id: str | None, *, stopping: bool) -> HTTPException:
    from src.api.config_eligibility import run_in_flight_message

    return HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail={
            "code": "run_in_flight",
            "job_id": job_id,
            "message": run_in_flight_message(stopping),
        },
    )


async def _run_in_flight(db: AsyncSession, user_id, config_id) -> tuple[str, bool] | None:
    """The job holding this config's run slot, as (job_id, still_stopping), or None.
    Owner-scoped, so the id returned is always the caller's own job."""
    row = (await db.execute(
        select(Job.id, Job.status)
        .where(
            Job.scraper_config_id == config_id,
            Job.user_id == user_id,
            Job.holds_run_slot(),
        )
        .order_by(Job.created_at.desc())
        .limit(1)
    )).first()
    if row is None:
        return None
    return str(row.id), row.status == "cancelled"


async def enqueue_scrape_job(
    db: AsyncSession,
    current_user,
    config: "ScraperConfig",
    trigger: str,
    request: Request,
    idempotency_key: str | None = None,
) -> "Job":
    """Enforce the run gates, create a pending Job for `config`, commit, then
    enqueue the Celery scrape task. POST /jobs is its only caller; the scheduler
    and the batch fan-out start runs through their own dispatch paths.

    The caller owns config lookup/creation; this helper never re-checks
    `config.active`.

    Every refusal comes from ``config_run_eligibility``, the same evaluator
    GET /scrapers reports, so Run now cannot disagree with this gate. In order:
      * 409 run_in_flight: a config with an active job, or one cancelled mid-run
        whose worker has not stopped yet (see Job.holds_run_slot);
      * 422 when no active connector serves the scraper's record type (D1);
      * 402 entitlement (structured), when the plan does not include this
        record type or county — audit-logged only while ENTITLEMENT_ENFORCEMENT
        is off. An existing config can outlive a downgrade, so this re-validates
        against the CURRENT plan;
      * 402 account rule (frozen / ended / over the record limit), which keeps
        the two reasons apart on purpose: "over your limit" sends a customer
        whose card failed to the upgrade page, which does not fix a payment.
    """
    from datetime import UTC, datetime

    from src.api.config_eligibility import config_run_eligibility
    from src.api.entitlements import enforce_runnable_http

    # One clock for every gate below.
    now = datetime.now(UTC)
    eligibility = (await config_run_eligibility(db, current_user, [config], now))[config.id]

    if eligibility.code == "run_in_flight":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "run_in_flight",
                "job_id": eligibility.job_id,
                "message": eligibility.message,
            },
        )
    if eligibility.code == "config_inactive":
        # Reached only for an ACTIVE scraper whose record type no connector serves
        # (an inactive one is a 404 above): not a payment problem, so not a 402 (D1).
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=eligibility.message)
    # Raises the structured 402 when enforcing; audit-logs otherwise.
    enforce_runnable_http(eligibility.violation, user=current_user, context="create_job")
    if not eligibility.can_run:
        # The account rule: the same sentence in `detail` as always,
        # with the code and resumes_at added beside it (src/api/errors.py).
        raise run_refusal_http(eligibility.code, eligibility.message, eligibility.resumes_at)

    job = Job(
        id=str(uuid.uuid4()),
        user_id=current_user.id,
        scraper_config_id=config.id,
        status="pending",
        trigger=trigger,
        idempotency_key=idempotency_key,
    )
    # Plain values, read BEFORE the flush: a rollback below expires every ORM
    # object in the session, and reading an expired attribute lazy-loads, which an
    # async session cannot do (MissingGreenlet, a 500 instead of the 409).
    user_id, config_id = current_user.id, config.id
    db.add(job)
    try:
        await db.flush()
    except IntegrityError as exc:
        # Only the one-active-run index means "already running"; any other
        # violation is a real error and must not be dressed up as a 409.
        fields = _integrity_error_fields(exc)
        constraint = fields.get("constraint_name") or ""
        if fields.get("sqlstate") == "23505" and IDEMPOTENCY_KEY_INDEX in constraint:
            # Same key, a concurrent create committed first: the caller replays it.
            await db.rollback()
            raise IdempotencyRaceError() from None
        if fields.get("sqlstate") != "23505" or ONE_ACTIVE_JOB_INDEX not in constraint:
            raise
        # A concurrent request won the race between our pre-check and insert.
        # Roll back first (the session is unusable until then; the RLS GUC is
        # re-applied on the next transaction), then name the winner. It may
        # already have finished, so the id can be None.
        await db.rollback()
        winner = await _run_in_flight(db, user_id, config_id)
        raise _run_in_flight_http(
            winner[0] if winner else None, stopping=bool(winner and winner[1])
        ) from None
    # Commit BEFORE enqueuing so the row is durably 'pending' when the worker
    # consumes the message. The worker claims the job with an atomic CAS
    # (UPDATE ... WHERE status='pending'); if we enqueued first and a worker
    # consumed the task before this transaction committed, that claim would see
    # no row (rowcount=0), bail to avoid a double-scrape, and the job would
    # commit orphaned in 'pending' forever (watchdog deliberately skips fresh
    # retry_count=0 pending). This is the same commit-then-enqueue contract the
    # batch fan-out already uses. get_db's teardown commit then no-ops on the
    # clean session; the after_begin listener re-applies the RLS GUC on the next
    # transaction (the is_local GUC self-clears on this commit).
    await db.commit()

    # Enqueue Celery task — paid plans get priority queue. If the broker publish
    # fails here the job is already committed 'pending'; the watchdog re-delivers
    # it (its atomic claim dedupes), so we never strand it.
    from src.workers.tasks import run_scrape_job

    queue = scrape_queue_for_plan(current_user.plan)
    job_id = job.id
    try:
        await publish(lambda: run_scrape_job.apply_async(args=[job_id], queue=queue))
    except Exception:
        # Broker publish failed (e.g. Redis blip). The job is already durably
        # committed 'pending', so we do NOT 500: a 500 here would tell the client
        # the create failed and invite a retry, minting a DUPLICATE job for the
        # same intent. Instead we log and return the committed job — the watchdog
        # re-delivers orphaned fresh-pending rows within ~10 min and its atomic
        # claim dedupes, so the scrape still runs exactly once.
        _logger.warning(
            "run_scrape_job publish failed for job_id=%s; committed 'pending', "
            "leaving for watchdog re-delivery",
            job.id,
            exc_info=True,
        )

    audit_log(request, "job_created", current_user.id, f"job_id={job.id}")
    return job


def _canonical_uuid(value: str) -> str:
    """A UUID string in canonical form, or the value unchanged if it is not one."""
    try:
        return str(uuid.UUID(value))
    except ValueError:
        return value


async def _keyed_replay(
    db: AsyncSession, user_id: str, config_id: str, trigger: str, key: str
) -> tuple[Job, ScraperConfig | None] | None:
    """The job this user already created with idempotency ``key`` and its scraper, as
    a replay answers it; None when there is none.

    Owner-scoped on every read (RLS is the belt). The original job comes back
    whatever happened since: finished, failed or cancelled, and even after the
    plan, quota or connector changed or the scraper was deactivated, because the
    request it answers was already accepted. A different request under the same
    key (another scraper or trigger) is a client bug: 422, never a silent replay.
    Keys are one namespace per account: the dashboard (manual/test) and the public
    API (api) never replay each other's runs.
    """
    job = (await db.execute(
        select(Job).where(Job.user_id == user_id, Job.idempotency_key == key)
    )).scalar_one_or_none()
    if job is None:
        return None
    if (
        _canonical_uuid(str(job.scraper_config_id)) != _canonical_uuid(config_id)
        or job.trigger != trigger
    ):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "code": "idempotency_key_reused",
                "message": "This idempotency key was already used for a different run request.",
            },
        )
    config = (await db.execute(
        select(ScraperConfig).where(
            ScraperConfig.id == job.scraper_config_id,
            ScraperConfig.user_id == user_id,  # active or not: the job exists either way
        )
    )).scalar_one_or_none()
    return job, config


async def start_run(
    db: AsyncSession,
    current_user,
    config_id: str,
    trigger: str,
    request: Request,
    idempotency_key: str | None = None,
    require=None,
    still_allowed=None,
) -> tuple[Job, ScraperConfig | None, bool]:
    """Start a run of one of the user's active scrapers: (job, its scraper, replayed).

    The one run-start path of POST /jobs (dashboard) and POST /api/v1/scrapers/{id}/runs.
    ``require(config)`` is the caller's own refusal for a scraper it may not run (the API
    raises for one with side effects); it runs after the replay, so a request already
    accepted always gets its run back. ``still_allowed()`` is awaited last before the run
    is made, in its transaction: a key revoked while the request waited starts nothing.
    Raises the dashboard's HTTPExceptions; the API maps
    them. After a refusal or race the session was rolled back: callers read ``user_id``
    and the returned objects, never ORM objects they held before (they are expired).
    """
    user_id = str(current_user.id)
    key = idempotency_key

    async def replay() -> tuple[Job, ScraperConfig | None, bool] | None:
        found = await _keyed_replay(db, user_id, config_id, trigger, key)
        if found is None:
            return None
        audit_log(request, "job_create_replayed", user_id, f"job_id={found[0].id}")
        return found[0], found[1], True

    # Auth ran SQL, so a transaction is open. End it before every wait on Redis;
    # the after_begin listener re-binds RLS on the next one.
    await db.commit()
    # Every request, replays included, spends the per-user request budget; only
    # a create spends `jobs` below.
    await rate_limit(request, zone="job_requests", identifier=user_id)

    # Idempotent replay (migration 181) BEFORE the create limit and every gate: a
    # client retrying a create whose response was lost gets the job it already
    # has, even at the create limit or after its run finished.
    if key:
        if (found := await replay()) is not None:
            return found
        await db.commit()
    try:
        await rate_limit(request, zone="jobs", identifier=user_id)
    except HTTPException as exc:
        # The same request's twin may have committed while this one waited: a 429
        # must not hide the job this key already has.
        if key and exc.status_code == status.HTTP_429_TOO_MANY_REQUESTS:
            if (found := await replay()) is not None:
                return found
        raise

    # Verify scraper config belongs to user AND is active (a manual "Run now"
    # only targets a real, non-soft-deleted scraper).
    config_result = await db.execute(
        select(ScraperConfig).where(
            ScraperConfig.id == config_id,
            ScraperConfig.user_id == user_id,
            ScraperConfig.active,
        )
    )
    config = config_result.scalar_one_or_none()
    if config is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Scraper not found")
    if require is not None:
        require(config)
    if still_allowed is not None:
        await still_allowed()

    try:
        job = await enqueue_scrape_job(
            db, current_user, config, trigger, request, idempotency_key=key
        )
    except IdempotencyRaceError:
        # A concurrent create with this key won the insert: replay it.
        found = await replay()
        if found is None:
            raise RuntimeError("idempotency key index fired but no keyed job is visible") from None
        return found
    except HTTPException as exc:
        # The run-in-flight refusal can be this same request's concurrent twin
        # having committed between the replay read above and the run gate: with a
        # key, check again and replay it rather than refuse it.
        if (
            key
            and exc.status_code == status.HTTP_409_CONFLICT
            and isinstance(exc.detail, dict)
            and exc.detail.get("code") == "run_in_flight"
        ):
            await db.rollback()
            if (found := await replay()) is not None:
                return found
        raise
    return job, config, False


@router.post(
    "",
    response_model=JobResponse,
    status_code=status.HTTP_201_CREATED,
    responses={
        **RUN_START_402_RESPONSES,
        422: {
            "model": (
                RequestValidationErrorResponse | IdempotencyKeyReusedResponse | PlainRefusalResponse
            ),
            "description": (
                "A malformed body (validation list); the idempotency key already used "
                "for a different run request (`idempotency_key_reused`); or a sentence "
                "when no connector serves the scraper's record type."
            ),
        },
    },
    description=(
        "Start a run. With `idempotency_key`, a repeat of the same request (same "
        "scraper and trigger) returns the job it already created, in its current "
        "status, and starts nothing; keys are scoped to the account for the life "
        "of the job."
    ),
)
async def create_job(
    body: JobCreate,
    request: Request,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> JobResponse:
    job, config, _replayed = await start_run(
        db, current_user, body.scraper_config_id, body.trigger, request, body.idempotency_key)
    return _job_response(job, config)


@router.get("/{job_id}", response_model=JobResponse)
async def get_job(
    job_id: str,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> JobResponse:
    job_id = _canonical_job_id(job_id)
    result = await db.execute(
        select(Job).where(Job.id == job_id, Job.user_id == current_user.id)
    )
    job = result.scalar_one_or_none()
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
    config = (await db.execute(
        select(ScraperConfig).where(
            ScraperConfig.id == job.scraper_config_id,
            ScraperConfig.user_id == current_user.id,  # defense-in-depth owner filter
        )
    )).scalar_one_or_none()
    return _job_response(job, config)


@router.delete("/{job_id}", status_code=status.HTTP_204_NO_CONTENT)
async def cancel_job(
    job_id: str,
    request: Request,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> None:
    await rate_limit(request, zone="writes", identifier=current_user.id)  # audit #3 S3-09
    job_id = _canonical_job_id(job_id)
    # One statement, so the status is checked against the row as it is when the
    # write lands. Checking in Python and then writing by primary key let a cancel
    # that read 'enriching' overwrite the worker's just-committed billed 'done':
    # the customer was charged and holds a download, but the job read cancelled
    # and its paid skip traces were withdrawn (Codex review round 6).
    cancelled = (await db.execute(
        update(Job)
        .where(
            Job.id == job_id,
            Job.user_id == current_user.id,
            Job.status.in_(CANCELLABLE_STATUSES),
        )
        .values(status="cancelled", finished_at=func.now())
        .returning(Job.id)
    )).first()
    if cancelled is not None:
        return
    current = (await db.execute(
        select(Job.status).where(Job.id == job_id, Job.user_id == current_user.id)
    )).scalar_one_or_none()
    if current is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
    raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail=f"Cannot cancel a job in '{current}' status",
    )


@router.get("/{job_id}/results", response_model=ResultsPage)
async def get_results(
    job_id: str,
    current_user: CurrentUser,
    request: Request,
    response: Response,
    db: AsyncSession = Depends(get_rls_db),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    q: str | None = Query(None, max_length=100),
    # Phase 4: tax-delinquent view filters (amount owed + months delinquent).
    # VIEW filter only — narrows what's shown, does not change scraping/billing.
    # Set filters exclude rows without structured tax data (every non-King-tax
    # row), since NULL never satisfies the comparison.
    min_amount: float | None = Query(None, ge=0, le=100_000_000),
    max_amount: float | None = Query(None, ge=0, le=100_000_000),
    # Bounded (Codex security): an unbounded months value produces an
    # out-of-int4 bill_year comparison bound -> Postgres "integer out of range"
    # error / log churn. 1200 months = 100y, safely above any real delinquency.
    min_months: int | None = Query(None, ge=0, le=1200),
    max_months: int | None = Query(None, ge=0, le=1200),
    # Phase 5: dialer-ready filter (valid phone + confirmed not-DNC). VIEW filter.
    dialer_ready: bool = Query(False),
    # Tier 0 (057): owner-location filters. None = no filter; True/False match the
    # stored tri-state exactly (unknown/NULL rows excluded from a definite filter).
    absentee: bool | None = Query(None),
    out_of_state: bool | None = Query(None),
    # Allowlisted order of the first column (Date, or Oldest Tax Year on tax jobs).
    # Anything else is a 422, so no caller-supplied column ever reaches ORDER BY.
    sort: ResultsSort = Query(DEFAULT_RESULTS_SORT),
    # Which bucket to list: the run's new leads (default) or the rows an earlier
    # run of this account already delivered. Allowlisted; anything else is a 422.
    # ``no_address`` lists the rows the run breakdown counts under that name (no
    # property AND no mailing address), so its "N had no address" can be checked.
    # List only: the CSV, export URL and contact lookups still take ResultsCategory.
    category: ResultsListCategory = Query(DEFAULT_RESULTS_CATEGORY),
) -> ResultsPage:
    with no_store_errors():
        # Contacts in the body: no cache may keep it (errors: no_store_errors()).
        response.headers["Cache-Control"] = "no-store"
        # Rate-limit before the (expensive, multi-query) read to prevent DB-amplification DoS.
        await rate_limit(request, zone="general", identifier=current_user.id)
        job_id = _canonical_job_id(job_id)
        result = await db.execute(
            select(Job).where(Job.id == job_id, Job.user_id == current_user.id)
        )
        job = result.scalar_one_or_none()
        if job is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")

        # Look up the scraper config to get the date_range_mode
        config_result = await db.execute(
            select(ScraperConfig).where(
                ScraperConfig.id == job.scraper_config_id,
                ScraperConfig.user_id == current_user.id,  # defense-in-depth owner filter
            )
        )
        config = config_result.scalar_one_or_none()
        from typing import cast

        from src.api.schemas import ScheduleConfigDict
        schedule: ScheduleConfigDict = cast(
            ScheduleConfigDict, (config.schedule or {}) if config else {}
        )
        date_range_mode = schedule.get("date_range_mode") or schedule.get("range_mode", "rolling_90")  # type: ignore[call-overload]  # legacy "range_mode" alias

        safe_q = sanitize_search(q)

        # Standing rule (owner, 2026-09-04): a duplicate is NEVER shown. It was already
        # delivered — and paid for — on an earlier run, so listing it again produced a
        # page of rows for a job the list, the email, the webhook and the bill all
        # reported as zero. The rows stay in `results` as dedup bookkeeping and are still
        # counted in `duplicate_count`/`total_scraped`, which is what the "all N were
        # duplicates" banner is built from — so the run is explained without shipping the
        # rows. Previously they were listed after the new leads and greyed.
        #
        # Per-job delivery ONLY. Lists/segments (src/api/routes/segments.py) and the batch
        # combined export deliberately KEEP duplicates: there, a lead whose only
        # contactable row happens to be a duplicate must not disappear.
        #
        # Owner, 2026-09-17: "227 already delivered" was a number nobody could check.
        # The default view is unchanged (new leads only, never mixed with duplicates);
        # ?category=already_delivered lists the prior-run duplicates on their OWN, with
        # every other rule below (actionable, tax cap, search, filters, sort, paging)
        # applied identically. Reading them is a plain SELECT: nothing here bills,
        # counts against quota or queues a skip trace.
        base_query = select(Result).where(
            Result.job_id == job_id,
            Result.user_id == current_user.id,
            list_condition(category),
        )
        if not _run_delivered(job):
            # N-03: rows exist from `saving` on, but the quota reservation marks the
            # over-allowance ones only after enrichment, and billing happens only at
            # `done`. Until then the run has delivered nothing, so it lists nothing.
            # The scrape stats below still describe the run in progress.
            base_query = base_query.where(false())
        if safe_q:
            pattern = f"%{safe_q}%"
            base_query = base_query.where(
                Result.party_name.ilike(pattern, escape="\\")
                | Result.parcel_id.ilike(pattern, escape="\\")
                | Result.property_address.ilike(pattern, escape="\\")
            )

        # Phase 4: tax filters (amount owed / months delinquent). Applied to the
        # paginated view query so `total` + `items` reflect the filter; the job-level
        # scrape stats below (enriched/parcel/dedup counts) intentionally stay
        # unfiltered (they describe the scrape, not the current filter view).
        from datetime import UTC, datetime, timedelta
        today = datetime.now(UTC).date()
        tax_conditions = build_tax_conditions(
            min_amount, max_amount, min_months, max_months, today
        )
        for cond in tax_conditions:
            base_query = base_query.where(cond)

        # Hard product cap: tax-delinquent rows whose OLDEST unpaid year is more than
        # 18 months old are NEVER shown/counted, regardless of the optional amount/
        # months filters above. Self-scoping (NULL bill_year rows pass), so it's safe
        # on every record type. NOT part of `tax_conditions` because that variable
        # gates the empty-scrape "previous job" hint below — the cap is a standing
        # rule, not a user-set view filter, so it must not change that branch.
        base_query = base_query.where(tax_cap_condition(today))
        # Standing product rule (owner, 2026-09-02): a row with no property AND no
        # mailing address is not a lead — not listed, exported, counted or billed.
        # Kept in `results` for dedup/health only. See src/api/lead_actionability.py.
        # The no_address and not_qualified lists are, by definition, rows this rule excludes.
        if category not in ("no_address", "not_qualified"):
            base_query = base_query.where(shown_condition())

        # Tier 0 (057): owner-location filters (absentee / out-of-state). Same view
        # semantics as the tax filters — narrows total + items, leaves scrape stats.
        for cond in build_owner_conditions(absentee, out_of_state):
            base_query = base_query.where(cond)

        # Phase 5: dialer-ready filter (valid phone + not known-DNC). Uses
        # include_unknown_dnc=True because skip-trace leaves phone_dnc_flag NULL
        # (no DNC feed); a strict IS-FALSE would hide every skip-traced phone. The
        # dialer does the authoritative DNC scrub.
        if dialer_ready:
            for cond in dialer_ready_conditions(include_unknown_dnc=True):
                base_query = base_query.where(cond)

        count_result = await db.execute(
            select(func.count()).select_from(base_query.subquery())
        )
        total = count_result.scalar_one()

        rows_result = await db.execute(
            # Sorted over the whole filtered set BEFORE offset/limit (see results_sort).
            base_query.order_by(*results_order_by(config.record_type if config else None, sort))
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
        rows = rows_result.scalars().all()
        items = [ResultRow.model_validate(r) for r in rows]
        _king = config is not None and is_king_run(config.county, config.state)
        for row, item in zip(rows, items, strict=True):
            item.delivered_late_at = _delivered_late_at(row.enrichment_data)
            item.owner_name_basis = owner_name_basis(item.party_name, row.enrichment_data, king=_king)
        # Why a code violation was or was not delivered, read off the row as it is now.
        # Not on already-delivered copies: they were never enriched, so their reasons
        # would describe the copy rather than the lead the earlier run delivered.
        if category in ("new", "not_qualified"):
            for row, item in zip(rows, items, strict=True):
                if is_subject(row.enrichment_data):
                    item.qualification_state = qualification_state(row)
                    item.qualification_reasons = _shown_reasons(row)
        if config and is_king_tax(config.county, config.record_type):
            for item in items:
                item.owner_name_pending = owner_name_pending(
                    item.party_name, item.parcel_id, item.enrichment_data)
        # A held row a later run delivered is a 'superseded' duplicate naming that run;
        # the same checks decide whether its link may be shown.
        if category in ("already_delivered", "not_qualified") and items:
            await _attach_delivery_provenance(
                db, current_user.id, items, today,
                fill_from_original=category == "already_delivered")

        # Count enriched records (have real property_address), excluding duplicates
        enriched_result = await db.execute(
            select(func.count()).where(
                Result.job_id == job_id,
                Result.user_id == current_user.id,
                Result.is_duplicate.is_(False),
                Result.property_address.isnot(None),
                Result.property_address != "",
                Result.property_address != "(enrichment unavailable)",
                # A row withheld by a privacy rule is in no number this page shows.
                not_privacy_suppressed_condition(),
            )
        )
        enriched_count = enriched_result.scalar_one()

        # Check if enrichment is still running:
        # It's running if parcels exist without addresses AND the enrichment
        # task hasn't finished yet (no "Enrichment complete" log entry).
        parcel_count_result = await db.execute(
            select(func.count()).where(
                Result.job_id == job_id,
                Result.user_id == current_user.id,
                func.length(Result.parcel_id) >= 10,
            )
        )
        parcel_count = parcel_count_result.scalar_one()

        enrichment_done_result = await db.execute(
            select(func.count())
            .select_from(JobLog)
            .join(Job, JobLog.job_id == Job.id)
            .where(
                JobLog.job_id == job_id,
                Job.user_id == current_user.id,
                JobLog.message.like("Enrichment complete%"),
            )
        )
        enrichment_task_finished = enrichment_done_result.scalar_one() > 0

        # Also check the "No records" log — enrichment skipped
        if not enrichment_task_finished:
            skip_result = await db.execute(
                select(func.count())
                .select_from(JobLog)
                .join(Job, JobLog.job_id == Job.id)
                .where(
                    JobLog.job_id == job_id,
                    Job.user_id == current_user.id,
                    JobLog.message.like("No records with parcel%"),
                )
            )
            enrichment_task_finished = skip_result.scalar_one() > 0

        # A terminal job cannot still be enriching: inline enrichment runs before the job
        # leaves `enriching`. Matching log text alone missed every completion line added
        # later ("Address enrichment partly complete...", "Address enrichment failed..."),
        # so a job with deferred mailing lookups reported enriching=true forever and the
        # results page polled every 5 seconds indefinitely. Background mailing recovery is
        # surfaced per row (enrichment_data.mailing_lookup_deferred), not by this flag.
        if job.status in {"done", "failed", "cancelled"}:
            enrichment_task_finished = True

        enriching = parcel_count > 0 and not enrichment_task_finished

        # Total scraped (including duplicates) and duplicate count — both scoped to
        # ACTIONABLE rows so the "all N records were duplicates" banner can never be
        # driven by rows that are not leads (Codex).
        # ONE aggregate, not four (Codex). These counts explain each other on the
        # page: the banner renders `duplicate_count`, and the UI derives
        # "duplicates from an earlier run" as duplicate_count - same_run_count.
        # Read under separate READ COMMITTED snapshots, a finalize committing
        # between two of them could return a same_run_count larger than the
        # duplicate_count taken moments earlier, and the UI would render a negative
        # number. One statement, one snapshot, and the arithmetic cannot go
        # inconsistent no matter what commits alongside it.
        #
        # new_count is deliberately NOT tax-capped, matching workers/tasks.py's
        # billable_count exactly — it must track jobs.record_count, which is what the
        # list, the email and the webhook all report, not `total`.
        #
        # A 'superseded' row is left out of every count here. It held the claim on
        # this run without ever being delivered, and a LATER run took the claim and
        # delivered the lead (transfer_undelivered_claims). From this run's page it is
        # neither new nor "already delivered", and counting it as a duplicate would
        # name a source run newer than this one. It only becomes actionable here if a
        # backfill fills its address after the handover, which is exactly when a
        # count would start telling the reader something false.
        counts_row = (await db.execute(
            select(
                func.count().label("total_scraped"),
                func.count().filter(Result.is_duplicate.is_(True)).label("duplicates"),
                func.count().filter(Result.is_duplicate.is_(False)).label("new_leads"),
                func.count()
                .filter(
                    Result.is_duplicate.is_(True),
                    Result.duplicate_reason == "same_run",
                )
                .label("same_run"),
                # The tab number. Same predicate as the already_delivered list's base
                # query before view filters, INCLUDING the tax cap that the list applies
                # and new_leads (a billing mirror) deliberately does not.
                func.count()
                .filter(already_delivered_condition(), tax_cap_condition(today))
                .label("already_delivered"),
                # Skip-trace state of exactly those rows (AlreadyDeliveredContacts). A lead
                # already delivered can still be looked up later, and the tab says so.
                # Every bucket is counted from its own predicate and they are disjoint;
                # `unknown` is the only remainder, so a status this code does not know is
                # never reported as "not looked up" (2e).
                *(
                    func.count()
                    .filter(already_delivered_condition(), tax_cap_condition(today), condition)
                    .label(f"delivered_{bucket}")
                    for bucket, condition in _CONTACT_BUCKETS
                ),
                # Of the answered ones, those copied from an earlier answer (no lookup bought).
                func.count()
                .filter(already_delivered_condition(), tax_cap_condition(today),
                        Result.skip_trace_status.in_(("hit", "miss")),
                        Result.skip_trace_source == "reused")
                .label("delivered_reused"),
            ).where(
                Result.job_id == job_id,
                Result.user_id == current_user.id,
                # shown, not actionable: the already-delivered numbers count what the
                # list shows. new_leads (a billing mirror) is non-duplicates, where the
                # two are the same rule.
                shown_condition(),
                func.coalesce(Result.duplicate_reason, "") != "superseded",
            )
        )).one()
        total_scraped = counts_row.total_scraped
        duplicate_count = counts_row.duplicates
        new_count = counts_row.new_leads
        same_run_duplicate_count = counts_row.same_run
        already_delivered_count = counts_row.already_delivered
        # The no_address tab number: the list's own predicate before view filters,
        # tax cap included like already_delivered_count. Its own statement because
        # counts_row is scoped to actionable rows, which this set never is (Codex P1).
        # The three lists list nothing until the run delivered (N-03 above), so their tab
        # numbers say nothing either (a strict row is stamped while saving, before the run
        # decides it; Codex 2c): until then they are 0 and the query is not run at all.
        no_address_count = not_qualified_count = late_delivered_count = 0
        if _run_delivered(job):
            no_address_count, not_qualified_count, late_delivered_count = (await db.execute(
                select(
                    func.count().filter(list_condition("no_address")),
                    func.count().filter(list_condition("not_qualified")),
                    # Late leads on the New list NOW (the frontend moves exactly these from New
                    # back to Held when it compares the lists with the run's frozen counts;
                    # Codex C2 P2), with an object stamp only: a JSON null is not SQL NULL and
                    # must not count.
                    func.count().filter(
                        list_condition("new"), shown_condition(),
                        func.json_typeof(Result.enrichment_data.op("->")(LATE_DELIVERY_KEY))
                        == "object"),
                ).where(
                    Result.job_id == job_id,
                    Result.user_id == current_user.id,
                    tax_cap_condition(today),
                )
            )).one()
        delivered_buckets = {
            bucket: getattr(counts_row, f"delivered_{bucket}") for bucket, _ in _CONTACT_BUCKETS
        }
        already_delivered_contacts = AlreadyDeliveredContacts(
            **delivered_buckets,
            unknown=already_delivered_count - sum(delivered_buckets.values()),
            reused=counts_row.delivered_reused,
        )

        # ── Where this job's duplicates came from (migration 089) ───────────────
        # Read off results.duplicate_source_* — stamped by the worker at the moment
        # each row was classified. NOT a live join against delivered_records: that
        # table is worker-only (bridgeleads_app holds no privilege on it and
        # provision_rls_roles.sql hard-fails if it ever does), its claims are
        # released and re-claimed so a read-time join answers "who holds this now"
        # rather than "who held it then", and 82% of its production rows already
        # point at a purged job.
        #
        # Scoped to the SAME actionable predicate as duplicate_count above, so the
        # groups sum to the number the banner renders instead of disagreeing with it.
        # Rows stamped before 089 have a NULL source and land in `unattributed`.
        dup_source_rows = await db.execute(
            select(
                Result.duplicate_source_job_id,
                func.max(Result.duplicate_source_at).label("run_at"),
                func.count().label("n"),
            )
            .where(
                Result.job_id == job_id,
                Result.user_id == current_user.id,
                Result.is_duplicate.is_(True),
                shown_condition(),
                # The same buckets as the counts above: only prior deliveries.
                func.coalesce(Result.duplicate_reason, "prior_run") == "prior_run",
            )
            .group_by(Result.duplicate_source_job_id)
            .order_by(func.count().desc())
        )
        grouped = dup_source_rows.all()
        unattributed_duplicate_count = sum(
            g.n for g in grouped if g.duplicate_source_job_id is None
        )
        named = [g for g in grouped if g.duplicate_source_job_id is not None]

        # A source job may have been purged. Confirm each still exists, still belongs
        # to this user, and actually FINISHED before offering a link to it. The id is
        # stamped without a foreign key on purpose, so a dangling pointer is expected
        # rather than exceptional. The `done` check is separate and load-bearing: a
        # claim is written BEFORE its job completes, so a run that crashed after
        # claiming (and then released those claims) must never be presented as the
        # run that delivered these leads.
        #
        # One batched query, not one per group: the group count is bounded by this
        # user's prior runs of this scraper, which is small but not fixed, and an
        # unbounded per-group round trip on a read path is how a results page starts
        # timing out for the heaviest accounts.
        linkable: set[str] = set()
        if named:
            avail = await db.execute(
                select(Job.id).where(
                    Job.id.in_([g.duplicate_source_job_id for g in named]),
                    Job.user_id == current_user.id,
                    Job.status == "done",
                )
            )
            linkable = {str(j) for j in avail.scalars().all()}

        duplicate_sources = [
            DuplicateSource(
                job_id=g.duplicate_source_job_id,
                run_at=g.run_at,
                duplicate_count=g.n,
                job_available=str(g.duplicate_source_job_id) in linkable,
            )
            for g in named
        ]


        # When results are empty (all duplicates or no new leads), find
        # the most recent previous job for the same county/record_type
        # that has actual Result rows, so the user can navigate there.
        # Searches across ALL scraper configs for the same county+type,
        # not just the same config_id.
        previous_job_id = None
        previous_job_run_at = None
        # Skip the empty-scrape "previous job" suggestion when ANY view filter is
        # active: total==0 then means "no rows matched the filter", NOT "the job
        # scraped nothing", and the prior job wasn't checked against the same filter
        # so suggesting it would be misleading (Codex).
        if (
            total == 0
            # Only the new-leads view explains an empty page this way. An empty
            # already-delivered view just means this run re-found nothing old.
            and category == "new"
            and config
            and not tax_conditions
            and not dialer_ready
            # owner-location filters were missed here (Codex): with one active, total==0
            # means "nothing matched the filter", so pointing at a previous job — which
            # was never checked against that filter — is just as misleading as it is for
            # the tax/dialer filters this already guards.
            and not build_owner_conditions(absentee, out_of_state)
        ):
            # Find all config IDs for same county/state/record_type
            sibling_configs = await db.execute(
                select(ScraperConfig.id).where(
                    func.lower(ScraperConfig.county) == config.county.lower(),
                    func.upper(ScraperConfig.state) == config.state.upper(),
                    ScraperConfig.record_type == config.record_type,
                    ScraperConfig.user_id == current_user.id,
                )
            )
            sibling_ids = list(sibling_configs.scalars().all())

            if sibling_ids:
                # Find most recent done job across all sibling configs
                # that has at least 1 non-duplicate Result row
                from sqlalchemy import exists
                prev_result = await db.execute(
                    select(Job.id, Job.created_at)
                    .where(
                        Job.scraper_config_id.in_(sibling_ids),
                        Job.user_id == current_user.id,
                        Job.id != job_id,
                        Job.status == "done",
                        # The link is labelled "View previous results". Without this
                        # bound it ordered by created_at DESC across ALL sibling
                        # jobs, so opening an OLD all-duplicate run linked to the
                        # NEWEST run — in production, a run two months LATER that
                        # delivered none of the leads being explained. The page
                        # asserted "you already received these" and then offered a
                        # link that appeared to disprove it, which is how a correct
                        # duplicate classification was reported as a cross-tenant
                        # leak (2026-09-08). Previous means previous.
                        Job.created_at < job.created_at,
                        exists(
                            select(Result.id).where(
                                Result.job_id == Job.id,
                                Result.user_id == current_user.id,
                                Result.is_duplicate.is_(False),
                                # Only a prior job with VISIBLE leads is worth linking
                                # to — same standing rules as the list (Codex).
                                tax_cap_condition(today),
                                actionable_condition(),
                            )
                        ),
                    )
                    .order_by(Job.created_at.desc())
                    .limit(1)
                )
                prev_row = prev_result.first()
                if prev_row:
                    previous_job_id = prev_row.id
                    # Dated so the banner can name the run instead of saying
                    # only "previous", which is what left the reader with no
                    # way to check the claim.
                    previous_job_run_at = prev_row.created_at

        # NTS Tier 1: show the Auction Date / Default Owed columns for EVERY
        # pre_foreclosure job (user pref: consistent columns across scrapes — the cells
        # read '—' where a lead has no matched trustee sale, rather than the whole columns
        # vanishing on a job that happened to match zero). trustee_sale (Auction Leads) is
        # sourced FROM the NTS cache, so every row has auction data — the record type IS
        # the rule for both; other types keep the row probe (defensive — nothing else
        # populates auction today). Job-wide, not page-scoped, so the columns don't
        # flicker by page when matches are sparse (Codex).
        if config is not None and config.record_type in ("pre_foreclosure", "trustee_sale"):
            has_auction_data = True
        else:
            auction_probe = await db.execute(
                select(Result.id)
                .where(
                    Result.job_id == job_id,
                    Result.user_id == current_user.id,
                    Result.auction_date.isnot(None),
                    not_privacy_suppressed_condition(),
                )
                .limit(1)
            )
            has_auction_data = auction_probe.scalar_one_or_none() is not None

        # Why those columns look the way they do. Only meaningful for pre_foreclosure:
        # trustee_sale rows are sourced FROM the notice cache so they always carry a sale
        # date, and no other record type has auction data at all. Computed from each
        # lead's own recording date rather than a stored marker, so a run that predates
        # the missing-reason stamping still reports correctly.
        auction_coverage = None
        if config is not None and config.record_type == "pre_foreclosure":
            pub_cutoff = today - timedelta(days=AUCTION_PUBLICATION_LAG_DAYS)
            cov = (await db.execute(
                select(
                    func.count().filter(Result.auction_date.isnot(None)).label("matched"),
                    func.count().filter(
                        Result.auction_date.is_(None),
                        Result.date_recorded_parsed.isnot(None),
                        Result.date_recorded_parsed > pub_cutoff,
                    ).label("awaiting"),
                    func.count().filter(
                        Result.auction_date.is_(None),
                        or_(
                            Result.date_recorded_parsed.is_(None),
                            Result.date_recorded_parsed <= pub_cutoff,
                        ),
                    ).label("no_notice"),
                ).where(Result.job_id == job_id, Result.user_id == current_user.id,
                        not_privacy_suppressed_condition())
            )).first()
            auction_coverage = AuctionCoverage(
                matched=cov.matched or 0,
                awaiting_publication=cov.awaiting or 0,
                no_notice_found=cov.no_notice or 0,
            )

        # The run-count breakdown: the worker's done-time snapshot, else the same
        # partition read now (one aggregate, scoped by job AND user on this RLS session).
        # Only for a finished run: before `done`, records_found is written ahead of the
        # filter and the saves, so rows still on their way would read as "not saved".
        # A REJECTED stored snapshot shows nothing: never the live partition in its place.
        breakdown, rejected = _snapshot_breakdown(job)
        breakdown_basis = "snapshot" if breakdown is not None else None
        if breakdown is None and not rejected and job.status == "done":
            live, _why = live_breakdown(
                await read_partition_async(db, job_id, current_user.id),
                status=job.status,
                records_found=job.records_found,
                retry_count=job.retry_count,
            )
            if live is not None:
                breakdown, breakdown_basis = RunBreakdown(**customer_view(live)), "live"

        return ResultsPage(
            job_id=job_id, total=total, page=page, page_size=page_size,
            items=items, enriched_count=enriched_count, enriching=enriching,
            total_scraped=total_scraped, duplicate_count=duplicate_count,
            new_count=new_count,
            date_range_mode=date_range_mode,
            previous_job_id=previous_job_id,
            previous_job_run_at=previous_job_run_at,
            duplicate_sources=duplicate_sources,
            unattributed_duplicate_count=unattributed_duplicate_count,
            same_run_duplicate_count=same_run_duplicate_count,
            already_delivered_count=already_delivered_count,
            no_address_count=no_address_count,
            not_qualified_count=not_qualified_count,
            late_delivered_count=late_delivered_count,
            already_delivered_contacts=already_delivered_contacts,
            has_auction_data=has_auction_data,
            auction_coverage=auction_coverage,
            breakdown=breakdown,
            breakdown_basis=breakdown_basis,
        )


_REASON_CODES = frozenset(get_args(QualificationReason))


def _shown_reasons(row: Result) -> list[str]:
    """Why a lead under a qualification policy is not delivered. For a row this run held, the reasons the
    hold step froze with the mark (#547): why it WAS held, even after a later sweep or
    run changed the row. State stays live, so a row completed since reads "qualified"
    with the reasons it was held for. Live reasons instead when there is no usable
    record: held before #547, another policy's, or empty after dropping unknown codes
    (Codex). Only known codes are echoed, so a malformed record can never fail the page."""
    ed = row.enrichment_data
    hold = ed.get(HOLD_KEY) if isinstance(ed, dict) and ed.get(DELIVERY_EXCLUDED_KEY) == NOT_QUALIFIED else None
    # Only a record frozen under the row's own policy (any of lead_qualification.POLICIES).
    policy = policy_of(ed)
    if policy is not None and isinstance(hold, dict) and hold.get("policy") == policy:
        frozen = hold.get("reasons")
        known = [r for r in frozen if isinstance(r, str) and r in _REASON_CODES] if isinstance(frozen, list) else []
        if known:
            return known
    return qualification_reasons(row)


# src/workers/cv_late_delivery.py LATE_KEY (not imported: that module registers a Celery
# task). tests/test_cv_late_delivery_api.py pins the two equal.
LATE_DELIVERY_KEY = "late_delivery"


def _delivered_late_at(enrichment_data: Any) -> datetime | None:
    """When late delivery delivered this row, from its stamp; None when absent or malformed."""
    late = enrichment_data.get(LATE_DELIVERY_KEY) if isinstance(enrichment_data, dict) else None
    at = late.get("delivered_at") if isinstance(late, dict) else None
    if not isinstance(at, str):
        return None
    try:
        parsed = datetime.fromisoformat(at)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


# What an already-delivered copy may show from its original, in display order.
_ORIGINAL_FIELDS = ("party_name", "parcel_id", "property_address", "mailing_address")


def _blank(value: str | None) -> bool:
    return value is None or not value.strip() or value.strip() == ADDRESS_PLACEHOLDER


async def _attach_delivery_provenance(
    db: AsyncSession, user_id: str, items: list[ResultRow], today,
    *, fill_from_original: bool = False,
) -> None:
    """Say, per already-delivered row on THIS page, what can be checked about it.

    At most three batched queries for the whole page, never one per row:
      1. which source runs still exist, belong to this account and finished. A
         source id is stamped with no foreign key, so a purged run is expected;
         `done` matters because a claim is written before its run completes.
      2. the page rows' dedup keys (not part of ResultRow), only if any run is left.
      3. which of those runs still LIST the same property as a new lead (same key,
         not a duplicate, actionable, inside the tax cap), i.e. the original the
         user can actually open and see.
    Both are scoped to `user_id` explicitly as well as by RLS, so a source id that
    somehow named another account's run reads as unavailable and never confirms
    that run exists.

    fill_from_original (the already-delivered list): a duplicate copy is never
    enriched, so it reads blank where the lead it repeats was named. Each blank field
    in _ORIGINAL_FIELDS is shown from that visible original, never over a value the
    copy has, and only on the response: the row and its CSV are untouched. One
    original per (run, key), the lowest id, so fields never mix across rows.
    """
    source_ids = {r.duplicate_source_job_id for r in items if r.duplicate_source_job_id}
    available: set[str] = set()
    if source_ids:
        found = await db.execute(
            select(Job.id).where(
                Job.id.in_(source_ids),
                Job.user_id == user_id,
                Job.status == "done",
            )
        )
        available = {str(j) for j in found.scalars().all()}

    hashes: dict[str, str | None] = {}
    visible: set[tuple[str, str]] = set()
    original_rows: dict[tuple[str, str], Any] = {}
    if available:
        # dedup_hash is not on ResultRow (an internal key), so read it for the
        # page's ids in the same round trip as the originals it is matched against.
        page_hashes = await db.execute(
            select(Result.id, Result.dedup_hash).where(
                Result.id.in_([r.id for r in items]),
                Result.user_id == user_id,
            )
        )
        hashes = {str(row.id): row.dedup_hash for row in page_hashes}
        wanted = {h for h in hashes.values() if h}
        if wanted:
            originals = await db.execute(
                select(Result.job_id, Result.dedup_hash,
                       *(getattr(Result, f) for f in _ORIGINAL_FIELDS)).where(
                    Result.user_id == user_id,
                    Result.job_id.in_(available),
                    Result.dedup_hash.in_(wanted),
                    Result.is_duplicate.is_(False),
                    actionable_condition(),
                    tax_cap_condition(today),
                ).order_by(Result.id)
            )
            for o in originals:
                # The first (lowest id) original per run and key wins.
                original_rows.setdefault((str(o.job_id), o.dedup_hash), o)
            visible = set(original_rows)

    for r in items:
        src = r.duplicate_source_job_id
        r.duplicate_source_available = src in available if src else False
        r.duplicate_original_visible = bool(
            src and src in available and (src, hashes.get(r.id)) in visible
        )
        if fill_from_original and r.duplicate_original_visible:
            original = original_rows[(src, hashes.get(r.id))]
            filled = [f for f in _ORIGINAL_FIELDS
                      if _blank(getattr(r, f)) and not _blank(getattr(original, f))]
            for f in filled:
                setattr(r, f, getattr(original, f))
            r.filled_from_original = filled or None
        # Echo a run id only when this account can open it. A purged run's id is
        # useless to the page, and an id that ever named another account's run
        # (0 in production, 2026-09-17) must not be handed back at all. The claim
        # date stays: it is this row's own history.
        if not r.duplicate_source_available:
            r.duplicate_source_job_id = None


# ─── Contact lookups: the quote (Phase 1b-1c) ────────────────────────────────
#
# Contract: tasks/todo-lookup-contacts.md, "FINAL 1b-1c contract and build list".
# Spends nothing and writes no database row: it plans the tab with the shared
# planner, reads the pause state, and stores ONE Redis key the confirm (1b-2) reads.

_QUOTE_TTL_SECONDS = 600
# Every Redis call here is bounded end to end: the socket timeouts stop a thread,
# and the await is bounded again in case the pool itself stalls.
_LOOKUP_REDIS_SOCKET_TIMEOUT_S = 0.5
_LOOKUP_REDIS_CALL_BOUND_S = 1.0
_lookup_redis_client: _sync_redis.Redis | None = None


def _lookup_redis() -> _sync_redis.Redis:
    """A SYNC client, called only through `_bounded`. `read_pause_state` calls
    `hmget` synchronously, so the API's async clients cannot be handed to it."""
    global _lookup_redis_client
    if _lookup_redis_client is None:
        _lookup_redis_client = _sync_redis.from_url(
            settings.REDIS_URL, **settings.redis_kwargs(),
            socket_timeout=_LOOKUP_REDIS_SOCKET_TIMEOUT_S,
            socket_connect_timeout=_LOOKUP_REDIS_SOCKET_TIMEOUT_S,
        )
    return _lookup_redis_client


async def _bounded(fn, *args, **kwargs):
    return await asyncio.wait_for(
        run_in_threadpool(functools.partial(fn, *args, **kwargs)),
        _LOOKUP_REDIS_CALL_BOUND_S,
    )


def _quote_key(user_id: str, job_id: str, category: str) -> str:
    """ONE live quote per tab: a new quote replaces the previous one."""
    return f"bridgeleads:contact_lookup:quote:v2:{user_id}:{job_id}:{category}"


def _canonical_job_id(job_id: str) -> str:
    """The path id as a canonical UUID, so the quote and its confirm agree on the quote
    key, the replay match and every cast; a malformed one is 404, never a 500 (2d r5/r6)."""
    try:
        return str(uuid.UUID(job_id))
    except ValueError:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail="Job not found") from None


def _lookups_unavailable() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail={
            "code": "contact_lookups_unavailable",
            "message": "Contact lookups are unavailable right now. Nothing was charged; "
                       "please try again in a few minutes.",
        },
    )


@router.post(
    "/{job_id}/contact-lookups/quote",
    response_model=ContactLookupQuote,
    responses={
        **RUN_START_402_RESPONSES,
        503: {"model": ContactLookupUnavailableResponse,
              "description": "Lookups are switched off or a dependency is unreachable."},
    },
)
async def quote_contact_lookups(
    job_id: str,
    body: ContactLookupQuoteRequest,
    current_user: CurrentUser,
    request: Request,
    db: AsyncSession = Depends(get_rls_db),
) -> ContactLookupQuote:
    """Quote a "look up contacts" action for one results tab. Non-binding."""
    now = datetime.now(UTC)
    today = now.date()  # one clock for every query below
    # The limiter's own async client has no socket timeout: bound it, so a stalled
    # Redis refuses here instead of hanging the request (consult r4, R5).
    try:
        await asyncio.wait_for(
            rate_limit(request, zone="lookup_quote", identifier=current_user.id),
            _LOOKUP_REDIS_CALL_BOUND_S,
        )
    except TimeoutError:
        raise _lookups_unavailable() from None
    job_id = _canonical_job_id(job_id)

    job = (await db.execute(
        select(Job).where(Job.id == job_id, Job.user_id == current_user.id)
    )).scalar_one_or_none()
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
    if not _run_delivered(job):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "run_not_finished",
                "message": "This run has not finished, so there are no leads to look up yet.",
            },
        )

    plan = normalize_plan(current_user.plan)
    if plan not in SKIP_TRACE_ADDON_PLANS:
        raise_plan_features([skip_trace_violation(plan)])
    # A frozen or ended account may not start billable work. `over_limit` is the
    # RECORD allowance, and a lookup never counts as a record, so it does not refuse.
    eligibility = run_eligibility(current_user, now)
    if eligibility.code in ("frozen", "ended"):
        raise run_refusal_http(eligibility.code, eligibility.message, eligibility.resumes_at)
    if not settings.SKIP_TRACE_ENABLED or not settings.TRACERFY_API_TOKEN:
        raise _lookups_unavailable()
    # WHO MAY BUY is the claim's own rule (audit S3-03/S4-01), read here without the
    # claim's row lock: the quote is advisory, and the claim re-reads it locked. The
    # gates above already refused Starter, frozen and ended accounts; a free trial
    # is capped at its WHOLE lifetime allowance, since the credits it already used
    # sit in a worker-only table. The claim's room is the allowance minus those, so
    # this stays an upper bound (owner decision, 2026-09-28).
    from src.workers.skip_trace_claim import ACCESS_FULL, ACCESS_TRIAL, paid_lookup_access

    access = paid_lookup_access(current_user, now)
    if access not in (ACCESS_FULL, ACCESS_TRIAL):
        raise _lookups_unavailable()  # unreachable after the gates above; fail closed
    credit_cap = settings.SKIP_TRACE_TRIAL_CREDIT_ALLOWANCE if access == ACCESS_TRIAL else None

    # Redis BEFORE the scan: a quote nobody can store is never computed (R4).
    try:
        r = _lookup_redis()
        await _bounded(r.ping)
    except Exception:  # noqa: BLE001 - any Redis failure is the same 503
        raise _lookups_unavailable() from None

    # Imported HERE, after the cheap gates, not at module top: the planner imports
    # scraper modules (pierce_atip_owner -> base_scraper), and base_scraper imports
    # src.api, whose package __init__ imports this router. A module-level import
    # closed that loop, so any process that imported `src.scrapers` before `src.api`
    # (every ops script) died with a circular ImportError (#393). Pinned by
    # tests/test_import_cycles.py.
    from src.api.contact_lookup_planner import (
        ALREADY_ANSWERED,
        EXCLUDED_BUCKETS,
        IN_PROGRESS,
        PLANNER_VERSION,
        PREVIOUSLY_ATTEMPTED,
        count_remaining,
        plan_tab_window,
        policy_from_settings,
        status_buckets,
        tab_status_counts,
    )

    user_id = str(current_user.id)
    policy = policy_from_settings()
    buckets = status_buckets(await tab_status_counts(db, job_id, user_id, body.category, today))
    window = await plan_tab_window(db, job_id, user_id, body.category, today, policy,
                                   credit_cap=credit_cap)
    remaining = await count_remaining(db, job_id, user_id, body.category, today, window)
    truncated = window.stopped is not None and remaining > 0

    try:
        pause = await _bounded(read_pause_state, r, user_id, now)
    except Exception:  # noqa: BLE001 - the contract: unreadable is UNKNOWN
        pause = PauseState(PAUSE_UNKNOWN)

    unit_cents = unit_price_cents(plan)
    if unit_cents is None:  # every add-on plan has a price; never quote without one
        raise _lookups_unavailable()
    included = included_lookups_remaining(current_user, now)
    quote_id = secrets.token_urlsafe(32)
    expires_at = now + timedelta(seconds=_QUOTE_TTL_SECONDS)
    payload = {
        "v": 2,
        "quote_id": quote_id,
        "user_id": user_id,
        "job_id": job_id,
        "category": body.category,
        "quoted_ids": window.quoted_ids,
        "advanced_count": window.advanced_count,
        "quoted_credits": window.quoted_credits,
        "access": access,
        "trial_credit_allowance": credit_cap,
        "over_credit_cap": window.over_credit_cap,
        "counts": {**window.counts, **buckets},
        "examined": window.examined,
        "window_end": (None if window.window_end is None
                       else [window.window_end[0].isoformat(), window.window_end[1]]),
        "stopped": window.stopped,
        "remaining": remaining,
        "planner_version": PLANNER_VERSION,
        "policy": {"pierce_cv_owner_skip_trace_enabled":
                   policy.pierce_cv_owner_skip_trace_enabled},
        "unit_price_cents": unit_cents,
        "currency": LOOKUP_CURRENCY,
        "pricing_version": LOOKUP_PRICING_VERSION,
        "included_remaining_at_quote": included,
        "created_at": now.isoformat(),
        "expires_at": expires_at.isoformat(),
    }
    try:
        await _bounded(r.set, _quote_key(user_id, job_id, body.category),
                       json.dumps(payload), ex=_QUOTE_TTL_SECONDS)
    except Exception:  # noqa: BLE001 - a quote nobody can confirm is never shown
        raise _lookups_unavailable() from None

    return ContactLookupQuote(
        quote_id=quote_id,
        expires_at=expires_at,
        category=body.category,
        max_new_lookups=len(window.quoted_ids),
        advanced_count=window.advanced_count,
        examined=window.examined,
        truncated=truncated,
        truncated_reason=window.stopped if truncated else None,
        excluded=ContactLookupExcluded(**{b: window.counts[b] for b in EXCLUDED_BUCKETS}),
        already_answered=buckets[ALREADY_ANSWERED],
        in_progress=buckets[IN_PROGRESS],
        previously_attempted=buckets[PREVIOUSLY_ATTEMPTED],
        remaining=remaining,
        access=access,
        trial_credit_allowance=credit_cap,
        over_trial_allowance=window.over_credit_cap,
        included_lookups_remaining=included,
        unit_price_cents=unit_cents,
        currency=LOOKUP_CURRENCY,
        pause=ContactLookupPause(
            status=pause.status,
            normal_resume_at=pause.normal_resume_at,
            advanced_resume_at=pause.advanced_resume_at,
        ),
    )


# ─── Contact lookups: the confirm (Phase 1b-2d) ──────────────────────────────
#
# Contract: tasks/todo-lookup-contacts.md, "## Phase 1b-2d — the confirm endpoint" as
# amended by AO1-AO5. The switch that makes contact lookup purchasable, and it buys
# nothing itself: it commits a durable `dispatching` action with one `quoted` row per
# lead the quote offered, then publishes the worker (`lookup_contacts`, 2b), which
# claims them through the one claim path. A lost publish is re-driven by the
# reconciler (2c, P3); an action nobody starts expires at its 30-minute deadline.

# A broker stall must hold neither the event loop nor the request threads (AO3): a
# publish runs on its own two threads, behind a slot it takes WITHOUT waiting. With
# both busy it is skipped, and the reconciler publishes the action instead.
_PUBLISH_BOUND_S = 3.0
_publish_slots = threading.BoundedSemaphore(2)
_publish_pool = concurrent.futures.ThreadPoolExecutor(
    max_workers=2, thread_name_prefix="contact-lookup-publish",
)

# Delete the tab's quote only if it is still the one just confirmed: a newer quote
# written in between belongs to the customer's next action.
_DELETE_IF_SAME_QUOTE = """
local v = redis.call('GET', KEYS[1])
if v and cjson.decode(v)['quote_id'] == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""


_PG_INT_MAX = 2_147_483_647  # contact_lookup_actions.unit_price_cents is INTEGER
_QUOTE_STOPS = (None, "cap", "credit_cap", "scan_limit")  # the planner's window.stopped


def _is_count(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and v >= 0


_SNAPSHOT_MAX_DEPTH = 16  # a real snapshot nests 3 deep (counts, policy, window_end)


def _nested_deeper_than(value, limit: int) -> bool:
    stack = [(value, 1)]
    while stack:
        v, depth = stack.pop()
        if depth > limit:
            return True
        if isinstance(v, dict):
            stack.extend((x, depth + 1) for x in v.values())
        elif isinstance(v, list):
            stack.extend((x, depth + 1) for x in v)
    return False


def _snapshot_json(snapshot: dict) -> str | None:
    """The snapshot as JSON PostgreSQL's jsonb accepts, else None (reviews r3, r4): no
    non-finite number (NaN, Infinity, or an overflowing literal such as 1e9999), no NUL
    escape, and valid UTF-8 (a lone surrogate), any of which fails as a 500 after the
    gates."""
    if _nested_deeper_than(snapshot, _SNAPSHOT_MAX_DEPTH):  # jsonb has a stack limit (r5)
        return None
    try:
        snap = json.dumps(snapshot, allow_nan=False, ensure_ascii=False)
        snap.encode("utf-8")
    except ValueError:  # UnicodeEncodeError is a ValueError
        return None
    return None if "\\u0000" in snap else snap


def _valid_quote_payload(quote: dict):
    """(expires_at, unique quoted ids, truncated) when the stored quote is complete and
    well-formed, else None. A corrupt payload is refused as unsupported, never a 500
    (2d reviews r1, r2)."""
    try:
        expires_at = datetime.fromisoformat(quote["expires_at"])
        if expires_at.tzinfo is None:
            return None
        raw_ids = quote["quoted_ids"]
        if not isinstance(raw_ids, list):
            return None
        ids = list(dict.fromkeys(str(uuid.UUID(str(i))) for i in raw_ids))
        price, cur, pv = (quote["unit_price_cents"], quote["currency"],
                          quote["pricing_version"])
        stopped, remaining = quote["stopped"], quote["remaining"]
    except (KeyError, TypeError, ValueError, AttributeError):
        return None
    if not (_is_count(price) and 0 < price <= _PG_INT_MAX
            and isinstance(cur, str) and len(cur) == 3
            and isinstance(pv, str) and 0 < len(pv) <= 32
            and (cur + pv).isprintable()  # no NUL / control byte, no lone surrogate
            and stopped in _QUOTE_STOPS and _is_count(remaining)):
        return None
    return expires_at, ids, stopped is not None and remaining > 0


def _confirm_refusal(status_code: int, code: str, message: str) -> HTTPException:
    return HTTPException(status_code=status_code, detail={"code": code, "message": message})


def _quote_expired() -> HTTPException:
    return _confirm_refusal(
        status.HTTP_410_GONE, "quote_expired",
        "This quote has expired or was replaced by a newer one. Nothing was charged; "
        "please get a new quote.",
    )


async def _action_for_quote(db: AsyncSession, quote_id: str, user_id: str):
    """The action a quote already became, for THIS account only."""
    return (await db.execute(
        text("SELECT id::text AS id, job_id::text AS job_id, category, status, "
             "       quoted_count, truncated "
             "FROM contact_lookup_actions "
             "WHERE quote_id = :q AND user_id = CAST(:u AS uuid)"),
        {"q": quote_id, "u": user_id},
    )).first()


def _replayed(row, job_id: str, category: str) -> ContactLookupAction:
    """A confirm already made answers with its action, whatever changed since (AO1)."""
    if row.job_id != job_id or row.category != category:
        raise _confirm_refusal(
            status.HTTP_409_CONFLICT, "quote_mismatch",
            "This quote was confirmed for a different results tab.",
        )
    return ContactLookupAction(action_id=row.id, status=row.status,
                               quoted_count=row.quoted_count, truncated=row.truncated)


def _publish_blocking(task, action_id: str) -> None:
    try:
        # retry=False: kombu's publish-retry loop would hold this thread (AO3).
        task.apply_async(args=[action_id], retry=False)
    finally:
        _publish_slots.release()


async def _publish_contact_lookup(task, action_id: str) -> bool:
    """True when the worker's message was handed to the broker. Never raises."""
    if not _publish_slots.acquire(blocking=False):
        _logger.warning("contact lookup %s: publish skipped (broker busy); the "
                        "reconciler will publish it", action_id)
        return False
    try:
        future = _publish_pool.submit(_publish_blocking, task, action_id)
    except Exception:  # noqa: BLE001 - the action is committed; P3 re-drives it
        _publish_slots.release()
        _logger.warning("contact lookup %s: publish not started", action_id, exc_info=True)
        return False
    try:
        await asyncio.wait_for(asyncio.wrap_future(future), _PUBLISH_BOUND_S)
        return True
    except Exception:  # noqa: BLE001 - incl. the timeout; the thread frees its slot
        _logger.warning("contact lookup %s: publish failed; the reconciler will "
                        "publish it", action_id, exc_info=True)
        return False


@router.post(
    "/{job_id}/contact-lookups",
    response_model=ContactLookupAction,
    status_code=status.HTTP_202_ACCEPTED,
    responses={
        **RUN_START_402_RESPONSES,
        404: {"description": "No such run for this account."},
        429: {"description": "Too many writes: 30 per minute per account."},
        409: {"model": ContactLookupConfirmErrorResponse,
              "description": "The quote is stale, empty, unsupported or for another tab, "
                             "or the run has not finished."},
        410: {"model": ContactLookupConfirmErrorResponse,
              "description": "The quote expired or was replaced. Nothing was charged."},
        503: {"model": ContactLookupUnavailableResponse,
              "description": "Lookups are switched off or a dependency is unreachable. "
                             "A database outage answers with the service-wide body "
                             "instead, {detail, ref} with Retry-After; retrying is "
                             "safe (a confirmed quote replays its action)."},
    },
)
async def confirm_contact_lookups(
    job_id: str,
    body: ContactLookupConfirmRequest,
    current_user: CurrentUser,
    request: Request,
    db: AsyncSession = Depends(get_rls_db),
) -> ContactLookupAction:
    """Buy the lookups a quote offered. Idempotent: the same quote returns the same
    action. Accepted (202): the lookups are queued by a worker shortly after."""
    now = datetime.now(UTC)
    # The `writes` zone (V7/W4), 30/min. A Redis failure falls back to the
    # per-process limiter; only a stalled limiter call is refused here (AO4).
    try:
        await asyncio.wait_for(
            rate_limit(request, zone="writes", identifier=current_user.id),
            _LOOKUP_REDIS_CALL_BOUND_S,
        )
    except TimeoutError:
        raise _lookups_unavailable() from None
    job_id = _canonical_job_id(job_id)  # the casts, the quote key, the replay match (r5)

    job = (await db.execute(
        select(Job).where(Job.id == job_id, Job.user_id == current_user.id)
    )).scalar_one_or_none()
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
    if not _run_delivered(job):
        raise _confirm_refusal(
            status.HTTP_409_CONFLICT, "run_not_finished",
            "This run has not finished, so there are no leads to look up yet.",
        )
    user_id = str(current_user.id)

    # A replay first, before anything that can change after a purchase (AO1).
    existing = await _action_for_quote(db, body.quote_id, user_id)
    if existing is not None:
        return _replayed(existing, job_id, body.category)

    # The same gates as the quote, now that this would create something.
    plan = normalize_plan(current_user.plan)
    if plan not in SKIP_TRACE_ADDON_PLANS:
        raise_plan_features([skip_trace_violation(plan)])
    eligibility = run_eligibility(current_user, now)
    if eligibility.code in ("frozen", "ended"):
        raise run_refusal_http(eligibility.code, eligibility.message, eligibility.resumes_at)
    if not settings.SKIP_TRACE_ENABLED or not settings.TRACERFY_API_TOKEN:
        raise _lookups_unavailable()
    from src.workers.skip_trace_claim import ACCESS_FULL, ACCESS_TRIAL, paid_lookup_access

    if paid_lookup_access(current_user, now) not in (ACCESS_FULL, ACCESS_TRIAL):
        raise _lookups_unavailable()  # fail closed; the claim re-checks it locked

    key = _quote_key(user_id, job_id, body.category)
    try:
        r = _lookup_redis()
        raw = await _bounded(r.get, key)
    except Exception:  # noqa: BLE001 - any Redis failure is the same 503
        raise _lookups_unavailable() from None
    async def bought_or_expired():
        # A concurrent confirm of this quote (a double click) may have bought it since the
        # replay check above, and removed it or let a newer quote replace it: answer with
        # that purchase, not "expired".
        winner = await _action_for_quote(db, body.quote_id, user_id)
        if winner is not None:
            return _replayed(winner, job_id, body.category)
        raise _quote_expired()

    if raw is None:
        return await bought_or_expired()
    try:
        quote = json.loads(raw)
    except (ValueError, RecursionError):  # unreadable, or nested past Python's stack
        quote = {}
    if not isinstance(quote, dict):  # valid JSON, but not a quote object
        quote = {}
    if quote.get("v") != 2:
        raise _confirm_refusal(status.HTTP_409_CONFLICT, "quote_unsupported",
                               "This quote cannot be confirmed. Please get a new quote.")
    if (quote.get("quote_id") != body.quote_id or quote.get("user_id") != user_id
            or quote.get("job_id") != job_id or quote.get("category") != body.category):
        return await bought_or_expired()  # superseded by a newer quote of this tab
    valid = _valid_quote_payload(quote)
    if valid is None:
        raise _confirm_refusal(status.HTTP_409_CONFLICT, "quote_unsupported",
                               "This quote cannot be confirmed. Please get a new quote.")
    expires_at, ids, truncated = valid
    if expires_at <= now:
        return await bought_or_expired()
    if not ids:
        raise _confirm_refusal(status.HTTP_409_CONFLICT, "nothing_to_look_up",
                               "This quote offered no leads to look up.")

    action_id = str(uuid.uuid4())
    snapshot = {  # what the quote showed, frozen with the action (V6)
        k: quote.get(k) for k in (
            "counts", "examined", "stopped", "remaining", "window_end", "policy",
            "access", "trial_credit_allowance", "over_credit_cap", "planner_version",
            "advanced_count", "quoted_credits", "included_remaining_at_quote",
            "expires_at")
    }
    snapshot["quote_created_at"] = quote.get("created_at")
    snap = _snapshot_json(snapshot)
    if snap is None:
        raise _confirm_refusal(status.HTTP_409_CONFLICT, "quote_unsupported",
                               "This quote cannot be confirmed. Please get a new quote.")
    params = {"a": action_id, "u": user_id, "j": job_id}
    try:
        # ONE transaction, in the tenant session, so the 101 guards bind: a
        # `dispatching` action, its `quoted` rows, and the one initial event.
        await db.execute(
            text("INSERT INTO contact_lookup_actions (id, user_id, job_id, category, "
                 "  quote_id, status, unit_price_cents, currency, pricing_version, "
                 "  quoted_count, truncated, quote_snapshot) "
                 "VALUES (CAST(:a AS uuid), CAST(:u AS uuid), CAST(:j AS uuid), :c, :q, "
                 "  'dispatching', :price, :cur, :pv, :n, :t, CAST(:snap AS jsonb))"),
            {**params, "c": body.category, "q": body.quote_id,
             "price": quote.get("unit_price_cents"), "cur": quote.get("currency"),
             "pv": quote.get("pricing_version"), "n": len(ids), "t": truncated,
             "snap": snap},
        )
        # The quoted set is PROVEN against this tenant's run (V1): every quoted id
        # must still be one of this account's leads in this run, or nothing is bought.
        inserted = (await db.execute(
            text("INSERT INTO contact_lookup_action_results (id, action_id, user_id, "
                 "  result_id, disposition) "
                 "SELECT gen_random_uuid(), CAST(:a AS uuid), CAST(:u AS uuid), r.id, "
                 "       'quoted' "
                 "FROM results r "
                 "WHERE r.id = ANY(CAST(:ids AS uuid[])) "
                 "  AND r.user_id = CAST(:u AS uuid) AND r.job_id = CAST(:j AS uuid)"),
            {**params, "ids": ids},
        )).rowcount
        if inserted != len(ids):
            await db.rollback()
            raise _confirm_refusal(
                status.HTTP_409_CONFLICT, "quote_stale",
                "Some leads in this quote are no longer available. Nothing was charged; "
                "please get a new quote.",
            )
        await db.execute(
            text("INSERT INTO contact_lookup_action_events (id, action_id, user_id, "
                 "  to_status) "
                 "VALUES (gen_random_uuid(), CAST(:a AS uuid), CAST(:u AS uuid), "
                 "  'dispatching')"),
            params,
        )
        await db.commit()
    except IntegrityError as exc:
        # Only the one-action-per-quote constraint means "confirmed concurrently";
        # anything else is a real error (AO5).
        fields = _integrity_error_fields(exc)
        if fields.get("sqlstate") != "23505" or "uq_contact_lookup_actions_quote" not in (
            fields.get("constraint_name") or ""
        ):
            raise
        await db.rollback()
        winner = await _action_for_quote(db, body.quote_id, user_id)
        if winner is None:
            raise
        return _replayed(winner, job_id, body.category)

    # Committed: the purchase is durable. Nothing below may fail the request.
    try:
        await _bounded(r.eval, _DELETE_IF_SAME_QUOTE, 1, key, body.quote_id)
    except Exception:  # noqa: BLE001 - the key expires; a replay is answered from the DB
        _logger.warning("contact lookup %s: quote key not cleared", action_id)

    try:
        from src.workers.contact_lookup_action import lookup_contacts

        published = await _publish_contact_lookup(lookup_contacts, action_id)
    except Exception:  # noqa: BLE001 - committed; the reconciler publishes it
        _logger.warning("contact lookup %s: publish not attempted", action_id, exc_info=True)
        published = False
    if published:
        try:
            # Zero rows is success: the worker already started it (AO2). The guard
            # allows exactly this stamp, once, while the action is dispatching.
            await db.execute(
                text("UPDATE contact_lookup_actions SET dispatched_at = now() "
                     "WHERE id = CAST(:a AS uuid) AND user_id = CAST(:u AS uuid) "
                     "  AND status = 'dispatching' AND dispatched_at IS NULL"),
                params,
            )
            await db.commit()
        except Exception:  # noqa: BLE001 - only the publish clock; P3 tolerates NULL
            _logger.warning("contact lookup %s: dispatched_at not stamped", action_id,
                            exc_info=True)
            try:
                await db.rollback()
            except Exception:  # noqa: BLE001 - a dead connection; the purchase is committed
                _logger.warning("contact lookup %s: rollback after the stamp failed",
                                action_id, exc_info=True)

    # `user_id`, never `current_user.id`: a rollback above (a failed stamp) expires the
    # ORM user, and reading it would lazy-load on an async session (MissingGreenlet),
    # turning a committed purchase into a 500.
    audit_log(request, "contact_lookup_confirmed", user_id,
              f"action_id={action_id} quoted_count={len(ids)}")
    return ContactLookupAction(action_id=action_id, status="dispatching",
                               quoted_count=len(ids), truncated=truncated)



# ─── Contact lookups: the status (Phase 1b-2e) ───────────────────────────────
#
# Contract: tasks/todo-lookup-contacts.md, "## Phase 1b-2e — the status endpoint" as
# amended by AP1-AP4, AQ1-AQ3 and AR1. Reads only. What a confirmed action has bought,
# derived from its verdict rows (the action's own counters are a cache that goes stale
# by design), in the customer's vocabulary, never the ledger's. No gate a purchase can
# outlive (a plan, a frozen account, the switch): a buyer always sees what they bought.

# Every ledger verdict in exactly ONE customer bucket (AP4). `found` and `not_found`
# hold exactly the reconciler's billable verdicts (`_BILLABLE_VERDICTS`; a test pins it).
_OUTCOME_BUCKET = {
    "quoted": "pending",
    "newly_queued": "in_progress",
    "answered_hit": "found",
    "answered_miss": "not_found",
    "unmatched_billable": "not_found",
    "unmatched_unbilled": "not_found_no_charge",
    "reused": "reused_no_charge",
    "already_answered": "already_answered",
    "in_progress_elsewhere": "already_in_progress",
    "ineligible": "not_eligible",
    "excluded_no_address": "not_eligible",
    "excluded_placeholder_address": "not_eligible",
    "excluded_settled_code_violation": "not_eligible",
    "excluded_atip_policy": "not_eligible",
    "excluded_not_traceable": "not_eligible",
    "abandoned": "not_looked_up",
    "errored_unsubmitted": "not_looked_up",
    "released": "not_looked_up",
}
_BILLABLE_BUCKETS = ("found", "not_found")

# The raw `status_reason` the worker and the reconciler write (some of it internal, e.g.
# `claim_unenforced`) in the customer's words (Design 6). Only KNOWN values map; anything
# else, a new claimed flag included, is `other` and never a 500 (AR1).
_CUSTOMER_REASON = {
    "kill_switch": "lookups_switched_off",
    "claim_lock_busy": "retrying",
    "claim_unenforced": "retrying",
    "worker_error": "retrying",
    "lease_expired": "retrying",
    "plan_not_eligible": "plan_not_eligible",
    "access_starter": "plan_not_eligible",
    "access_frozen": "account_inactive",
    "access_ended": "account_inactive",
    "job_not_delivered": "run_unavailable",
    "quoted_set_mismatch": "leads_changed",
    "deadline": "not_started_in_time",
    "pending_row_missing": "under_review",
    "result_state_unexpected": "under_review",
    "billing_decision_unknown": "under_review",
    "provider_reconciliation_required": "under_review",
}
_LIST_LIMIT = 20


class UnmappedDispositionError(RuntimeError):
    """A verdict with no customer bucket. Never guessed into one, since a guess could say
    "no charge" for a billed lookup: it surfaces as the house 500 with a ref (AP4)."""


def _customer_reason(raw: str | None) -> str | None:
    return None if raw is None else _CUSTOMER_REASON.get(raw, "other")


def _outcomes(counts: dict) -> ContactLookupOutcomes:
    """The verdict counts in buckets, every bucket present (AP1)."""
    buckets = dict.fromkeys(ContactLookupOutcomes.model_fields, 0)
    for disposition, n in counts.items():
        bucket = _OUTCOME_BUCKET.get(disposition)
        if bucket is None:
            raise UnmappedDispositionError(f"no customer bucket for {disposition!r}")
        buckets[bucket] += int(n)
    return ContactLookupOutcomes(**buckets)


def _lookup_not_found() -> HTTPException:
    return HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                         detail="Contact lookup not found")


def _canonical_lookup_id(value: str) -> str:
    """A status-route path id as a canonical UUID. Malformed is the route's ONE 404
    body, never "Job not found" and never a DataError 500 (2e review r1)."""
    try:
        return str(uuid.UUID(value))
    except ValueError:
        raise _lookup_not_found() from None


async def _lookup_read_rate_limit(request: Request, user_id) -> None:
    """The `lookup_read` bucket, shared by the list and the status and by nothing else, so
    the page's polling and its results table never spend each other's budget (follow-up
    C). A stalled limiter call PROCEEDS: the zone fails open on a Redis error, a read buys
    nothing, and a polling page must not flap to 503 on a slow limiter (consult Q1)."""
    try:
        await asyncio.wait_for(
            rate_limit(request, zone="lookup_read", identifier=user_id),
            _LOOKUP_REDIS_CALL_BOUND_S,
        )
    except TimeoutError:
        _logger.warning("contact lookup read: rate limiter stalled; proceeding")


async def _lookup_pause(user_id: str) -> ContactLookupPause:
    """The quote's pause read: bounded, and anything unreadable is `unknown`."""
    try:
        pause = await _bounded(read_pause_state, _lookup_redis(), user_id, datetime.now(UTC))
    except Exception:  # noqa: BLE001 - the contract: unreadable is UNKNOWN, never a 503
        pause = PauseState(PAUSE_UNKNOWN)
    return ContactLookupPause(status=pause.status, normal_resume_at=pause.normal_resume_at,
                              advanced_resume_at=pause.advanced_resume_at)


# ONE statement, so the status and the verdict counts are one snapshot: two statements
# at READ COMMITTED could show `claimed` beside verdicts that have already settled.
_ACTION_STATUS_SQL = text(
    "SELECT a.category, a.status, a.status_reason, a.status_changed_at, a.quoted_count, "
    "       a.truncated, a.unit_price_cents, a.currency, a.created_at, a.started_at, "
    "       a.claimed_at, a.settled_at, "
    "       (SELECT COALESCE(jsonb_object_agg(d.disposition, d.n), '{}'::jsonb) "
    "          FROM (SELECT c.disposition, count(*) AS n "
    "                  FROM contact_lookup_action_results c "
    "                 WHERE c.action_id = a.id AND c.user_id = a.user_id "
    "                 GROUP BY c.disposition) d) AS outcomes "
    "FROM contact_lookup_actions a "
    "WHERE a.id = CAST(:a AS uuid) AND a.user_id = CAST(:u AS uuid) "
    "  AND a.job_id = CAST(:j AS uuid)"
).columns(outcomes=JSONB)


@router.get(
    "/{job_id}/contact-lookups",
    response_model=ContactLookupList,
    responses={
        404: {"description": "No such run for this account."},
        429: {"description": "Too many requests: the account's contact-lookup read budget, "
                             "60 per minute, shared with the status route."},
    },
)
async def list_contact_lookups(
    job_id: str,
    current_user: CurrentUser,
    request: Request,
    category: Literal["new", "already_delivered"] | None = Query(None),
    db: AsyncSession = Depends(get_rls_db),
) -> ContactLookupList:
    """A run's newest contact-lookup actions, so a reloaded page can find them again."""
    await _lookup_read_rate_limit(request, current_user.id)
    job_id = _canonical_job_id(job_id)
    user_id = str(current_user.id)
    # The run first: an empty list must not confirm or deny another account's run.
    owned = (await db.execute(
        select(Job.id).where(Job.id == job_id, Job.user_id == user_id)
    )).scalar_one_or_none()
    if owned is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
    where = "user_id = CAST(:u AS uuid) AND job_id = CAST(:j AS uuid)"
    params: dict = {"u": user_id, "j": job_id, "n": _LIST_LIMIT}
    if category is not None:
        where += " AND category = :c"
        params["c"] = category
    rows = (await db.execute(
        text("SELECT id::text AS id, category, status, status_reason, quoted_count, "  # noqa: S608 - literals only
             f"       truncated, created_at, settled_at FROM contact_lookup_actions WHERE {where} "
             "ORDER BY created_at DESC, id DESC LIMIT :n"),
        params,
    )).all()
    return ContactLookupList(actions=[
        ContactLookupSummary(
            action_id=r.id, category=r.category, status=r.status,
            reason=_customer_reason(r.status_reason), quoted_count=r.quoted_count,
            truncated=r.truncated, created_at=r.created_at, settled_at=r.settled_at,
        )
        for r in rows
    ])


@router.get(
    "/{job_id}/contact-lookups/{action_id}",
    response_model=ContactLookupStatus,
    responses={
        404: {"description": "No such contact lookup on this run for this account."},
        429: {"description": "Too many requests: the account's contact-lookup read budget, "
                             "60 per minute, shared with the list route. Poll every 5 "
                             "seconds or slower."},
    },
)
async def get_contact_lookup(
    job_id: str,
    action_id: str,
    current_user: CurrentUser,
    request: Request,
    db: AsyncSession = Depends(get_rls_db),
) -> ContactLookupStatus:
    """What a confirmed contact-lookup action has bought so far. Final once `status` is
    `settled`, `failed` or `expired`."""
    await _lookup_read_rate_limit(request, current_user.id)
    job_id = _canonical_lookup_id(job_id)
    action_id = _canonical_lookup_id(action_id)
    user_id = str(current_user.id)
    # One 404 for another account's action, another run's, and none at all.
    row = (await db.execute(
        _ACTION_STATUS_SQL, {"a": action_id, "u": user_id, "j": job_id}
    )).first()
    if row is None:
        raise _lookup_not_found()
    outcomes = _outcomes(row.outcomes)
    # Only while something can still wait on the daily limit (AP3).
    waiting = row.status in ("dispatching", "running") or (
        row.status == "claimed" and outcomes.in_progress > 0
    )
    return ContactLookupStatus(
        action_id=action_id,
        category=row.category,
        status=row.status,
        reason=_customer_reason(row.status_reason),
        quoted_count=row.quoted_count,
        truncated=row.truncated,
        outcomes=outcomes,
        billable=sum(getattr(outcomes, b) for b in _BILLABLE_BUCKETS),
        unit_price_cents=row.unit_price_cents,
        currency=row.currency,
        created_at=row.created_at,
        started_at=row.started_at,
        claimed_at=row.claimed_at,
        settled_at=row.settled_at,
        status_changed_at=row.status_changed_at,
        pause=await _lookup_pause(user_id) if waiting else None,
        as_of=datetime.now(UTC),
    )


@router.get("/{job_id}/logs")
async def stream_logs(
    job_id: str,
    request: Request,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> StreamingResponse:
    """SSE endpoint: replays existing logs then streams new ones via Redis Pub/Sub.

    A finished job replays and ends with ``{"type": "done"}``. A running job
    needs a stream lease (``src/api/sse_leases.py``); over the per-user cap the
    request is refused with 429 + Retry-After before any stream opens. A live
    stream ends with the job's terminal event, or ``{"type": "timeout"}`` after
    30 minutes or if its lease was reclaimed, after which the client reconnects.
    Nothing here affects the job itself: the worker never reads stream state.
    """
    # Canonical, so the ownership read cannot 500 and the subscription below is the
    # `job_logs:{id}` channel the worker publishes on.
    job_id = _canonical_job_id(job_id)
    # Starts are bounded before the ownership read, live or replayed; the lease store
    # separately bounds how many stay open.
    await rate_limit(request, zone="sse_start", identifier=current_user.id, bound=0.5)
    # Verify ownership
    result = await db.execute(
        select(Job).where(Job.id == job_id, Job.user_id == current_user.id)
    )
    job = result.scalar_one_or_none()
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")

    user_id = str(current_user.id)

    if job.status in _SSE_TERMINAL_STATUSES:
        # No lease bounds a replay, so the request budget does (audit #3 S3-09):
        # each call reads and ships every stored log line, a page at a time.
        await rate_limit(request, zone="general", identifier=current_user.id)
        # A finished job streams nothing live, so it takes no slot. The query
        # filters on user_id itself (C7, see _job_logs_select), so swapping
        # get_rls_db for get_db here would not read across tenants.
        # The first page is read here, so a database failure is still a clean error.
        first_page = await _stored_log_page(db, job_id, user_id, None)
        await db.commit()

        opened = time.monotonic()

        async def replay_only() -> AsyncGenerator[str, None]:
            async for line in _stored_log_lines(job_id, user_id, first_page=first_page):
                # However steadily a slow client reads, no longer than a live stream.
                left = opened + _SSE_MAX_DURATION_SECONDS - time.monotonic()
                response.extend(min(_REPLAY_STEP_SECONDS, left))
                yield line
            yield "data: {\"type\": \"done\"}\n\n"

        body = replay_only()
        response = ClosingStreamingResponse(
            body, on_close=body.aclose, seconds=_REPLAY_STEP_SECONDS,
            media_type="text/event-stream", headers=_SSE_HEADERS,
        )
        return response

    # End the read transaction before streaming. The async engine is NullPool,
    # so an open transaction pins a real Postgres connection "idle in
    # transaction" for the life of the stream, up to 30 minutes (measured
    # 2026-09-13). The stream does its own reads on short-lived sessions.
    await db.commit()

    leased_at = time.monotonic()
    try:
        async with asyncio.timeout(_SSE_ADMISSION_SECONDS):
            admission = await sse_leases.acquire(user_id)
    except (TimeoutError, _redis_exceptions.RedisError) as exc:
        # A slot granted but never seen here expires on its own.
        _logger.warning("sse admission unavailable job=%s: %s", job_id, type(exc).__name__)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Live logs are unavailable right now. The job is still running.",
            headers={"Retry-After": "5"},
        ) from None
    if not admission.admitted:
        _logger.info(
            "sse rejected user=%s job=%s active=%d cap=%d retry_after=%ds",
            user_id, job_id, admission.active, settings.SSE_MAX_STREAMS_PER_USER,
            admission.retry_after_seconds,
        )
        # A 429 before any stream opens, not a 200 carrying an error "log line":
        # the client can tell "live view unavailable" from job output. The job
        # itself is unaffected; only this view of it was refused.
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Live log stream limit reached for this account. The job is still running.",
            headers={"Retry-After": str(admission.retry_after_seconds)},
        )
    lease_id = admission.lease_id
    _logger.info("sse opened user=%s job=%s active=%d", user_id, job_id, admission.active)

    opened = time.monotonic()
    end_reason = "client_disconnect"  # or cut: the response's deadline passed

    async def event_stream() -> AsyncGenerator[str, None]:
        nonlocal end_reason
        next_renew = leased_at + sse_leases.LEASE_HEARTBEAT_SECONDS
        pubsub = None

        async def must_end() -> str | None:
            """Renew the lease when due. Why the stream must stop now, or None."""
            nonlocal next_renew
            now = time.monotonic()
            if now - opened > _SSE_MAX_DURATION_SECONDS:
                return "max_duration"
            if now >= next_renew:
                next_renew = now + sse_leases.LEASE_HEARTBEAT_SECONDS
                if not await sse_leases.renew(user_id, lease_id):
                    # The slot was reclaimed (renewals stalled past the TTL).
                    # Holding the stream would exceed the cap; the client
                    # reconnects through admission instead.
                    return "lease_lost"
                response.extend(now + sse_leases.LEASE_HOLD_SECONDS - time.monotonic())
            return None

        try:
            pubsub = sse_leases.get_redis().pubsub()
            # Subscribe BEFORE reading stored lines. The worker commits a line
            # before publishing it (_publish_log), so every line is either in
            # this read or published after the subscription. A line in both
            # carries the same id and is dropped by the client.
            await pubsub.subscribe(f"job_logs:{job_id}")
            if await pubsub.get_message(timeout=5) is None:  # Redis's confirmation
                end_reason = "not_subscribed"
                yield _SSE_TIMEOUT_EVENT
                return
            async for line in _stored_log_lines(job_id, user_id):
                if stop := await must_end():
                    end_reason = stop
                    yield _SSE_TIMEOUT_EVENT
                    return
                yield line

            next_status_check = opened  # first pass: catch a job that ended before we subscribed
            ended, ends_at = None, math.inf  # the job's final status, once the check finds it
            next_keepalive = opened + _SSE_KEEPALIVE_SECONDS
            while True:
                if stop := await must_end():
                    end_reason = stop
                    yield _SSE_TIMEOUT_EVENT
                    break
                now = time.monotonic()
                if now >= next_status_check:
                    # Cancellation and some recovery paths terminalize a job
                    # without publishing an event; without this the stream would
                    # hold its slot for the full 30 minutes.
                    next_status_check = now + _SSE_STATUS_CHECK_SECONDS
                    current = await _stream_job_status(job_id, user_id)
                    if current is None:
                        end_reason = "job_terminal"
                        break
                    if current in _SSE_TERMINAL_STATUSES and ended is None:
                        # Lines may still wait unread in the subscription, or come yet.
                        ended = current
                        ends_at = time.monotonic() + _SSE_END_GRACE_SECONDS

                if now >= next_keepalive:
                    next_keepalive = now + _SSE_KEEPALIVE_SECONDS
                    # A comment, not an event: no client sees a log line for it.
                    yield ": keepalive\n\n"

                # The keepalive deadline joins the others rather than replacing
                # them: lease renewal and the terminal-status check must keep
                # their own cadence, and the 30-minute expiry is still enforced
                # at the top of the loop, so a quiet stream cannot outlive it.
                wait = max(
                    0.0,
                    min(next_renew, next_status_check, next_keepalive, ends_at) - time.monotonic(),
                )
                if ended:
                    wait = max(wait, 0.05)  # never skip a message that is already here
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=wait)
                if message is None and time.monotonic() >= ends_at:
                    end_reason = "job_terminal"
                    yield f"data: {{\"type\": \"{ended}\"}}\n\n"
                    break
                if message and message.get("type") == "message":
                    yield f"data: {message['data']}\n\n"
                    try:
                        data = json.loads(message["data"])
                    except (json.JSONDecodeError, TypeError):
                        continue
                    if isinstance(data, dict) and data.get("type") in _SSE_TERMINAL_STATUSES:
                        end_reason = "job_terminal"
                        break
        except Exception:
            end_reason = "error"
            _logger.exception("sse stream error user=%s job=%s", user_id, job_id)
            raise
        finally:
            if pubsub is not None:
                await sse_leases.close_pubsub(pubsub, job_id)

    body = event_stream()

    async def close_stream() -> None:
        # Run by the response, not the generator: one that never started has no
        # `finally`. Both cleanups are shielded and time-bounded: on client disconnect
        # this task is cancelled, and an unshielded await here is cancelled too (that is
        # how the old counter leaked). The lease expires even if its release fails.
        try:
            await body.aclose()
        finally:
            await sse_leases.release(user_id, lease_id)
            _logger.info(
                "sse closed user=%s job=%s reason=%s lifetime=%.1fs",
                user_id, job_id, end_reason, time.monotonic() - opened,
            )

    response = ClosingStreamingResponse(
        body, on_close=close_stream,
        seconds=leased_at + sse_leases.LEASE_HOLD_SECONDS - time.monotonic(),
        media_type="text/event-stream", headers=_SSE_HEADERS,
    )
    return response


def _job_logs_select(job_id: str, user_id: str):
    """A job's stored log lines, oldest first, tenant-filtered.

    C7 (full-SaaS review): JobLog has no user_id column, so the query joins
    through Job with an explicit user_id filter. The caller's ownership check
    already proves the job is theirs; this keeps the tenant boundary at the
    ORM layer even if a caller ever runs it on a session without RLS.
    """
    return (
        select(JobLog)
        .join(Job, JobLog.job_id == Job.id)
        .where(JobLog.job_id == job_id, Job.user_id == user_id)
        .order_by(JobLog.created_at.asc(), JobLog.id.asc())
    )


def _sse_log_line(log: JobLog) -> str:
    return f"data: {LogLine.model_validate(log).model_dump_json()}\n\n"


def _stream_session(user_id: str) -> AsyncSession:
    """A short-lived RLS-bound session for work inside a live stream.

    The request's own session is committed before streaming begins, and
    reusing it would reopen a transaction held for the stream's lifetime.
    The binding is the one get_rls_db applies, re-applied per transaction by
    the after_begin listener; queries still filter on user_id explicitly.
    """
    session = db_session.AsyncSessionLocal()
    session.sync_session.info["rls_user_id"] = user_id
    return session


async def _stream_job_status(job_id: str, user_id: str) -> str | None:
    """Current status of the streamed job."""
    async with _stream_session(user_id) as session:
        result = await session.execute(
            select(Job.status).where(Job.id == job_id, Job.user_id == user_id)
        )
        return result.scalar_one_or_none()


async def _stored_log_page(session: AsyncSession, job_id: str, user_id: str, after: tuple | None) -> list[tuple]:
    """The next _LOG_PAGE_ROWS stored lines past `after`, each (SSE event, its position).

    shortcut: job_logs is indexed on job_id alone, so each page sorts the job's lines
    again; add (job_id, created_at, id) if one job ever stores hundreds of thousands.
    """
    query = _job_logs_select(job_id, user_id).limit(_LOG_PAGE_ROWS)
    if after is not None:
        query = query.where(tuple_(JobLog.created_at, JobLog.id) > after)
    return [(_sse_log_line(log), (log.created_at, log.id))
            for log in (await session.execute(query)).scalars()]


async def _stored_log_lines(
    job_id: str, user_id: str, *, first_page: list[tuple] | None = None,
) -> AsyncGenerator[str, None]:
    """Every stored line, oldest first, holding one page and no connection while a line
    is sent."""
    page, after = first_page, None
    while True:
        if page is None:
            async with _stream_session(user_id) as session:
                page = await _stored_log_page(session, job_id, user_id, after)
        for line, _ in page:
            yield line
        if len(page) < _LOG_PAGE_ROWS:
            return
        page, after = None, page[-1][1]


# ─── Export URL (presigned R2 download) ──────────────────────────────────────

@router.get("/{job_id}/export-url", tags=["jobs"])
async def get_export_url(
    job_id: str,
    request: Request,
    response: Response,
    user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
    # Phase 4: carry the tax view-filters through so the in-app export flow
    # (export-url -> download) produces a CSV that matches the filtered view,
    # rather than silently downloading the unfiltered set (Codex).
    min_amount: float | None = Query(None, ge=0, le=100_000_000),
    max_amount: float | None = Query(None, ge=0, le=100_000_000),
    # Bounded (Codex security): an unbounded months value produces an
    # out-of-int4 bill_year comparison bound -> Postgres "integer out of range"
    # error / log churn. 1200 months = 100y, safely above any real delinquency.
    min_months: int | None = Query(None, ge=0, le=1200),
    max_months: int | None = Query(None, ge=0, le=1200),
    dialer_ready: bool = Query(False),  # Phase 5: carry dialer filter through too
    absentee: bool | None = Query(None),       # Tier 0 (057): owner-location filters
    out_of_state: bool | None = Query(None),
    # Which Results view the file is for (see results_category). Carried through
    # like the view filters: the token stays bound to this user and this job.
    category: ResultsCategory = Query(DEFAULT_RESULTS_CATEGORY),
) -> dict:
    """Return a short-lived download URL for the job's CSV export.

    Generates a single-use token (60s) scoped to this job + user.
    The token is safe to put in a URL — it's not the full JWT.
    """
    with no_store_errors():
        # A bearer download capability in the body: a cached copy could replay it.
        response.headers["Cache-Control"] = "no-store"
        await rate_limit(request, zone="export", identifier=user.id)  # audit #3 S3-09
        job_id = _canonical_job_id(job_id)  # the token below carries the canonical id
        result = await db.execute(
            select(Job).where(Job.id == job_id, Job.user_id == user.id)
        )
        job = result.scalar_one_or_none()
        if not job:
            raise HTTPException(status_code=404, detail="Job not found")
        if not _run_delivered(job):
            raise _undelivered_run_409()
        if not job.export_key:
            raise HTTPException(status_code=404, detail="No export available yet")

        # Generate a short-lived download token (60 seconds, scoped to
        # this job). H6 (full-SaaS review): include aud/iss/jti claims
        # alongside the existing sub/job_id/purpose/exp so (a) tokens
        # minted for a different purpose cannot be reused as downloads,
        # (b) the token can be distinguished from full session JWTs
        # during verification, and (c) a jti lets us blacklist a
        # download link in the rare case we need to revoke one before
        # its 60s TTL expires.
        # Shared mint helper (also used by worker delivery). Claims: sub/job_id/
        # purpose/aud/iss/jti/iat/exp. iat lets the logout-all revocation check
        # compare the token's age against the user's most recent /auth/logout-all.
        from src.api.download_tokens import mint_download_token
        download_token = mint_download_token(
            str(user.id), job_id, ttl_seconds=60, cg=user.credential_generation
        )

        # Append any active tax filters so the download matches the filtered view.
        from urllib.parse import urlencode
        query: dict = {"token": download_token}
        for key, val in (
            ("min_amount", min_amount),
            ("max_amount", max_amount),
            ("min_months", min_months),
            ("max_months", max_months),
        ):
            if val is not None:
                query[key] = val
        if dialer_ready:
            query["dialer_ready"] = "true"
        # Owner-location filters carry through too (lowercase bools for the query string).
        if absentee is not None:
            query["absentee"] = "true" if absentee else "false"
        if out_of_state is not None:
            query["out_of_state"] = "true" if out_of_state else "false"
        if category != DEFAULT_RESULTS_CATEGORY:
            query["category"] = category
        return {"url": f"/jobs/{job_id}/download?{urlencode(query)}"}


async def _user_from_download_token(
    token: str, job_id: str, db: AsyncSession, request: Request,
) -> User:
    """Resolve the owner of a ``purpose=download`` token, or refuse.

    Strict decode against the download audience only, so a session JWT (audience
    ``bridgeleads-api``) never authenticates through the query string. Honors
    both revocation paths a download token can have: its own jti, and the
    owner's logout-all. Redis being unreachable is a 503, never a pass: without
    it the token cannot be proven unrevoked.
    """
    import jwt as jose_jwt
    from jwt.exceptions import InvalidTokenError as JWTError

    from src.api.middleware.auth_hardening import TokenBlacklist, revocation_unavailable_503

    try:
        payload = jose_jwt.decode(
            token,
            settings.SECRET_KEY,
            algorithms=["HS256"],
            audience="bridgeleads-download",
            issuer="bridgeleads",
            options={"require": ["exp", "aud", "iss"]},
        )
    except JWTError:
        raise HTTPException(status_code=401, detail="Invalid or expired download link")

    user_id = payload.get("sub")
    if payload.get("purpose") != "download" or not user_id:
        raise HTTPException(status_code=401, detail="Invalid or expired download link")
    # `job_id` is canonical (the route canonicalizes it), so the claim is compared in its
    # canonical form too: a link minted with another spelling of the same run still opens.
    # A missing, non-string or unparseable claim is the same 403, never a 500 (AX4).
    claim = payload.get("job_id")
    try:
        claim_id = str(uuid.UUID(claim)) if isinstance(claim, str) else None
    except ValueError:
        claim_id = None
    if claim_id != job_id:
        raise HTTPException(status_code=403, detail="Token not valid for this job")

    from src.api.auth import token_generation

    # Every link carries the owner's credential generation and is judged by it
    # alone; a link without one (minted before links carried it) would rest on
    # cross-host clock order, so it is refused: the owner downloads again (Codex).
    try:
        if "cg" not in payload:
            raise ValueError("no generation")
        link_cg = token_generation(payload)
    except ValueError:
        raise HTTPException(status_code=401, detail="Token revoked")
    try:
        jti = payload.get("jti", "")
        if jti and await TokenBlacklist.is_blacklisted(jti):
            raise HTTPException(status_code=401, detail="Token revoked")
    except _redis_exceptions.RedisError:
        raise revocation_unavailable_503()

    # The owner's per-minute budget, before the first SQL (R1a), as for a bearer.
    from src.api.auth import charge_account, remember_revoked
    await charge_account(request, user_id)

    # is_active (audit 2026-09-25, D-1): an emailed link lives 48h, and a
    # deactivated account must not keep downloading through one.
    # deletion_state: belt to the logout-all cutoff a deletion request already raised,
    # so no emailed link keeps working for an account scheduled for deletion.
    user = (
        await db.execute(select(User).where(
            User.id == user_id, User.is_active, User.deletion_state.is_(None)
        ))
    ).scalar_one_or_none()
    if user is None:
        raise HTTPException(status_code=401, detail="User not found")
    if link_cg != user.credential_generation:
        # Mark the link revoked, so its replays are refused before the owner's budget.
        await remember_revoked(payload)
        raise HTTPException(status_code=401, detail="Token revoked")
    return user


# One page for every failure, so it reveals no more than the uniform JSON error
# does; the status code is unchanged.
_DOWNLOAD_LINK_ERROR_HTML = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Download unavailable - BridgeLeads</title></head>
<body style="font-family: system-ui, sans-serif; max-width: 32rem; margin: 15vh auto; padding: 0 1rem; color: #1a1a1a">
<h1 style="font-size: 1.25rem">This download isn't available</h1>
<p>The link may have expired, or the export is no longer available. Go back to BridgeLeads and start the download again.</p>
<p><a href="{home}">Back to BridgeLeads</a></p>
</body></html>"""


def _html_errors_for_download_links(route):
    """A ``?token=`` download is a browser NAVIGATION (the app's Download button
    and the emailed links), so a refusal is the page the user lands on: show a
    plain page with a way back instead of raw JSON. Bearer callers, and anything
    not asking for HTML, keep the JSON error."""

    @functools.wraps(route)
    async def wrapper(*args, **kwargs):
        try:
            return await route(*args, **kwargs)
        except HTTPException as exc:
            request = kwargs.get("request")
            accept = request.headers.get("accept", "") if request is not None else ""
            if kwargs.get("token") and "text/html" in accept:
                return HTMLResponse(
                    _DOWNLOAD_LINK_ERROR_HTML.replace("{home}", html.escape(settings.FRONTEND_URL)),
                    status_code=exc.status_code,
                    headers={**(exc.headers or {}), "Cache-Control": "no-store"},
                )
            raise

    return wrapper


@router.get("/{job_id}/download", tags=["jobs"])
@_html_errors_for_download_links
async def download_export(
    job_id: str,
    request: Request,
    token: str = Query(default=""),
    # Function scope: the pooled connection goes back before the first byte is sent, so a
    # slow client holds a temporary file, never a database connection.
    db: AsyncSession = Depends(get_db, scope="function"),
    # Phase 4: same tax view-filters as get_results so the export matches the
    # filtered view exactly. Optional; absent = full export (unchanged behavior).
    min_amount: float | None = Query(None, ge=0, le=100_000_000),
    max_amount: float | None = Query(None, ge=0, le=100_000_000),
    # Bounded (Codex security): an unbounded months value produces an
    # out-of-int4 bill_year comparison bound -> Postgres "integer out of range"
    # error / log churn. 1200 months = 100y, safely above any real delinquency.
    min_months: int | None = Query(None, ge=0, le=1200),
    max_months: int | None = Query(None, ge=0, le=1200),
    dialer_ready: bool = Query(False),
    absentee: bool | None = Query(None),       # Tier 0 (057): owner-location filters
    out_of_state: bool | None = Query(None),
    # new (default, the delivered file) or already_delivered (the rows an earlier
    # run of this account already delivered, for the Results view of the same name).
    category: ResultsCategory = Query(DEFAULT_RESULTS_CATEGORY),
):
    """Build and stream the lead CSV LIVE from the DB (not from R2).

    Uses the shared canonical builder (src/utils/lead_export.py), so this download
    is byte-for-byte the same dialer-ready format as the scheduled/emailed export.
    Reading live means skip-trace phone/email appear as soon as the dispatcher
    completes, even if the original scheduled export ran before skip-trace.

    Accepts a short-lived download token (from /export-url) OR an Authorization header.
    The download token is scoped to a specific job, expires in 60s, and is safe for URLs.
    """
    with no_store_errors():
        # Two ways in (audit #3, S3-07). ?token= carries ONLY a job-bound download token
        # (purpose=download, audience bridgeleads-download), minted by /export-url (60 s)
        # or by the worker for emailed links; a session JWT there is refused, since bearer
        # credentials do not belong in URLs, history or access logs. The Authorization
        # header goes through get_auth_context, the single decode point, so every
        # revocation it enforces (token blacklist, logout-all, the session family) applies
        # here too. This route used to re-implement the check, missed the session family,
        # and kept serving signed-out sessions.
        # The id is checked BEFORE either credential: a malformed one names no run, so it is the
        # same 404 with or without a token or a bearer, never a 401 / 403 / 500 (follow-up A, AW2).
        job_id = _canonical_job_id(job_id)
        if token:
            user = await _user_from_download_token(token, job_id, db, request)
        else:
            header = request.headers.get("authorization", "")
            scheme, _, credentials = header.partition(" ")
            if scheme.lower() != "bearer" or not credentials.strip():
                raise HTTPException(status_code=401, detail="Authentication required")
            ctx = await get_auth_context(
                HTTPAuthorizationCredentials(scheme="Bearer", credentials=credentials.strip()), db,
                request=request,
            )
            user = ctx.user

        await rate_limit(request, zone="export", identifier=user.id)  # audit #3 S3-09

        # Set RLS context BEFORE any tenant read so the Job/Result queries get the
        # RLS belt in addition to the explicit user_id filter. This route uses
        # get_db (not get_rls_db) because the user is resolved from a download
        # token rather than the standard dependency, so we set the context here.
        # Also store it on session.info so the after_begin listener (session.py)
        # re-applies the GUC if this path ever commits mid-request — consistent
        # with get_rls_db and forward-safe for the non-BYPASSRLS cutover role.
        db.sync_session.info["rls_user_id"] = str(user.id)
        await db.execute(
            text("SELECT set_config('app.current_user_id', :uid, true)"),
            {"uid": str(user.id)},
        )

        result = await db.execute(
            select(Job).where(Job.id == job_id, Job.user_id == user.id)
        )
        job = result.scalar_one_or_none()
        if not job:
            raise HTTPException(status_code=404, detail="Job not found")
        if not _run_delivered(job):
            raise _undelivered_run_409()
        if not job.export_key:
            raise HTTPException(status_code=404, detail="No export available yet")

        import io

        try:
            # RLS context already set above (before the Job ownership read).
            # Generate CSV directly from database results
            from datetime import UTC, datetime
            today = datetime.now(UTC).date()
            # Standing rules (match get_results + the worker exports), in file order:
            # unactionable rows, rows over the 18-month tax cap and the other category
            # are never in this file. None of these is a user "filter": they are
            # product rules, which is why the empty-result branch below probes for rows
            # using only the quarantine rules and asks nothing about them. Default
            # category: new leads only; a download bills nothing either way. The same
            # query builds the account data export's lead files.
            dl_query = download_rows_select(job_id, user.id, today, category)
            # Phase 4: apply the SAME tax view-filters as get_results so the export
            # matches the filtered view. Track whether a filter is active so an
            # empty filtered set returns a header-only CSV (a valid "no matches")
            # rather than the 404 used for a genuinely empty job.
            tax_conditions = build_tax_conditions(
                min_amount, max_amount, min_months, max_months, today
            )
            for cond in tax_conditions:
                dl_query = dl_query.where(cond)
            # Phase 5: dialer-ready filter (not known-DNC; matches get_results +
            # the push — strict IS-FALSE would hide skip-traced phones whose DNC is
            # NULL; the dialer scrubs DNC).
            if dialer_ready:
                for cond in dialer_ready_conditions(include_unknown_dnc=True):
                    dl_query = dl_query.where(cond)
            # Tier 0 (057): owner-location filters (match get_results).
            owner_conditions = build_owner_conditions(absentee, out_of_state)
            for cond in owner_conditions:
                dl_query = dl_query.where(cond)

            # Probe, don't load: the rows themselves are streamed below. One row
            # settles the empty-job / header-only rules and the activation signal.
            has_rows = (await db.execute(dl_query.limit(1))).first() is not None

            if not has_rows:
                # A genuinely empty job still 404s (existing contract). Everything else
                # gets a valid header-only CSV.
                #
                # Two ways to arrive here with rows in the DB:
                #  1. a USER filter matched nothing — "no matches", not an empty job;
                #  2. every deliverable row is a DUPLICATE. That is the whole shape of an
                #     all-duplicate run, and the completion email for such a job still
                #     links here — so 404ing it would hand the user a dead download for a
                #     job the product legitimately reports as "0 records" (Codex).
                # The probe therefore runs unconditionally and asks "did this job persist
                # any actionable, in-cap row at all", INDEPENDENT of the duplicate rule.
                exists_row = await db.execute(
                    select(Result.id)
                    .where(
                        Result.job_id == job_id,
                        Result.user_id == user.id,
                        # "Has rows" means the job persisted a row with a usable
                        # ADDRESS. Deliberately the address half only: every other rule
                        # here (duplicate, over-plan-quota, tax cap) says a row is not
                        # DELIVERABLE, which is precisely the header-only case — the job
                        # produced rows, none of them ship, and its completion email
                        # still links here. Using the full actionable_condition() would
                        # 404 an all-over-quota job the same way it used to 404 an
                        # all-duplicate one (Codex). Only a job with no addressable row
                        # at all is genuinely empty.
                        has_address_condition(),
                    )
                    .limit(1)
                )
                job_has_any = exists_row.scalar_one_or_none() is not None
                if not job_has_any:
                    raise HTTPException(status_code=404, detail="No records found for this job")

            # Streamed, not built in memory — includes skip trace fields (phone,
            # email) when available. The download always reads LIVE from the DB, so
            # phone/email appear as soon as the skip trace dispatcher completes,
            # even if the original export was uploaded before skip trace ran.
            # Canonical dialer-ready CSV via the shared builder — the SAME format the
            # scheduled/R2 export uses, so every export path produces an identical file
            # (no "use the in-app download for dialers" caveat). This reads LIVE DB rows,
            # so skip-trace phone/email appear as soon as the dispatcher completes.
            # Honor the user's output-field visibility for this job's config (blank
            # deselected hideable columns; identity/derived columns always present).
            # Loaded scoped to the owner (RLS belt + explicit user filter); legacy/empty
            # fields => show everything. Covers batch children too: each child is its OWN
            # ScraperConfig carrying the batch's `fields` (batches.py), and Job.scraper_
            # config_id is NOT NULL, so the guard's None branch is defensive only. (The
            # batch COMBINED export is a separate path — see batch_export.py.)
            # Lean per-record-type columns (each job, batch child or standalone, has one
            # ScraperConfig.record_type), the config's layout and the source context, all
            # from config_export_options. None scraper_config_id (defensive; Job.scraper_
            # config_id is NOT NULL) -> full superset.
            from src.utils.lead_export import config_export_options, write_lead_csv
            cfg = None
            if job.scraper_config_id:
                cfg = (await db.execute(
                    select(
                        ScraperConfig.fields, ScraperConfig.record_type, ScraperConfig.deliver,
                        ScraperConfig.county, ScraperConfig.state,
                    ).where(
                        ScraperConfig.id == job.scraper_config_id,
                        ScraperConfig.user_id == user.id,
                    )
                )).one_or_none()
            export_options = config_export_options(cfg)

            # The CSV is built from a server-side cursor in partitions, so the API never
            # holds the whole export in memory (an Agency job is unbounded), into a
            # temporary file that is sent once the database is done with. Any failure while
            # building is a clean error, never a 200 with a cut-off file. It stays on THIS
            # session and transaction: the RLS GUC above is transaction-local, and a cursor
            # survives the Supabase transaction pooler only inside one transaction.
            await db.execute(text("SET LOCAL statement_timeout = '120s'"))
            export_now = datetime.now(UTC)  # one "today" for every partition
            spool = DownloadSpool()

            def write_rows(rows, header: bool) -> None:
                buf = io.StringIO()
                write_lead_csv(rows, buf, write_header=header, now=export_now, **export_options)
                spool.write(buf.getvalue().encode("utf-8"))

            try:
                stream = await db.stream_scalars(
                    dl_query.execution_options(yield_per=_DOWNLOAD_STREAM_ROWS)
                )
                try:
                    header = True
                    async for partition in stream.partitions():
                        await run_in_threadpool(write_rows, partition, header)
                        header = False
                    if header:  # rows exist, none deliverable: a header-only file
                        await run_in_threadpool(write_rows, [], True)
                finally:
                    await stream.close()
                spool.file.seek(0)
            except BaseException:
                spool.close()
                raise

            # The two files must not be confused once they sit in a downloads folder.
            filename = (
                f"bridgeleads_{job_id[:8]}_already_delivered.csv"
                if category == "already_delivered"
                else f"bridgeleads_{job_id[:8]}.csv"
            )

            from starlette.background import BackgroundTask

            from src.api.download_tracking import mark_leads_downloaded

            return spooled_csv(
                spool, filename,
                # Activation signal, recorded AFTER the bytes go out. As a background
                # task it cannot turn a bookkeeping failure into a failed download,
                # and it cannot be reached by the `except Exception -> 500` below.
                # Only when the file carried leads: the header-only responses above
                # (all-duplicate, all-over-quota, a filter that matched nothing) are
                # a valid CSV but not leads in anyone's hands.
                background=(
                    BackgroundTask(mark_leads_downloaded, str(user.id))
                    if has_rows else None
                ),
            )
        except HTTPException:
            raise
        except Exception as exc:
            if is_database_lock_contention(exc) or is_database_unavailable(exc):
                raise  # the middleware's 503 with Retry-After, not a 500
            _logger.exception("Download error for job %s", job_id)
            raise HTTPException(status_code=500, detail="Download temporarily unavailable")
