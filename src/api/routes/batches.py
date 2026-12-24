"""Batch scrape routes (Piece 2): create a multi-county x multi-record-type batch.

A batch fans out into N ordinary scrapes (one child ScraperConfig per county x
record_type) under a parent ScraperBatch holding the shared
fields/enrichment/deliver. The batch owns delivery (one combined CSV) — child
delivery + schedule are SUPPRESSED. The BatchRun + child Jobs are created async
by the dispatch worker (system-written), so this route only persists the parent
+ children, then kicks off the fan-out.
"""
import hashlib
import json
import uuid
from datetime import UTC, datetime
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from fastapi.responses import StreamingResponse
from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.background import BackgroundTask

from src.api.auth import CurrentUser
from src.api.deps import get_rls_db
from src.api.download_spool import ClosingStreamingResponse, DownloadSpool
from src.api.download_tracking import mark_leads_downloaded
from src.api.entitlements import (
    Violation,
    current_batch_child_clause,
    disallowed_export_formats,
    enforce_entitlements,
    export_format_violation,
    overlap_allowed,
    overlap_violation,
    raise_plan_features,
    schedule_frequency_allowed,
    schedule_frequency_violation,
    skip_trace_violation,
)
from src.api.errors import no_store_errors, run_refusal_http
from src.api.lead_actionability import (
    actionable_condition,
    not_privacy_suppressed_condition,
    shown_condition,
)
from src.api.middleware import audit_log
from src.api.middleware.rate_limit import rate_limit
from src.api.results_category import already_delivered_condition
from src.api.routes.auth_helpers.registration import _integrity_error_fields
from src.api.schemas import (
    RUN_START_402_RESPONSES,
    BatchAttention,
    BatchChildSummary,
    BatchCreateRequest,
    BatchCreateResponse,
    BatchDeliveryCounts,
    BatchDetailResponse,
    BatchLeadRow,
    BatchLeadsPage,
    BatchQuality,
    BatchRunResponse,
    BatchSummaryResponse,
    IdempotencyKeyReusedResponse,
    PlainRefusalResponse,
    RequestValidationErrorResponse,
)
from src.api.task_publish import publish
from src.api.tax_filters import TAX_CAP_BIND, tax_cap_condition, tax_cap_min_year
from src.config.constants import (
    BATCH_HARD_CEILING,
    BATCH_MAX_COMBINATIONS,
    BATCH_PLANS,
    BUSINESS_FEATURES_PLANS,
    SKIP_TRACE_ADDON_PLANS,
    normalize_plan,
)
from src.db import CountyConnector
from src.db.models import BatchRun, Job, Result, ScraperBatch, ScraperConfig
from src.scrapers.probate import new_probate_config_tod_default
from src.utils.contact_decode import clean_phone_type, decode_array, decode_scalar
from src.utils.lead_export import HIDEABLE_OUTPUT_FIELDS, resolve_hidden_output_fields
from src.utils.lead_signals import auction_reference_date, derive_signals
from src.utils.located_parcel import located_parcel_id, located_parcel_match
from src.utils.logger import setup_logger
from src.utils.owner_pending import is_king_tax, owner_name_pending
from src.utils.source_dates import is_auction_date_fallback

_logger = setup_logger("api.batches")

router = APIRouter(prefix="/batches", tags=["batches"])


def _parse_user_date(value: str):
    """Parse a user-supplied date (ISO YYYY-MM-DD, or legacy MM/DD/YYYY) into a
    date. 422s on anything unparseable so a bad custom range fails at the boundary
    instead of silently falling back to the default window at scrape time."""
    for fmt in ("%Y-%m-%d", "%m/%d/%Y"):
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            continue
    raise HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        detail="Enter a valid date (YYYY-MM-DD).",
    )


def _resolve_batch_child_schedule(
    mode: str | None, raw_from: str | None, raw_to: str | None
) -> dict[str, str]:
    """Map the batch's date-range choice to the per-CHILD schedule dict.

    ONLY "custom" and "since_last_run" are explicit overrides; everything else
    (incl. the ScheduleConfig "rolling_90" default and the "recommended" sentinel)
    returns {} so _resolve_date_range keeps the per-record-type default
    (tax_delinquent ~18mo, others 90d). Never force a uniform 90d here — that would
    silently shrink tax-delinquent history on a mixed batch (Codex-reviewed).
    Raises HTTPException(422) on an incomplete or inverted custom range.
    """
    mode = (mode or "").strip().lower()
    if mode == "custom":
        rf, rt = (raw_from or "").strip(), (raw_to or "").strip()
        if not rf or not rt:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="A custom date range needs both a start and an end date.",
            )
        d_from, d_to = _parse_user_date(rf), _parse_user_date(rt)
        if d_from > d_to:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="The start date must be on or before the end date.",
            )
        # Store ISO — _resolve_date_range normalizes to MM/DD/YYYY at scrape time,
        # and each child's own max_date_range_days clamp still applies per job.
        return {
            "date_range_mode": "custom",
            "date_from": d_from.isoformat(),
            "date_to": d_to.isoformat(),
        }
    if mode == "since_last_run":
        return {"date_range_mode": "since_last_run"}
    return {}


# ScraperConfig.name is String(255). The derived child name can outgrow that even
# though BatchCreateRequest.name is capped at 120, because county is String(128).
_SCRAPER_NAME_MAX = 255


def _clean_display_name(raw: str | None) -> str:
    """Collapse whitespace and neutralize control characters in a user-typed name.

    Non-printables become spaces (never vanish) so "King\\nProbate" reads
    "King Probate" instead of "KingProbate". This matters beyond cosmetics:
    config.name reaches the lead-delivery email SUBJECT unescaped
    (src/workers/delivery.py — html.escape() guards only the HTML body), plus job
    log lines, in-app notifications and dialer/webhook metadata. Sanitizing at the
    point the name is minted fixes every one of those consumers at once.
    """
    if not raw:
        return ""
    return " ".join("".join(c if c.isprintable() else " " for c in raw).split())


def derive_batch_child_name(batch_name: str | None, county: str, record_type: str) -> str:
    """Display name for one batch child ScraperConfig.

    Children used to be named "{County} {record_type} (batch)", which threw away
    the batch name the user typed on the parent. Every batch covering the same
    county+record_type therefore minted identically named scrapers — 41% of
    production configs collided, leaving the dashboard's Scrapers table unable to
    tell rows apart even once it shows the name.

    A whitespace-only batch name counts as absent (BatchCreateRequest.name stays
    Optional for direct-API callers), which keeps the legacy "(batch)" shape for
    them. This is identifier UX, not a uniqueness guarantee — two batches may share
    a name, so the UI still routes by id and disambiguates equal names itself.
    """
    suffix = f"{county.title()} {record_type.replace('_', ' ').title()}"
    clean = _clean_display_name(batch_name)
    if not clean:
        return f"{suffix} (batch)"[:_SCRAPER_NAME_MAX]
    name = f"{clean} - {suffix}"
    if len(name) <= _SCRAPER_NAME_MAX:
        return name
    # Trim the batch-name prefix, never the suffix: the suffix is what says WHAT
    # this child scrapes, so it has to survive truncation intact.
    keep = _SCRAPER_NAME_MAX - len(suffix) - 3  # 3 = the " - " joiner
    if keep <= 0:
        return suffix[:_SCRAPER_NAME_MAX]
    return f"{clean[:keep].rstrip()} - {suffix}"


_BATCH_IDEMPOTENCY_INDEX = "uq_scraper_batches_user_idempotency_key"


def _request_fingerprint(body: BatchCreateRequest) -> str:
    """sha256 of the request without its key: a replay matches, another request
    reusing the key does not. Taken after validation (counties and record types are
    already sorted and deduped) and of the fields the client SENT only, because an
    omitted field is not the same request as its default sent explicitly: an omitted
    delivery_mode is coerced below Business, the explicit default is refused."""
    payload = body.model_dump(mode="json", exclude_unset=True, exclude={"idempotency_key"})
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


async def _keyed_batch_replay(
    db: AsyncSession, user_id: str, key: str, fingerprint: str
) -> BatchCreateResponse | None:
    """The batch this user already created with ``key``, as the response a replay
    returns; None when there is none. Owner-scoped on every read (RLS is the belt).

    The original comes back whatever happened since (its run finished, the plan or
    quota changed), because the request it answers was already accepted, and
    nothing is enqueued again: the batch's pending run is durable and the recovery
    sweep owns it. A different request under the same key is a client bug: 422.
    """
    batch = (await db.execute(
        select(ScraperBatch.id, ScraperBatch.request_fingerprint).where(
            ScraperBatch.user_id == user_id, ScraperBatch.idempotency_key == key
        )
    )).first()
    if batch is None:
        return None
    if batch.request_fingerprint != fingerprint:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "code": "idempotency_key_reused",
                "message": "This idempotency key was already used for a different batch request.",
            },
        )
    child_count = (await db.execute(
        select(func.count()).select_from(ScraperConfig).where(
            ScraperConfig.batch_id == batch.id, ScraperConfig.user_id == user_id
        )
    )).scalar_one()
    run_status = (await db.execute(
        select(BatchRun.status)
        .where(BatchRun.batch_id == batch.id, BatchRun.user_id == user_id)
        .order_by(BatchRun.created_at.desc())
        .limit(1)
    )).scalar_one_or_none()
    return BatchCreateResponse(
        batch_id=batch.id, child_count=child_count, status=run_status or "pending"
    )


@router.post(
    "",
    response_model=BatchCreateResponse,
    status_code=status.HTTP_201_CREATED,
    responses={
        **RUN_START_402_RESPONSES,
        422: {
            "model": (
                RequestValidationErrorResponse | IdempotencyKeyReusedResponse | PlainRefusalResponse
            ),
            "description": (
                "A malformed body (validation list); the idempotency key already used "
                "for a different batch request (`idempotency_key_reused`); or a sentence "
                "for a refused batch (size cap, delivery, unsupported counties)."
            ),
        },
    },
    description=(
        "Create a batch and start its first run. With `idempotency_key`, a repeat of "
        "the same request returns the batch it already created, with its current run "
        "status, and starts nothing; keys are scoped to the account for the life of "
        "the batch."
    ),
)
async def create_batch(
    body: BatchCreateRequest,
    request: Request,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> BatchCreateResponse:
    # Plain values, read before any rollback below expires the ORM user.
    user_id = str(current_user.id)
    key = body.idempotency_key
    fingerprint = _request_fingerprint(body) if key else ""
    # `writes`, not `general`: a create fans out into paid scrapes, so it must stay
    # throttled (per process) while Redis is down.
    try:
        await rate_limit(request, zone="writes", identifier=current_user.id)
    except HTTPException as exc:
        # The same request's twin may have committed: a 429 must not hide the
        # batch this key already has.
        if key and exc.status_code == status.HTTP_429_TOO_MANY_REQUESTS:
            replay = await _keyed_batch_replay(db, user_id, key, fingerprint)
            if replay is not None:
                audit_log(request, "batch_create_replayed", user_id, f"batch_id={replay.batch_id}")
                return replay
        raise
    # Idempotent replay (migration 187) BEFORE every gate (plan, size, quota,
    # connectors): a client retrying a create whose response was lost gets the
    # batch it already has, even if those changed since.
    if key:
        replay = await _keyed_batch_replay(db, user_id, key, fingerprint)
        if replay is not None:
            audit_log(request, "batch_create_replayed", user_id, f"batch_id={replay.batch_id}")
            return replay
    plan = normalize_plan(current_user.plan)

    # 1. Plan gate — batch is Pro+ (fans out into many paid scrapes).
    if plan not in BATCH_PLANS:
        raise HTTPException(
            status_code=status.HTTP_402_PAYMENT_REQUIRED,
            detail="Batch scrape requires a Pro plan or higher.",
        )

    # 2. Size cap (cost/DoS blast radius) — per-plan, with a hard ceiling.
    combos = len(body.counties) * len(body.record_types)
    cap = min(BATCH_MAX_COMBINATIONS.get(plan, 0), BATCH_HARD_CEILING)
    if combos > cap:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"This batch is {combos} scrapes; your plan allows up to {cap} per batch.",
        )

    # 3. Webhook / dialer delivery is NOT supported for batches: the finalizer only
    #    sends the combined-export email, and child configs are created with
    #    deliver={} so the dialer sweep never picks them up. Accepting these fields
    #    persisted dead config the user thought was active (Codex). Reject them up
    #    front with a clear message instead of silently dropping the delivery.
    # dialer_type alone defaults to "generic_webhook" (the dropdown default), so it
    # is NOT a "configured" signal — only an actual URL or PhoneBurner token is.
    if (
        body.deliver.webhook_url
        or body.deliver.dialer_webhook_url
        or body.deliver.phoneburner_access_token
    ):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=(
                "Webhook and dialer delivery aren't available for batch scrapes. "
                "Set them on an individual scraper instead. A batch delivers one "
                "combined CSV by email."
            ),
        )
    # 3b. Per-config plan gates: the SAME ones a single scrape runs, or a batch
    #     becomes the way around every one of them. Skip trace (a batch must not
    #     let a lower plan run paid lookups), export format, schedule frequency,
    #     and the overlaps-only delivery mode, which is the same overlap product
    #     the /segments routes serve and is sold on Business and Agency.
    _problems: list[Violation] = []
    # Two fields, one capability, two tiers: the enrichment toggle is Business and
    # above, the metered flag is Pro and above. Reported once either way, because
    # two sentences about skip tracing in one notice reads as a bug.
    _skip_trace_refused = (
        body.enrichment.skip_tracing and plan not in BUSINESS_FEATURES_PLANS
    ) or (body.skip_trace_enabled and plan not in SKIP_TRACE_ADDON_PLANS)
    if _skip_trace_refused:
        _problems.append(skip_trace_violation(plan))
    _bad_formats = disallowed_export_formats(plan, body.deliver.formats)
    if _bad_formats:
        _problems.append(export_format_violation(plan, _bad_formats))
    if not schedule_frequency_allowed(plan, body.schedule.frequency):
        _problems.append(schedule_frequency_violation(plan, body.schedule.frequency))
    # `overlaps_only` IS the overlap product, reached through a second door, so it
    # carries the same Business gate as /segments. But the field DEFAULTS to
    # overlaps_only and "Batch scraping" is a Pro card line, so refusing the
    # default outright would leave Pro able to create a batch and unable to
    # receive the only export it makes. Both halves of that are avoidable:
    #
    #   * asked for EXPLICITLY below Business -> refused, like any other
    #     Business feature. The caller asked for the crown jewel by name.
    #   * left to the DEFAULT below Business -> quietly becomes "everything".
    #     The batch still runs and still delivers, with more rows rather than
    #     fewer: "everything" is the whole deduped list, and the overlap filter
    #     is the part that was never sold at this tier.
    #
    # model_fields_set is what separates the two. It is the only thing that can:
    # an explicit {"delivery_mode": "overlaps_only"} and an omitted field are the
    # same value by the time the model is built.
    #
    # delivery_mode only filters the EXPORT (src/workers/batch_export.py). Record
    # counts and billing come from the child jobs and are untouched by this, so
    # the coercion cannot cost or charge anyone anything.
    effective_delivery_mode = body.delivery_mode
    if not overlap_allowed(plan):
        if "delivery_mode" in body.model_fields_set and (
            body.delivery_mode == "overlaps_only"
        ):
            _problems.append(overlap_violation(plan))
        else:
            effective_delivery_mode = "everything"
    raise_plan_features(_problems)

    # 4. Quota preflight — don't launch a batch when already at the entitlement
    #    cap, or when the account is frozen for a failed payment.
    #    (Records-per-scrape isn't predictable; this honest check blocks a batch
    #    that would only error at the quota wall.) -1/None = unlimited, and
    #    run_eligibility already treats that as never over. Its message is the
    #    sentence quota_block_reason returned here before (it is that wrapper's
    #    source); the code and resumes_at ride beside it (src/api/errors.py).
    from src.api.quota import run_eligibility

    _account = run_eligibility(current_user, datetime.now(UTC))
    if not _account.can_run:
        raise run_refusal_http(_account.code, _account.message, _account.resumes_at)

    # 5. Validate EVERY (county, record_type) against the connector registry for
    #    this state. Reject the whole batch on any unsupported combo (predictable).
    rows = (
        await db.execute(
            select(CountyConnector).where(
                func.upper(CountyConnector.state) == body.state.upper(),
                CountyConnector.active,
            )
        )
    ).scalars().all()
    supported: dict[str, set[str]] = {}
    for c in rows:
        supported.setdefault(c.county.lower(), set()).update(rt.lower() for rt in c.record_types)
    invalid: list[str] = []
    for county in body.counties:
        avail = supported.get(county)
        if not avail:
            invalid.append(f"{county} (no active connector)")
            continue
        invalid.extend(f"{county}/{rt}" for rt in body.record_types if rt not in avail)
    if invalid:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Unsupported county/record-type combinations: {', '.join(invalid[:10])}",
        )

    # Value-metric entitlement gate (distinct-county count + record-type), across
    # the WHOLE batch so we never partially create configs. Feature-flagged:
    # 402 when settings.ENTITLEMENT_ENFORCEMENT is on, else audit-log only.
    await enforce_entitlements(
        db,
        current_user,
        state=body.state,
        counties=set(body.counties),
        record_types=set(body.record_types),
        context="create_batch",
    )

    # 5c. Resolve the batch date-range window into the per-child schedule
    #     (Codex-reviewed). "recommended"/default → {} (per-type default preserved);
    #     "custom"/"since_last_run" → applied uniformly to every child.
    child_schedule = _resolve_batch_child_schedule(
        body.schedule.date_range_mode, body.schedule.date_from, body.schedule.date_to
    )

    # 6. Persist the parent batch (shared config) + child configs (delivery
    #    suppressed — the batch owns it; the resolved date-range window is pushed
    #    into each child's schedule below). BatchRun + jobs are created by the
    #    dispatch worker (system-written).
    batch = ScraperBatch(
        id=str(uuid.uuid4()),
        user_id=current_user.id,
        name=body.name,
        state=body.state.upper(),
        fields=body.fields.model_dump(),
        enrichment=body.enrichment.model_dump(),
        # 2B: the PARENT carries the recurrence; dispatch_scheduled_batches fires
        # off it. frequency='manual' (the default) = no recurrence (2A behavior).
        # The date-range fields are stored too — they record the user's CHOSEN
        # window for audit/inspection (the authoritative per-child window lives in
        # each child's schedule; the recommended default resolves per record type).
        schedule=body.schedule.model_dump(
            include={
                "frequency", "run_at_hour", "run_at_minute",
                "date_range_mode", "date_from", "date_to",
            }
        ),
        deliver=body.deliver.model_dump(),
        status="active",
        delivery_mode=effective_delivery_mode,
        idempotency_key=key,
        request_fingerprint=fingerprint or None,
    )
    db.add(batch)
    try:
        await db.flush()
    except IntegrityError as exc:
        # Only this key's index means "a concurrent create with the same key
        # committed first"; any other violation is a real error.
        fields = _integrity_error_fields(exc)
        if not (
            key
            and fields.get("sqlstate") == "23505"
            and _BATCH_IDEMPOTENCY_INDEX in (fields.get("constraint_name") or "")
        ):
            raise
        await db.rollback()
        replay = await _keyed_batch_replay(db, user_id, key, fingerprint)
        if replay is None:
            raise RuntimeError("batch idempotency index fired but no keyed batch is visible") from None
        audit_log(request, "batch_create_replayed", user_id, f"batch_id={replay.batch_id}")
        return replay
    for county in body.counties:
        for rt in body.record_types:
            db.add(
                ScraperConfig(
                    id=str(uuid.uuid4()),
                    user_id=current_user.id,
                    batch_id=batch.id,
                    name=derive_batch_child_name(body.name, county, rt),
                    county=county,
                    state=body.state.upper(),
                    record_type=rt,
                    fields=body.fields.model_dump(),
                    enrichment=body.enrichment.model_dump(),
                    schedule=dict(child_schedule),   # batch-chosen window ({} = per-type default)
                    deliver={},    # suppressed — batch owns delivery
                    # Mirrors the single-scrape route: `enrichment.skip_tracing`
                    # is read by no worker, so a batch that set only that toggle
                    # ran no lookups. Both are gated above.
                    skip_trace_enabled=bool(body.skip_trace_enabled)
                    or bool(body.enrichment.skip_tracing),
                    # Phase 3: probate children get the new TOD default (False) or the
                    # batch-level opt-in; non-probate children leave the flag NULL.
                    include_living_owner_tod=(
                        new_probate_config_tod_default("probate", body.include_living_owner_tod)
                        if rt == "probate" else None
                    ),
                )
            )
    # Durable dispatch intent (Track A): create the BatchRun 'pending' in the SAME
    # transaction as the batch + configs. The committed run IS the durable record
    # that "a run is due" — so if the .delay() below is lost (API crash, broker
    # drop), batch_recovery_sweep re-dispatches any 'pending' run, instead of the
    # batch stranding forever with no run. The worker (dispatch_batch_run)
    # transitions pending->running and creates the child jobs. Phase 2B (scheduled
    # batches) will reuse this: the scheduler creates a 'pending' run when a
    # schedule fires, never the API.
    run = BatchRun(
        id=str(uuid.uuid4()),
        batch_id=batch.id,
        user_id=current_user.id,
        status="pending",
        child_job_ids=[],
    )
    db.add(run)
    # Commit so the rows are visible before the dispatch worker reads them
    # (get_rls_db tolerates a mid-handler commit — its SET LOCAL is re-applied).
    await db.commit()
    # Lazy import (matches the codebase) — keep the Celery app out of the API
    # import graph.
    from src.workers.batch_tasks import dispatch_batch_run

    # The durable 'pending' run is now committed, so the enqueue is best-effort: if
    # the broker is unavailable, batch_recovery_sweep re-dispatches the pending run
    # within minutes. Do NOT 500 on a publish failure (Codex P2) — a 500 would push
    # the client to retry and create a SECOND batch (duplicate scrapes + billing)
    # even though this one is already durably queued.
    try:
        # 2B: dispatch is RUN-scoped (runs are plural per batch; the run id is the
        # unambiguous durable intent the worker materializes).
        run_id = run.id
        await publish(lambda: dispatch_batch_run.delay(run_id))
    except Exception as exc:  # noqa: BLE001 — any broker failure is recoverable here
        _logger.warning(
            "batch %s: dispatch enqueue failed (recovery sweep will pick it up): %s",
            batch.id, f"{type(exc).__name__}: {exc}"[:200],
        )
    _logger.info("batch %s created for user %s: %d scrapes", batch.id, current_user.id, combos)
    return BatchCreateResponse(batch_id=batch.id, child_count=combos, status="pending")


# ─── Read + download (Phase 2A.4) ─────────────────────────────────────────────
#
# ScraperBatch / BatchRun are system-written and NOT RLS-granted (mirror the
# dialer outbox), so the explicit `user_id == current_user.id` filter on every
# query is the ONLY tenant boundary for those tables. We still depend on
# get_rls_db so the RLS belt stays active for the joined RLS tables
# (scraper_configs, jobs). A run is at-most-one per batch in on-demand 2A.


# Terminal child statuses that delivered nothing. Not merely "not done": a child
# still running has rows worth reporting as progress, while these two are final
# and their rows are unreachable everywhere.
_UNDELIVERABLE_CHILD_STATUSES = ("failed", "cancelled")


def _child_lead_count(
    job: tuple[str, str, int], persisted: dict[str, int]
) -> int:
    """Leads to report for one batch child, given ``(job_id, status, record_count)``.

    A DONE child's ``record_count`` is final and authoritative — it is what
    billing charged — so it is reported as-is, including when retention has since
    removed the rows behind it.

    A FAILED or CANCELLED child reports 0. This used to count its rows, on the
    grounds that "batch_export selects every child_job_id with no status filter
    ... zeroing would hide leads the user is holding". That premise is gone:
    _COMBINED_CTES now joins ``j.status = 'done'``, so those rows reach neither
    the emailed combined CSV nor the in-app download; segments and analytics
    filter on done as well; and ``export_key``, which gates the per-job download,
    is written only inside the mark-done transaction, so a non-done job has none
    (0 do in production, against 48 of 48 done jobs). Printing a figure now would
    advertise leads nobody can reach (Codex).

    Any OTHER child is still IN FLIGHT, and is counted from its rows rather than
    from ``jobs.record_count`` — which cannot be trusted in either direction
    there. The progress callback writes it mid-scrape, so it runs ahead of what
    was saved (Test 11's failed child said 210 with ZERO rows, and the UI printed
    "210 leads" and summed it into the batch total), and _retry_scrape_job RESETS
    it to 0 on a re-queue, so it also runs behind rows already saved.
    """
    job_id, status, record_count = job
    if status == "done":
        return record_count
    if status in _UNDELIVERABLE_CHILD_STATUSES:
        return 0
    return persisted.get(job_id, 0)


def _combined_record_count(batch: ScraperBatch, run: BatchRun | None) -> int | None:
    """Rows in the combined export as-delivered, mode-aware, from the run's
    finalized delivery_counts snapshot. NULL until finalize writes it — the
    Results page then shows a batch as ONE row with the deduped combined count
    (never the sum of child record_counts, which double-counts overlaps)."""
    counts = run.delivery_counts if run else None
    if not counts:
        return None
    if (batch.delivery_mode or "everything") == "overlaps_only":
        return counts.get("overlaps_delivered")
    return counts.get("leads_total")


async def _execution_facts(
    db: AsyncSession, user_id: str, runs: list[BatchRun]
) -> dict[str, dict[str, Any]]:
    """Per-batch facts from what the latest run's children actually DID, keyed by
    batch_id. Three grouped queries for any number of runs (no per-batch query), all
    pinned to the user and to the runs' own child_job_ids, so one batch's jobs can
    never be counted in another's row."""
    job_ids = list(dict.fromkeys(str(j) for r in runs for j in (r.child_job_ids or [])))
    # No early return on an empty list: a run whose every child was refused as
    # unavailable has no jobs and still has failures to report (D1).
    # A job counts only for the batch its config belongs to, so a stale or wrong
    # id in child_job_ids (even the same user's other batch) adds nothing.
    jobs = {
        str(jid): (st, rc or 0, bid, county, rt, bool(skip_on))
        for jid, st, rc, bid, county, rt, skip_on in (await db.execute(
            select(Job.id, Job.status, Job.record_count, ScraperConfig.batch_id,
                   ScraperConfig.county, ScraperConfig.record_type,
                   ScraperConfig.skip_trace_enabled)
            .join(ScraperConfig, ScraperConfig.id == Job.scraper_config_id)
            .where(
                Job.user_id == user_id,
                ScraperConfig.user_id == user_id,
                Job.id.in_(job_ids),
            )
        )).all()
    } if job_ids else {}
    # (shown, bought) per job. `shown` is the contacts_looked_up figure: like every number
    # on this page it skips a privacy-withheld row. `bought` keeps every lookup the account
    # paid for, so the lookup_while_off alert (a billing/configuration signal) never loses
    # one because the row was withheld afterwards.
    looked_up = {
        str(jid): (shown, bought)
        for jid, shown, bought in (await db.execute(
            select(Result.job_id,
                   func.count(Result.id).filter(not_privacy_suppressed_condition()),
                   func.count(Result.id))
            .where(
                Result.user_id == user_id,
                Result.job_id.in_(job_ids),
                Result.skip_trace_source == "lookup",
            )
            .group_by(Result.job_id)
        )).all()
    } if job_ids else {}
    # Field coverage of each DONE child's NEW leads (the same per-row rules as its
    # record_count: actionable, inside the tax cap, not a duplicate). An empty
    # string is not a value.
    done_ids = [j for j, v in jobs.items() if v[0] == "done"]
    coverage = {
        str(jid): (n, n_parcel, n_mailing)
        for jid, n, n_parcel, n_mailing in (await db.execute(
            select(
                Result.job_id,
                func.count(Result.id),
                func.count(Result.id).filter(func.nullif(func.btrim(Result.parcel_id), "").is_not(None)),
                func.count(Result.id).filter(func.nullif(func.btrim(Result.mailing_address), "").is_not(None)),
            )
            .where(
                Result.user_id == user_id,
                Result.job_id.in_(done_ids),
                Result.is_duplicate.is_(False),
                actionable_condition(),
                tax_cap_condition(datetime.now(UTC).date()),
            )
            .group_by(Result.job_id)
        )).all()
    } if done_ids else {}
    facts: dict[str, dict[str, Any]] = {}
    for run in runs:
        f: dict[str, Any] = {"children_done": 0, "children_failed": 0, "new_records": 0,
                             "contacts_looked_up": 0, "attention": []}
        counted = 0
        off_lookups = 0  # lookups bought for a child configured OFF (any batch rollup)
        for jid in dict.fromkeys(str(j) for j in (run.child_job_ids or [])):
            st, rc, bid, county, rt, skip_on = jobs.get(jid, (None, 0, None, None, None, False))
            if bid != run.batch_id:
                continue
            counted += 1
            if st == "done":
                f["children_done"] += 1
                f["new_records"] += rc
                n, n_parcel, n_mailing = coverage.get(jid, (0, 0, 0))
                # ponytail: fixed launch heuristic (>= 10 new leads, under half
                # covered); move to a per-county baseline once history allows.
                if n >= _ATTENTION_MIN_LEADS:
                    for code, have in (("low_parcel_coverage", n_parcel),
                                       ("low_mailing_coverage", n_mailing)):
                        if have * 2 < n:
                            f["attention"].append(BatchAttention(
                                code=code, county=county, record_type=rt, have=have, of=n))
            elif st in _UNDELIVERABLE_CHILD_STATUSES:
                f["children_failed"] += 1
            shown, bought = looked_up.get(jid, (0, 0))
            f["contacts_looked_up"] += shown
            if not skip_on:
                off_lookups += bought
        if off_lookups:
            f["attention"].append(BatchAttention(code="lookup_while_off", have=off_lookups))
        # Children refused at fan-out because no connector serves their record type
        # never became jobs; they used to be failed jobs and still are failed scrapes.
        unavailable = {str(c.get("config_id")) for c in (run.failed_children or [])
                       if isinstance(c, dict) and c.get("code") == "type_unavailable"}
        f["children_failed"] += len(unavailable)
        counted += len(unavailable)
        if f["children_failed"]:
            f["attention"].insert(0, BatchAttention(
                code="scrapes_failed", have=f["children_failed"], of=counted))
        facts[run.batch_id] = f
    return facts


_ATTENTION_MIN_LEADS = 10


def _skip_trace_rollup(flags: set[bool]) -> str:
    """Configured skip tracing across a batch's children."""
    if flags == {True}:
        return "on"
    return "mixed" if True in flags else "off"


def _summary(
    batch: ScraperBatch,
    run: BatchRun | None,
    child_count: int,
    record_types: list[str] | None = None,
    counties: list[str] | None = None,
    facts: dict[str, Any] | None = None,
    skip_flags: set[bool] | None = None,
) -> BatchSummaryResponse:
    facts = dict(facts or {})
    skip_trace = _skip_trace_rollup(skip_flags or set())
    attention = list(facts.pop("attention", []))
    return BatchSummaryResponse(
        **facts,
        attention=attention,
        skip_trace=skip_trace,
        id=batch.id,
        name=batch.name,
        state=batch.state,
        run_status=run.status if run else "pending",
        child_count=child_count,
        record_types=record_types or [],
        counties=counties or [],
        combined_export_ready=bool(run and run.status in _DOWNLOADABLE_STATUSES),
        delivery_mode=batch.delivery_mode or "everything",
        combined_record_count=_combined_record_count(batch, run),
        created_at=batch.created_at,
        completed_at=run.completed_at if run else None,
    )


async def _owned_batch(db: AsyncSession, batch_id: str, user_id: str) -> ScraperBatch:
    batch = (
        await db.execute(
            select(ScraperBatch).where(
                ScraperBatch.id == batch_id, ScraperBatch.user_id == user_id
            )
        )
    ).scalar_one_or_none()
    if batch is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Batch not found")
    return batch


async def _run_for(db: AsyncSession, batch_id: str, user_id: str) -> BatchRun | None:
    # Tie the run to an OWNED batch via the join (Codex P2): batch_runs is not
    # RLS-granted, so don't rely on BatchRun.user_id alone — require a
    # scraper_batches row with the same id AND user_id to exist.
    # 2B: runs are PLURAL per batch — this is the deterministic LATEST run
    # (created_at desc, id as tiebreak); scalar_one_or_none would raise
    # MultipleResultsFound on any batch with history (Codex P1).
    return (
        await db.execute(
            select(BatchRun)
            .join(ScraperBatch, ScraperBatch.id == BatchRun.batch_id)
            .where(
                BatchRun.batch_id == batch_id,
                BatchRun.user_id == user_id,
                ScraperBatch.user_id == user_id,
            )
            .order_by(BatchRun.created_at.desc(), BatchRun.id.desc())
            .limit(1)
        )
    ).scalar_one_or_none()


@router.get("", response_model=list[BatchSummaryResponse])
async def list_batches(
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> list[BatchSummaryResponse]:
    """List the current user's batches, newest first, with run status."""
    batches = (
        await db.execute(
            select(ScraperBatch)
            .where(ScraperBatch.user_id == current_user.id)
            .order_by(ScraperBatch.created_at.desc())
        )
    ).scalars().all()
    if not batches:
        return []
    batch_ids = [b.id for b in batches]
    # 2B: runs are plural — keep the LATEST per batch, deterministically. Ordering
    # ASC here means the dict comprehension's "last write wins" leaves the newest
    # run per batch_id (created_at asc, id as tiebreak).
    runs = (
        await db.execute(
            select(BatchRun)
            .where(
                BatchRun.user_id == current_user.id, BatchRun.batch_id.in_(batch_ids)
            )
            .order_by(BatchRun.created_at.asc(), BatchRun.id.asc())
        )
    ).scalars().all()
    run_by_batch = {r.batch_id: r for r in runs}
    # Child config (batch_id, record_type) rows → per-batch count + distinct types.
    # Deleted children are excluded with the same clause the fan-out uses (F-043).
    cfg_rows = (
        await db.execute(
            select(
                ScraperConfig.batch_id,
                ScraperConfig.record_type,
                ScraperConfig.county,
                ScraperConfig.skip_trace_enabled,
            ).where(
                ScraperConfig.user_id == current_user.id,
                ScraperConfig.batch_id.in_(batch_ids),
                current_batch_child_clause(),
            )
        )
    ).all()
    counts: dict[str, int] = {}
    rtypes: dict[str, set[str]] = {}
    bcounties: dict[str, set[str]] = {}
    skip_flags: dict[str, set[bool]] = {}
    for bid, rt, county, skip_on in cfg_rows:
        counts[bid] = counts.get(bid, 0) + 1
        if rt:
            rtypes.setdefault(bid, set()).add(rt)
        if county:
            bcounties.setdefault(bid, set()).add(county)
        skip_flags.setdefault(bid, set()).add(bool(skip_on))
    facts = await _execution_facts(db, current_user.id, list(run_by_batch.values()))
    return [
        _summary(
            b,
            run_by_batch.get(b.id),
            counts.get(b.id, 0),
            sorted(rtypes.get(b.id, set())),
            sorted(bcounties.get(b.id, set())),
            facts.get(b.id),
            skip_flags.get(b.id),
        )
        for b in batches
    ]


@router.get("/{batch_id}", response_model=BatchDetailResponse)
async def get_batch(
    batch_id: str,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> BatchDetailResponse:
    """A batch's status + per-child (county x record_type) summary."""
    batch = await _owned_batch(db, batch_id, current_user.id)
    run = await _run_for(db, batch_id, current_user.id)

    # Map child config -> its dispatched job (scoped to THIS run's child_job_ids so
    # an unrelated job on the same config — should not happen in 2A — can't leak in).
    job_by_config: dict[str, tuple[str, str, int]] = {}
    persisted: dict[str, int] = {}
    delivered_by_job: dict[str, int] = {}
    times_by_config: dict[str, tuple] = {}
    if run and run.child_job_ids:
        job_rows = (
            await db.execute(
                select(Job.id, Job.scraper_config_id, Job.status, Job.record_count,
                       Job.started_at, Job.finished_at).where(
                    Job.user_id == current_user.id, Job.id.in_(run.child_job_ids)
                )
            )
        ).all()
        job_by_config = {scid: (jid, st, rc) for (jid, scid, st, rc, _s, _f) in job_rows}
        # Kept apart from the (id, status, record_count) tuple _child_lead_count reads.
        times_by_config = {scid: (sa, fa) for (_j, scid, _st, _rc, sa, fa) in job_rows}
        # Deliverable rows each child ACTUALLY saved. Same per-row rules the
        # combined export applies in _COMBINED_CTES — actionability (no property
        # AND no mailing address = not a lead) and the tax recency cap — plus the
        # non-duplicate rule jobs.record_count itself follows, so a done and a
        # non-done child are counted by the same definition of "lead" (Codex).
        # One grouped query for the whole batch (children are a handful),
        # tenant-scoped like every other query here.
        #
        # It is a PER-SCRAPE count, not a slice of the combined CSV: that CSV
        # dedups ACROSS children into property buckets, and a bucket spanning two
        # children cannot be attributed to either one. The delivered figure is the
        # batch-level combined_record_count, which reads the run's delivery_counts.
        # The same statement counts the child's already-delivered rows by the same
        # rules, so "N new" and "M already delivered" can never be counted two ways.
        for jid, new_n, delivered_n in (
            await db.execute(
                select(
                    Result.job_id,
                    func.count(Result.id).filter(Result.is_duplicate.is_not(True)),
                    func.count(Result.id).filter(already_delivered_condition()),
                )
                .where(
                    Result.user_id == current_user.id,
                    Result.job_id.in_(run.child_job_ids),
                    # The child pages' rule (new is non-duplicates, where it equals
                    # actionable), so this already-delivered count matches theirs.
                    shown_condition(),
                    tax_cap_condition(datetime.now(UTC).date()),
                )
                .group_by(Result.job_id)
            )
        ).all():
            persisted[str(jid)] = new_n
            delivered_by_job[str(jid)] = delivered_n

    config_rows = (
        await db.execute(
            select(ScraperConfig.id, ScraperConfig.county, ScraperConfig.record_type,
                   ScraperConfig.skip_trace_enabled)
            .where(
                ScraperConfig.batch_id == batch_id,
                ScraperConfig.user_id == current_user.id,
                # The current children, matching what the fan-out runs (F-043).
                # Past Jobs of deleted children stay in run history.
                current_batch_child_clause(),
            )
            .order_by(ScraperConfig.county, ScraperConfig.record_type)
        )
    ).all()
    blocked_config_ids = {
        e["config_id"]
        for e in ((run.failed_children if run else None) or [])
        if isinstance(e, dict) and e.get("config_id")
    }
    children = []
    for cid, county, record_type, skip_on in config_rows:
        job = job_by_config.get(cid)
        if job:
            child_status = job[1]
        elif cid in blocked_config_ids:
            child_status = "failed"  # blocked by plan limits (see failed_children)
        else:
            child_status = "pending"
        children.append(
            BatchChildSummary(
                config_id=cid,
                county=county,
                record_type=record_type,
                job_id=job[0] if job else None,
                status=child_status,
                # done -> the billed record_count; failed/cancelled -> 0 (their rows
                # are unreachable now that the combined export filters on done);
                # in flight -> counted rows. See _child_lead_count.
                record_count=_child_lead_count(job, persisted) if job else 0,
                # A failed/cancelled child delivered nothing, so it reports no
                # already-delivered figure either (same rule as record_count).
                already_delivered_count=(
                    delivered_by_job.get(str(job[0]), 0)
                    if job and job[1] not in _UNDELIVERABLE_CHILD_STATUSES else 0
                ),
                skip_trace_enabled=bool(skip_on),
                started_at=times_by_config.get(cid, (None, None))[0],
                finished_at=times_by_config.get(cid, (None, None))[1],
            )
        )

    record_types = sorted({row.record_type for row in config_rows if row.record_type})
    detail_counties = sorted({row.county for row in config_rows if row.county})
    facts = await _execution_facts(db, current_user.id, [run] if run else [])
    return BatchDetailResponse(
        **_summary(
            batch, run, len(children), record_types, detail_counties,
            facts.get(batch.id), {bool(row.skip_trace_enabled) for row in config_rows},
        ).model_dump(),
        failed_children=run.failed_children if run else None,
        children=children,
        delivery_counts=run.delivery_counts if run else None,
    )


@router.get("/{batch_id}/download")
async def download_batch(
    batch_id: str,
    request: Request,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> StreamingResponse:
    """Stream the batch's combined CSV through this authed endpoint.

    The CSV is REBUILT from the DB on demand (not fetched from R2): the api has
    no R2 credentials (those live on the worker), and rebuilding means a
    re-download reflects later async skip-trace fills. Tenant-scoped by the
    verified owner's id. 404 until the run terminalizes into a downloadable
    status (`_DOWNLOADABLE_STATUSES`) — a zero-row overlaps_only run is still
    'done' and downloads a headers-only CSV.
    """
    with no_store_errors():
        # Each download rebuilds the CSV (a threadpool worker + sync DB connection +
        # full-CSV buffer), so rate-limit to keep concurrent downloads from starving
        # API capacity (Codex). The `export` zone (audit #4 S4-03), shared with every
        # other full-CSV export, and taken before the owner lookup so a miss spends it.
        await rate_limit(request, zone="export", identifier=current_user.id)
        batch = await _owned_batch(db, batch_id, current_user.id)  # 404s if not the owner
        run = await _run_for(db, batch_id, current_user.id)
        await db.commit()  # the build uses its own connection; do not hold this one too
        return await _stream_run_csv(batch_id, run, batch.fields, batch.delivery_mode or "everything")


async def _stream_run_csv(
    batch_id: str, run: BatchRun | None, batch_fields: object = None,
    delivery_mode: str = "everything",
) -> StreamingResponse:
    """Rebuild + stream one run's combined CSV. Caller must have verified batch
    ownership AND that `run` belongs to that batch (run.user_id is then the
    verified owner — safe to pass to the system-session renderer).

    `batch_fields` is the owning batch's `ScraperConfig`-shape `fields` JSON; it
    resolves to the hideable columns to blank so the combined CSV honors the same
    output-field visibility as the per-job exports (legacy/empty => show all)."""
    if run is None or run.status not in _DOWNLOADABLE_STATUSES:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="The combined CSV is not ready yet.",
        )
    from starlette.concurrency import run_in_threadpool

    from src.utils.lead_export import resolve_hidden_output_fields
    from src.workers.batch_export import render_combined_csv

    hidden_fields = resolve_hidden_output_fields(batch_fields)
    owner_id, job_ids = run.user_id, list(run.child_job_ids or [])

    def build() -> tuple[DownloadSpool, int]:
        spool = DownloadSpool()
        try:
            rows = render_combined_csv(owner_id, job_ids, spool.write, hidden_fields, delivery_mode)
            spool.file.seek(0)
            return spool, rows
        except BaseException:
            spool.close()
            raise

    try:
        # render_combined_csv opens a sync session + builds the CSV — run off the
        # event loop so the DB/CSV work can't block other requests.
        spool, row_count = await run_in_threadpool(build)
    except HTTPException:  # too many downloads waiting: its own 503 + Retry-After
        raise
    except Exception as exc:  # build failure — surface a clean 503
        _logger.error("batch %s download failed: %s", batch_id, str(exc)[:200])
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Export download is temporarily unavailable.",
        ) from exc
    # Run-suffixed so files from different occurrences don't overwrite each other.
    filename = f"batch-{batch_id[:8]}-{run.id[:8]}.csv"

    async def close_spool() -> None:
        spool.close()

    return ClosingStreamingResponse(
        spool.chunks(),
        on_close=close_spool,
        media_type="text/csv",
        # no-store: lead contacts in the file; both download routes' errors get it
        # from no_store_errors().
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "Cache-Control": "no-store",
        },
        # Both batch download routes come through here, so recording once at the
        # response covers them both. Stamped on the OWNER, not on the run's child
        # jobs: the combined CSV is a filtered, deduplicated selection across
        # them, so "which job did this row come from" is not a question this
        # response can answer honestly. Skipped for a header-only file, which a
        # zero-row overlaps_only run legitimately produces. The count comes from
        # the renderer, which counted the rows as it wrote them; parsing the
        # bytes back to find out is what could 500 the download (#264).
        background=(
            BackgroundTask(mark_leads_downloaded, str(run.user_id))
            if row_count else None
        ),
    )


# ─── Run history (2B) ─────────────────────────────────────────────────────────

_RUN_HISTORY_CAP = 100  # newest-first page bound — recurring dailies grow forever

# A run's combined output is downloadable once it TERMINALIZES with data intact
# — including a zero-row overlaps_only run (Bug B: the old combined_export_key
# gate 404'd exactly the honest-empty case; the R2 object is an ops artifact,
# never served — downloads rebuild from the DB). 'failed' = ALL children failed:
# nothing was produced, so it stays not-ready (matches the UI's copy).
_DOWNLOADABLE_STATUSES = ("done", "partial")

# Batch lead table order (Phase 4, D3). relevance = the combined order the CSV uses.
BatchLeadsSort = Literal["relevance", "date_desc", "date_asc", "auction_asc", "auction_desc"]


def _run_response(run: BatchRun) -> BatchRunResponse:
    return BatchRunResponse(
        id=run.id,
        batch_id=run.batch_id,
        status=run.status,
        child_job_ids=list(run.child_job_ids or []),
        excluded_no_date_count=run.excluded_no_date_count or 0,
        failed_children=run.failed_children,
        combined_export_ready=run.status in _DOWNLOADABLE_STATUSES,
        delivery_counts=run.delivery_counts,
        created_at=run.created_at,
        completed_at=run.completed_at,
    )


@router.get("/{batch_id}/runs", response_model=list[BatchRunResponse])
async def list_batch_runs(
    batch_id: str,
    request: Request,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> list[BatchRunResponse]:
    """Run history for a batch, newest first (2B: runs are plural). The combined
    CSV per run is fetched via the run-scoped download below — never the R2 key."""
    await rate_limit(request, zone="general", identifier=current_user.id)
    await _owned_batch(db, batch_id, current_user.id)  # 404s if not the owner
    runs = (
        await db.execute(
            select(BatchRun)
            .where(BatchRun.batch_id == batch_id, BatchRun.user_id == current_user.id)
            .order_by(BatchRun.created_at.desc(), BatchRun.id.desc())
            .limit(_RUN_HISTORY_CAP)
        )
    ).scalars().all()
    return [_run_response(r) for r in runs]


@router.get("/{batch_id}/runs/{run_id}/download")
async def download_batch_run(
    batch_id: str,
    run_id: str,
    request: Request,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> StreamingResponse:
    """Run-scoped combined-CSV download (2B): history downloads must not drift to
    the latest run the way /download (latest-run semantics) does."""
    with no_store_errors():
        await rate_limit(request, zone="export", identifier=current_user.id)  # audit #4 S4-03
        batch = await _owned_batch(db, batch_id, current_user.id)  # 404s if not the owner
        run = (
            await db.execute(
                select(BatchRun).where(
                    BatchRun.id == run_id,
                    BatchRun.batch_id == batch_id,  # run must belong to THIS batch
                    BatchRun.user_id == current_user.id,
                )
            )
        ).scalar_one_or_none()
        if run is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
        await db.commit()  # the build uses its own connection; do not hold this one too
        return await _stream_run_csv(batch_id, run, batch.fields, batch.delivery_mode or "everything")


# ─── Combined leads view (in-app "one list") ─────────────────────────────────

async def _leads_page(
    db: AsyncSession,
    batch: ScraperBatch,
    run: BatchRun | None,
    page: int,
    page_size: int,
    response: Response,
    record_type: str | None = None,
    county: str | None = None,
    delivery: str | None = None,
    q: str | None = None,
    sort: str = "relevance",
) -> BatchLeadsPage:
    """Shared body for the latest-run and run-scoped leads endpoints. Caller has
    verified batch ownership and (for the run-scoped variant) run membership.

    Same SQL, mode, and hidden-field semantics as the CSV rebuild, on the async
    RLS session (precedent: per-job results + segments return decrypted contacts
    through get_rls_db). Counts are LIVE (current mode) — never the stored
    snapshot, which reflects the mode at finalize time (Codex P2).
    """
    # decrypted-PII route family — never cacheable (200 path; endpoints stamp
    # exception paths)
    response.headers["Cache-Control"] = "no-store"
    # Lazy import (matches create_batch/_stream_run_csv) — keep the Celery app
    # out of the API BOOT import graph; first use constructs it, same as the
    # dispatch path.
    from src.workers.batch_export import (
        _COMBINED_SQL,
        _DELIVERY_COUNTS_SQL,
        _FACETS_SQL,
        _FILTERED_TOTAL_SQL,
        _QUALITY_SQL,
        apply_group_sources,
        view_filter_params,
    )

    if run is None or run.status not in _DOWNLOADABLE_STATUSES:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="The combined lead list is not ready yet.",
        )
    delivery_mode = batch.delivery_mode or "everything"
    job_ids = [str(j) for j in (run.child_job_ids or [])]
    tax_bind = tax_cap_min_year(datetime.now(UTC).date())

    counts_row = (await db.execute(
        text(_DELIVERY_COUNTS_SQL),
        {"uid": run.user_id, "job_ids": job_ids, TAX_CAP_BIND: tax_bind},
    )).one() if job_ids else None
    counts = BatchDeliveryCounts(
        leads_total=int(counts_row.leads_total) if counts_row else 0,
        overlaps_delivered=int(counts_row.overlaps_delivered) if counts_row else 0,
        singletons_suppressed=int(counts_row.singletons_suppressed) if counts_row else 0,
        unmatchable_no_parcel=int(counts_row.unmatchable_no_parcel) if counts_row else 0,
    )
    total = (
        counts.overlaps_delivered
        if delivery_mode == "overlaps_only"
        else counts.leads_total
    )

    # `counts` stay UNFILTERED batch facts (delivery accounting — what the CSV
    # holds). `total` is what the table paginates over, so under an active filter
    # it MUST come from the filtered query or pagination would offer pages that
    # render empty.
    overlaps_only = delivery_mode == "overlaps_only"
    hidden = resolve_hidden_output_fields(batch.fields)
    filters = view_filter_params(
        record_type, county, delivery, q,
        # A hidden mailing address is never searched: it would find (and count) a
        # lead by a value the batch does not show (Codex P1).
        mailing_searchable="mailing_address" not in hidden,
        sort=sort,
    )
    filtered = (
        record_type is not None or county is not None or delivery is not None
        or filters["f_q"] is not None
    )

    facet_record_types: list[str] = []
    facet_counties: list[str] = []
    if job_ids:
        facet_row = (await db.execute(
            text(_FACETS_SQL),
            {"uid": run.user_id, "job_ids": job_ids,
             "overlaps_only": overlaps_only, TAX_CAP_BIND: tax_bind},
        )).one()
        facet_record_types = list(facet_row.record_types or [])
        facet_counties = list(facet_row.counties or [])

        if filtered:
            total = int((await db.execute(
                text(_FILTERED_TOTAL_SQL),
                {"uid": run.user_id, "job_ids": job_ids,
                 "overlaps_only": overlaps_only, **filters, TAX_CAP_BIND: tax_bind},
            )).one().total)

    # Whole-set quality facts: unfiltered and mode-independent, like `counts`.
    # ponytail: a 4th pass over the same CTE per page load (counts, facets, page,
    # quality), each bounded by one batch's rows. Fold into one statement or persist
    # at finalize if batch pages get slow.
    quality = BatchQuality(**(await db.execute(
        text(_QUALITY_SQL),
        {"uid": run.user_id, "job_ids": job_ids, TAX_CAP_BIND: tax_bind},
    )).one()._mapping) if job_ids else BatchQuality()

    rows = []
    if job_ids:
        result = await db.execute(
            text(_COMBINED_SQL),
            {
                "uid": run.user_id,
                "job_ids": job_ids,
                "limit": page_size,
                "offset": (page - 1) * page_size,
                "overlaps_only": overlaps_only,
                **filters,
                TAX_CAP_BIND: tax_bind,
            },
        )
        rows = result.fetchall()

    # One clock pair per page, the same two clocks ResultRow uses (UTC for the tax
    # signals, county-local for the auction countdown).
    now = datetime.now(UTC)
    auction_today = auction_reference_date(now)
    leads = []
    for r in rows:
        data = dict(r._mapping)
        data["id"] = str(data["id"])
        # Record-type groups from their own source rows, folded exactly as the CSV
        # folds them (batch_export.apply_group_sources).
        apply_group_sources(data)
        # Raw text() SQL: no column type runs, so every contact goes through the one
        # decoder (UX 3.8s2, arrays 3.8a). An unreadable value is None + a WARNING
        # naming the lead and field, never ciphertext and never a failed page, and
        # the row says so (contact_decode_failed) without touching skip_trace_status.
        lead = data["id"]
        data["phone"], bad_phone = decode_scalar(data.get("phone"), field="phone", lead_id=lead)
        data["email"], bad_email = decode_scalar(data.get("email"), field="email", lead_id=lead)
        data["phone_type"], bad_type = clean_phone_type(data.get("phone_type"), lead_id=lead)
        data["phones"], bad_phones = decode_array(data.get("phones"), kind="phones", lead_id=lead)
        data["emails"], bad_emails = decode_array(data.get("emails"), kind="emails", lead_id=lead)
        data["contact_decode_failed"] = any(
            (bad_phone, bad_email, bad_type, bad_phones, bad_emails)
        )
        # Honor the batch's output-field visibility exactly like the CSV.
        for field in hidden & HIDEABLE_OUTPUT_FIELDS:
            data[field] = None
        data["matched_record_types"] = list(data.get("matched_record_types") or [])
        data["source_counties"] = list(data.get("source_counties") or [])
        enrichment = data.get("enrichment_data")  # a dict or None after the fold
        data["date_is_auction_date"] = is_auction_date_fallback(data.get("date_recorded"), enrichment)
        # Derived after date_is_auction_date (freshness reads it), like ResultRow.
        signals = derive_signals(data, now.date(), auction_today=auction_today)
        data["months_delinquent"] = signals["months_delinquent"]
        data["days_to_auction"] = signals["days_to_auction"]
        if not data.get("parcel_id"):
            data["located_parcel_id"] = located_parcel_id(enrichment)
            data["located_parcel_match"] = located_parcel_match(enrichment)
        # The owner cell shows the REPRESENTATIVE row's name, and the sweep names only
        # King tax rows, so the cell is pending only when that row is one. A probate
        # row standing in for the property never gets a King name, however long
        # anyone waits.
        counties = data["source_counties"]
        data["owner_name_pending"] = (
            bool(counties)
            and all(is_king_tax(c, data.get("record_type")) for c in counties)
            and owner_name_pending(data.get("party_name"), data.get("parcel_id"), enrichment)
        )
        data["skip_trace_status"] = data.get("skip_trace_status") or "not_attempted"
        data["contact_reused"] = data.pop("skip_trace_source", None) == "reused"
        leads.append(BatchLeadRow(**data))

    return BatchLeadsPage(
        leads=leads,
        counts=counts,
        delivery_mode=delivery_mode,
        page=page,
        page_size=page_size,
        total=total,
        record_type=record_type,
        county=county,
        available_record_types=facet_record_types,
        available_counties=facet_counties,
        delivery=delivery,
        quality=quality,
    )


@router.get("/{batch_id}/leads", response_model=BatchLeadsPage)
async def list_batch_leads(
    batch_id: str,
    request: Request,
    response: Response,
    current_user: CurrentUser,
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=100),
    record_type: str | None = Query(
        None,
        max_length=64,
        description=(
            "Narrow the combined list to leads MATCHING this record type. The set is "
            "deduped, so an overlapping lead carries several record types and is "
            "returned by each of them, so per-type subtotals sum to MORE than "
            "the unfiltered total. That is the overlap, not double counting."
        ),
    ),
    county: str | None = Query(
        None, max_length=128, description="Narrow to leads sourced from this county."
    ),
    delivery: Literal["new", "delivered"] | None = Query(
        None,
        description=(
            "new = properties with at least one row delivered to the account for the "
            "first time in this batch; delivered = properties every row of which an "
            "earlier run already delivered."
        ),
    ),
    q: str | None = Query(
        None,
        max_length=100,
        description=(
            "Search the shown owner name, property address, parcel ID (punctuation "
            "ignored) and, when the batch shows it, the mailing address. "
            "Case-insensitive substring; blank = no search."
        ),
    ),
    sort: BatchLeadsSort = Query(
        "relevance",
        description=(
            "relevance = stacked first, then contactable, then newest (the CSV order); "
            "date = the record date the table shows; auction = the auction date. "
            "Undated leads sort last either way."
        ),
    ),
    db: AsyncSession = Depends(get_rls_db),
) -> BatchLeadsPage:
    """The combined (deduped, overlap-first, mode-filtered) lead list of the
    LATEST run — the in-app equivalent of the combined CSV."""
    try:
        await rate_limit(request, zone="general", identifier=current_user.id)
        batch = await _owned_batch(db, batch_id, current_user.id)
        run = await _run_for(db, batch_id, current_user.id)
        return await _leads_page(
            db, batch, run, page, page_size, response, record_type, county, delivery,
            q, sort,
        )
    except HTTPException as exc:
        # Codex P2: FastAPI builds exception responses separately from the
        # injected Response, so the no-store must ride the exception itself —
        # else a cache can serve a stale "not ready" 404 after the run finishes.
        exc.headers = {**(exc.headers or {}), "Cache-Control": "no-store"}
        raise


@router.get("/{batch_id}/runs/{run_id}/leads", response_model=BatchLeadsPage)
async def list_batch_run_leads(
    batch_id: str,
    run_id: str,
    request: Request,
    response: Response,
    current_user: CurrentUser,
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=100),
    record_type: str | None = Query(
        None,
        max_length=64,
        description=(
            "Narrow the combined list to leads MATCHING this record type. The set is "
            "deduped, so an overlapping lead carries several record types and is "
            "returned by each of them, so per-type subtotals sum to MORE than "
            "the unfiltered total. That is the overlap, not double counting."
        ),
    ),
    county: str | None = Query(
        None, max_length=128, description="Narrow to leads sourced from this county."
    ),
    delivery: Literal["new", "delivered"] | None = Query(
        None,
        description=(
            "new = properties with at least one row delivered to the account for the "
            "first time in this batch; delivered = properties every row of which an "
            "earlier run already delivered."
        ),
    ),
    q: str | None = Query(
        None,
        max_length=100,
        description=(
            "Search the shown owner name, property address, parcel ID (punctuation "
            "ignored) and, when the batch shows it, the mailing address. "
            "Case-insensitive substring; blank = no search."
        ),
    ),
    sort: BatchLeadsSort = Query(
        "relevance",
        description=(
            "relevance = stacked first, then contactable, then newest (the CSV order); "
            "date = the record date the table shows; auction = the auction date. "
            "Undated leads sort last either way."
        ),
    ),
    db: AsyncSession = Depends(get_rls_db),
) -> BatchLeadsPage:
    """Run-scoped combined lead list (2B history parity with the CSV download)."""
    try:
        await rate_limit(request, zone="general", identifier=current_user.id)
        batch = await _owned_batch(db, batch_id, current_user.id)
        run = (
            await db.execute(
                select(BatchRun).where(
                    BatchRun.id == run_id,
                    BatchRun.batch_id == batch_id,  # run must belong to THIS batch
                    BatchRun.user_id == current_user.id,
                )
            )
        ).scalar_one_or_none()
        if run is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
        return await _leads_page(
            db, batch, run, page, page_size, response, record_type, county, delivery,
            q, sort,
        )
    except HTTPException as exc:
        # Codex P2: FastAPI builds exception responses separately from the
        # injected Response, so the no-store must ride the exception itself —
        # else a cache can serve a stale "not ready" 404 after the run finishes.
        exc.headers = {**(exc.headers or {}), "Cache-Control": "no-store"}
        raise
