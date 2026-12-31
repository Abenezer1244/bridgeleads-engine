"""Scraper config routes: CRUD for user's scraper configurations."""

import asyncio
import re
import time
import uuid
from collections.abc import Iterable
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.security import HTTPAuthorizationCredentials
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from src.api.auth import CurrentUser, _bearer, get_auth_context, require_admin, require_admin_mfa
from src.api.deps import get_rls_db
from src.api.entitlements import (
    CODE_SKIP_TRACE,
    Violation,
    delivery_violation,
    disallowed_export_formats,
    enforce_entitlements,
    export_format_violation,
    raise_plan_features,
    schedule_frequency_allowed,
    schedule_frequency_violation,
    skip_trace_violation,
)
from src.api.middleware.rate_limit import rate_limit
from src.api.middleware.security import audit_log
from src.api.schemas import (
    DELIVER_SECRET_FIELDS,
    WEBHOOK_URL_FIELDS,
    ConfigRunEligibilityResponse,
    ConnectorCreate,
    ConnectorResponse,
    CsvLayoutUpdate,
    DeliverConfig,
    ScraperConfigCreate,
    ScraperConfigResponse,
    ScraperConfigUpdate,
    mask_webhook_url,
)
from src.api.task_publish import publish_durable
from src.config.constants import (
    ACTIVE_STATUSES,
    BUSINESS_FEATURES_PLANS,
    SKIP_TRACE_ADDON_PLANS,
    normalize_plan,
)
from src.db import CountyConnector, ScraperConfig, get_db
from src.scrapers.probate import (
    effective_tod_on_update,
    new_probate_config_tod_default,
)

router = APIRouter(prefix="/scrapers", tags=["scrapers"])

# Phase 3: the living-owner TOD toggle is a probate-only product control.
_TOD_TOGGLE_RECORD_TYPE = "probate"


class ScraperCreateRefusal(HTTPException):
    """A create-time refusal: the dashboard's own status and sentence, plus a stable
    ``code``. The public API maps the code to fixed text and never forwards the
    sentence, which quotes the request (county, record types, doc types)."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=detail)
        self.code = code


def _validate_tod_toggle(record_type: str, include_living_owner_tod: bool | None) -> None:
    """422 if include_living_owner_tod is explicitly set on a non-probate config.

    Mirrors _validate_doc_types: the flag only governs probate output, so an explicit
    value on any other record type is a client error, not a silent no-op."""
    if include_living_owner_tod is not None and record_type != _TOD_TOGGLE_RECORD_TYPE:
        raise ScraperCreateRefusal(
            "invalid_tod_toggle",
            "include_living_owner_tod is only valid for the probate record type",
        )


# The only shape _fmt_count (public_cache.py) produces: "999+", "1.5K+", "12K+".
_COUNT_LABEL = re.compile(r"\d{1,7}(?:[.,]\d{1,3})*K?\+")


# The public routes read the database at most once a minute per process: their sources change
# hourly (sample) or on the canary's schedule (connectors), and anonymous traffic must not
# become one database connection per request (R1b, Codex 2026-12-12). get_db opens its
# connection on first use, so a cache hit, or a caller waiting for the one load, holds none.
_PUBLIC_TTL_S = 60.0
_PUBLIC_RETRY_S = 10.0
_public_cache: dict[str, tuple[float, object]] = {}
_public_failed_until: dict[str, float] = {}
_public_locks: dict[str, asyncio.Lock] = {}


async def _cached_public(name: str, load):
    """``await load()`` at most once per _PUBLIC_TTL_S per process; concurrent callers wait for
    the one load. A failed load serves the last good value for _PUBLIC_RETRY_S more; with none,
    that caller gets the error and later ones a 503 for _PUBLIC_RETRY_S instead of each
    retrying the database."""
    hit = _public_cache.get(name)
    if hit is not None and hit[0] > time.monotonic():
        return hit[1]
    async with _public_locks.setdefault(name, asyncio.Lock()):
        now = time.monotonic()
        hit = _public_cache.get(name)
        if hit is not None and hit[0] > now:
            return hit[1]
        if hit is None and _public_failed_until.get(name, 0.0) > now:
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE,
                                "Temporarily unavailable. Please try again shortly.",
                                headers={"Retry-After": str(int(_PUBLIC_RETRY_S))})
        try:
            value = await load()
        except Exception:
            failed = time.monotonic()  # the pause starts when the load gave up, not began
            if hit is not None:  # stale beats an error page; retried after _PUBLIC_RETRY_S
                _public_cache[name] = (failed + _PUBLIC_RETRY_S, hit[1])
                return hit[1]
            _public_failed_until[name] = failed + _PUBLIC_RETRY_S
            raise
        _public_cache[name] = (time.monotonic() + _PUBLIC_TTL_S, value)
        return value


@router.get("/sample")
async def sample_records(db: AsyncSession = Depends(get_db, scope="function")) -> dict:
    """Public endpoint: returns precomputed, sanitized sample records.

    Reads ONLY the public_sample_cache singleton (refreshed hourly by the
    refresh_public_sample_cache Celery task, which does all PII redaction).
    This unauthenticated endpoint therefore never live-queries the tenant
    tables (results/jobs/scraper_configs) — so under the non-BYPASSRLS cutover
    role it needs no cross-tenant read access, and there is no path by which an
    anonymous caller can reach un-sanitized PII (RLS cutover Phase 2b, Codex
    design). The records are always illustrative examples, never real people;
    the counts read zero until the first refresh runs.
    """
    import json

    from src.workers.scheduler_helpers.public_cache import example_sample_records

    async def load():
        row = await db.execute(
            text("SELECT payload FROM public.public_sample_cache WHERE id = 1")
        )
        return row.scalar_one_or_none()

    cached = await _cached_public("sample", load)
    # asyncpg may hand back jsonb as a dict or a JSON string depending on codecs;
    # normalize both. An unwarmed or malformed cache yields the zero stats.
    try:
        stats = json.loads(cached) if isinstance(cached, str) else cached
    except ValueError:
        stats = None
    if not isinstance(stats, dict):
        stats = {}
    # Only two aggregate stats are read from the cache, each shape-checked so a
    # bad row can neither 500 this public endpoint nor publish anything but a
    # count. The records are ALWAYS the illustrative examples, never the cached
    # list: a row written before the examples shipped (or left behind by a
    # failed refresh) held real owners' names, ZIP+4 and recording dates, and
    # must never be served (audit 2026-11 P1-6, Codex review).
    total = stats.get("total_scraped")
    counties = stats.get("counties_active")
    return {
        "records": example_sample_records(),
        "total_scraped": total if isinstance(total, str) and _COUNT_LABEL.fullmatch(total) else "0+",
        "counties_active": counties if type(counties) is int and 0 <= counties <= 10_000 else 0,
        "enrichment_rate": "95%+",
        "freshness": "Updated daily",
    }


@router.get("", response_model=list[ScraperConfigResponse])
async def list_scrapers(
    current_user: CurrentUser,
    exclude_batch_children: bool = Query(
        False,
        description=(
            "Exclude configs that are children of a batch (batch_id is set). The "
            "Scrapers list sets this so one user-initiated batch renders as ONE row "
            "instead of one row per county x record_type child. "
            "Default False on purpose: other callers need every config, batch "
            "children included (the grandfathered-probate TOD notice, the Deliver "
            "list, the dashboard counts and the command palette). The Results index "
            "also reads the full list for scraper names and fallback "
            "county/state/record_type display metadata, but does not need batch "
            "children. Flipping the default would silently break the first four."
        ),
    ),
    db: AsyncSession = Depends(get_rls_db),
) -> list[ScraperConfigResponse]:
    stmt = select(ScraperConfig).where(
        ScraperConfig.user_id == current_user.id, ScraperConfig.active
    )
    if exclude_batch_children:
        stmt = stmt.where(ScraperConfig.batch_id.is_(None))
    result = await db.execute(stmt.order_by(ScraperConfig.created_at.desc()))
    return await _with_run_eligibility(db, current_user, list(result.scalars().all()))


async def _with_run_eligibility(db: AsyncSession, user, configs: list) -> list[ScraperConfigResponse]:
    """Responses for ``configs`` carrying each one's run eligibility, from ONE
    evaluator call (a fixed number of queries for the whole list). It is the
    evaluator POST /jobs decides with, so Run now cannot disagree with it."""
    from src.api.config_eligibility import config_run_eligibility

    answers = await config_run_eligibility(db, user, configs, datetime.now(UTC))
    responses = []
    for config in configs:
        response = ScraperConfigResponse.model_validate(config)
        response.run_eligibility = ConfigRunEligibilityResponse.model_validate(answers[config.id])
        responses.append(response)
    return responses


async def _validate_connector_supports(
    db: AsyncSession, county: str, state: str, record_type: str
) -> None:
    """Identity validation: an active connector for county+state exists and
    supports record_type. Create-time only — on edit the identity is immutable
    (validated once at create), and re-checking would falsely 422 an unrelated
    edit (e.g. a rename) if the connector was later deactivated (Codex). Raises
    422 on failure.
    """
    # county_connectors has no RLS — the rls db session can still query it.
    result = await db.execute(
        select(CountyConnector).where(
            func.lower(CountyConnector.county) == county.lower(),
            func.upper(CountyConnector.state) == state.upper(),
            CountyConnector.active,
        )
    )
    connectors = result.scalars().all()
    if not connectors:
        raise ScraperCreateRefusal(
            "connector_unavailable", f"No active connector found for {county}, {state}"
        )
    supported_types = []
    for c in connectors:
        supported_types.extend(c.record_types)
    if record_type not in supported_types:
        raise ScraperCreateRefusal(
            "record_type_unsupported",
            f"Record type '{record_type}' not supported for {county}, {state}. "
            f"Supported: {list(set(supported_types))}",
        )


def _validate_doc_types(
    county: str, state: str, record_type: str, doc_types: list[str]
) -> None:
    """Phase 2b: validate a pre-foreclosure document-type selection against the
    capability registry (single source of truth). Only valid for pre_foreclosure
    and must be available for this county; [] is rejected. Shared by create and
    edit so the gate can't drift. Validation lives here (not in Pydantic) so
    scraper code isn't imported into schemas. Raises 422 on failure.
    """
    from src.scrapers.doc_types import validate_selection
    if record_type != "pre_foreclosure":
        raise ScraperCreateRefusal(
            "invalid_doc_types", "doc_types is only valid for the pre_foreclosure record type"
        )
    ok, err = validate_selection(county, state, doc_types)
    if not ok:
        raise ScraperCreateRefusal("invalid_doc_types", err)


def _enforce_plan_feature_gates(
    current_user,
    *,
    plan: str | None = None,
    has_webhook: bool = False,
    has_dialer: bool = False,
    skip_tracing: bool = False,
    skip_trace_enabled: bool = False,
    export_formats: Iterable[str] = (),
    schedule_frequency: str | None = None,
) -> None:
    """Plan gates for the per-config features. Shared by create and edit so they
    cannot drift. Create passes the payload's ABSOLUTE values; edit passes the
    ENABLE-DELTA (only what this PATCH is newly turning on) so an edit can
    neither bypass a tier nor punish a config whose owner downgraded after
    creating it: the feature stays grandfathered until the user toggles it.

    Raises ONE 402 carrying every violation in the request. A save can break the
    format gate and the schedule gate at once, and refusing them one at a time
    sends the customer back for a second rejection after they fixed the first.

    The body is the structured {code, title, message} shape, not a bare sentence.
    That is not cosmetic: the frontend routes every 402 through one notice, and
    an unstructured one gets the neutral "Manage billing" action because the only
    other thing that arrives unstructured is a failed payment. These refusals are
    plan limits and have to offer "Upgrade plan".
    """
    # ``plan`` overrides the stored plan (the public API passes the plan in force).
    plan = normalize_plan(plan if plan is not None else current_user.plan)
    problems: list[Violation] = []

    # Phase 5: the dialer push is a second outbound destination that POSTs lead
    # PII, so it carries the SAME entitlement as the job-summary webhook — gate
    # both, or a lower plan could exfiltrate PII via dialer_webhook_url (Codex).
    if has_webhook and plan not in BUSINESS_FEATURES_PLANS:
        problems.append(delivery_violation(plan, "Webhook delivery"))
    if has_dialer and plan not in BUSINESS_FEATURES_PLANS:
        problems.append(delivery_violation(plan, "Dialer delivery"))
    if skip_tracing and plan not in BUSINESS_FEATURES_PLANS:
        problems.append(skip_trace_violation(plan))
    # Sprint 4: dedicated skip_trace_enabled flag (metered add-on), Pro and above.
    # Only reported once even when the enrichment toggle tripped too: they are one
    # capability to the reader, and two sentences about skip tracing in one notice
    # reads as a bug.
    if (
        skip_trace_enabled
        and plan not in SKIP_TRACE_ADDON_PLANS
        and not any(p.code == CODE_SKIP_TRACE for p in problems)
    ):
        problems.append(skip_trace_violation(plan))

    bad_formats = disallowed_export_formats(plan, export_formats)
    if bad_formats:
        problems.append(export_format_violation(plan, bad_formats))

    if schedule_frequency is not None and not schedule_frequency_allowed(
        plan, schedule_frequency
    ):
        problems.append(schedule_frequency_violation(plan, schedule_frequency))

    raise_plan_features(problems)


async def _build_scraper_config(
    db: AsyncSession,
    current_user,
    body: ScraperConfigCreate,
    request: Request,
    *,
    plan: str | None = None,
    require_enforcement: bool = False,
    idempotency_key: str | None = None,
    request_fingerprint: str | None = None,
) -> ScraperConfig:
    """Validate the payload (connector/record-type, entitlements, doc-types, plan
    gates) via the shared helpers and persist a ScraperConfig, then return it
    (flushed, not committed). Used by POST /scrapers; PATCH reuses the same
    validation helpers, so create and edit can't drift.

    The config is always ``active=True`` (visible on the dashboard, usable). Whether
    it auto-runs is governed solely by ``schedule.frequency``: the dispatcher skips
    ``frequency == "manual"`` (see scheduler_helpers/dispatch.py), so a manual config
    is visible but never fires on the beat. "active" = visible/usable; "frequency" =
    recurrence — the two are independent.

    The keyword options are the public API's (POST /api/v1/scrapers): ``plan`` is the
    plan in force at the request, ``require_enforcement`` refuses entitlement
    violations even in audit mode, and the idempotency pair is stored on the row
    (migration 194), so a concurrent twin with the same key fails its insert on
    uq_scraper_configs_user_idempotency_key; the caller replays it. The dashboard
    passes none of them.
    """
    await _validate_connector_supports(db, body.county, body.state, body.record_type)

    # Value-metric entitlement gate (county count + record-type). Feature-flagged:
    # 402 when settings.ENTITLEMENT_ENFORCEMENT is on, else audit-log only.
    await enforce_entitlements(
        db,
        current_user,
        state=body.state,
        counties={body.county},
        record_types={body.record_type},
        context="create_scraper",
        plan=plan,
        require_enforcement=require_enforcement,
    )

    # None = legacy/full output (no validation needed).
    if body.doc_types is not None:
        _validate_doc_types(body.county, body.state, body.record_type, body.doc_types)

    # Phase 3: reject the TOD toggle on non-probate; resolve the NEW-config default
    # (probate + omitted/null -> False = exclude living-owner TOD).
    _validate_tod_toggle(body.record_type, body.include_living_owner_tod)
    eff_include_living_owner_tod = new_probate_config_tod_default(
        body.record_type, body.include_living_owner_tod
    )

    _enforce_plan_feature_gates(
        current_user,
        plan=plan,
        # A native dialer connector (dialer_type, e.g. phoneburner) pushes lead PII
        # even without a dialer_webhook_url, so it is gated like the webhooks (Codex)
        # — otherwise a non-Business user could save a config the worker then refuses
        # to run.
        has_webhook=bool(body.deliver.webhook_url),
        has_dialer=bool(
            body.deliver.dialer_webhook_url or body.deliver.dialer_type
        ),
        skip_tracing=body.enrichment.skip_tracing,
        skip_trace_enabled=body.skip_trace_enabled,
        export_formats=body.deliver.formats,
        schedule_frequency=body.schedule.frequency,
    )

    # `enrichment.skip_tracing` and `skip_trace_enabled` are two fields asking
    # for the same thing, and only the second one ran: the worker gates on the
    # `skip_trace_enabled` COLUMN and never reads the enrichment blob, so a
    # caller who set only the enrichment toggle got a 201 and no lookups. The
    # frontend only ever sends the toggle as false, so this changes nothing for
    # the wizard; it makes the API field mean what its name says. Both are
    # already gated above (Business+ for the enrichment toggle, Pro+ for the
    # metered one), so the OR cannot widen access.
    eff_skip_trace_enabled = bool(body.skip_trace_enabled) or bool(
        body.enrichment.skip_tracing
    )

    schedule = body.schedule.model_dump()
    deliver = body.deliver.model_dump()
    # New scrapers export the CRM/dialer-ready layout unless the client chose one.
    # Existing configs never pass through here, so their stored headers are untouched.
    if deliver.get("csv_layout") is None:
        deliver["csv_layout"] = "crm_v1"
    config = ScraperConfig(
        id=str(uuid.uuid4()),
        user_id=current_user.id,
        name=body.name,
        county=body.county,
        state=body.state,
        record_type=body.record_type,
        fields=body.fields.model_dump(),
        enrichment=body.enrichment.model_dump(),
        schedule=schedule,
        deliver=deliver,
        skip_trace_enabled=eff_skip_trace_enabled,
        doc_types=body.doc_types,  # Phase 2b: None = legacy/full output
        include_living_owner_tod=eff_include_living_owner_tod,  # Phase 3
        active=True,  # visible/usable; recurrence is governed by schedule.frequency
        idempotency_key=idempotency_key,
        request_fingerprint=request_fingerprint,
    )
    db.add(config)
    await db.flush()
    return config


def _audit_config(request: Request, action: str, user_id: str, config: ScraperConfig) -> None:
    """Audit a scraper-config creation. Called AFTER all gates pass so a 402 /
    failed commit can never leave a false 'created' audit record (audit_log commits
    its own transaction, so it must fire only on the success path — Codex)."""
    audit_log(
        request, action, user_id,
        f"config_id={config.id} county={config.county}/{config.state} "
        f"type={config.record_type}",
    )


@router.post("", response_model=ScraperConfigResponse, status_code=status.HTTP_201_CREATED)
async def create_scraper(
    body: ScraperConfigCreate,
    request: Request,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> ScraperConfigResponse:
    """Create a scraper config and return it. The frontend then POSTs /jobs to kick
    off the first run ("Start run"). The config is always active (visible on the
    dashboard); it only auto-runs if its schedule.frequency is recurring (the
    dispatcher skips frequency="manual")."""
    await rate_limit(request, zone="writes", identifier=current_user.id)  # audit #3 S3-09
    config = await _build_scraper_config(db, current_user, body, request)
    await db.commit()  # before the history says it happened
    _audit_config(request, "scraper_created", current_user.id, config)
    return ScraperConfigResponse.model_validate(config)


@router.get("/connectors", response_model=list[ConnectorResponse])
async def list_connectors(
    request: Request,
    include_all: bool = False,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
    db: AsyncSession = Depends(get_db, scope="function"),
) -> list[ConnectorResponse]:
    """Return county connectors for the frontend county picker.

    Public endpoint — no auth required so the county browser loads for
    anonymous visitors.

    By default returns connectors whose canary health check has marked
    them as either ``healthy`` or ``degraded``. Excludes only ``down``
    (scraper threw an exception on last probe) and ``unknown`` (never
    canary-checked).

    The ``degraded`` status means "scraper ran cleanly, but last
    probe returned zero records on a 7-day window". For small counties
    with sparse filings (e.g., rural WA counties that file <5 probates
    per week), this oscillates randomly based on which week the canary
    happens to sample. Excluding them from the picker just because
    the most recent 7-day sample was empty would remove most of our
    coverage for smaller markets. Instead, we surface them as
    available and the user sees 0 records only if the actual scrape
    window is empty — which is the correct honest outcome.

    Pass ``?include_all=true`` to include ``down`` and ``unknown``
    connectors for admin tooling and support investigation. That view is
    ADMIN-ONLY (audit 2026-09-25, C-1): it named every broken county to any
    anonymous caller. The default picker view stays public.
    """
    if include_all:  # admin view: request-aware auth, never cached
        await require_admin(await get_auth_context(credentials, db, request=request))
        return await _connector_list(db, include_all=True)
    return await _cached_public("connectors", lambda: _connector_list(db, include_all=False))


async def _connector_list(db: AsyncSession, include_all: bool) -> list[ConnectorResponse]:
    query = select(CountyConnector).where(CountyConnector.active)
    if not include_all:
        query = query.where(
            CountyConnector.health_status.in_(("healthy", "degraded"))
        )
    query = query.order_by(CountyConnector.state, CountyConnector.county)
    result = await db.execute(query)
    from src.scrapers.doc_types import selectable_availability, selectable_doc_type_labels
    from src.scrapers.registry import connector_scraper_class
    out: list[ConnectorResponse] = []
    for c in result.scalars().all():
        resp = ConnectorResponse.model_validate(c)
        # Phase 2b: attach the pre-foreclosure doc-type selector options as a
        # {canonical_token: human_label} map — the exact shape the frontend
        # checkbox selector renders. Only where this county supports selection.
        if "pre_foreclosure" in (c.record_types or []):
            resp.pre_foreclosure_doc_types = selectable_doc_type_labels(c.county, c.state)
            # Phase B: surface method/confidence so the UI can honestly distinguish a
            # server-side portal filter ("verified") from a client-side text match
            # ("keyword"). None when the county isn't selectable.
            _sel = selectable_availability(c.county, c.state)
            if _sel is not None:
                resp.pre_foreclosure_doc_type_method = _sel.get("method")
                resp.pre_foreclosure_doc_type_confidence = _sel.get("confidence")
        # SHOW (read-only): what document types / dataset this connector collects,
        # per record type, for the wizard's "documents collected" display. Derived
        # from each scraper's own collection_scope(); None when nothing declared.
        scraper_cls = connector_scraper_class(c)
        if scraper_cls is not None:
            scopes: dict[str, dict] = {}
            for rt in (c.record_types or []):
                scope = scraper_cls.collection_scope(rt)
                if scope is not None:
                    scopes[rt] = scope.to_api()
            resp.collection_scope_by_record_type = scopes or None
        out.append(resp)
    return out


@router.get("/{scraper_id}", response_model=ScraperConfigResponse)
async def get_scraper(
    scraper_id: str,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> ScraperConfigResponse:
    result = await db.execute(
        select(ScraperConfig).where(
            ScraperConfig.id == scraper_id,
            ScraperConfig.user_id == current_user.id,
        )
    )
    config = result.scalar_one_or_none()
    if config is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Scraper not found")
    response = (await _with_run_eligibility(db, current_user, [config]))[0]
    if config.record_type == "pre_foreclosure":
        from src.scrapers.doc_types import selectable_availability, selectable_doc_type_labels

        response.doc_type_options = selectable_doc_type_labels(config.county, config.state)
        avail = selectable_availability(config.county, config.state)
        response.doc_type_confidence = avail.get("confidence") if avail else None
    return response


@router.delete("/{scraper_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_scraper(
    scraper_id: str,
    request: Request,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> None:
    await rate_limit(request, zone="writes", identifier=current_user.id)  # audit #3 S3-09
    result = await db.execute(
        select(ScraperConfig).where(
            ScraperConfig.id == scraper_id,
            ScraperConfig.user_id == current_user.id,
        )
    )
    config = result.scalar_one_or_none()
    if config is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Scraper not found")
    config.active = False  # Soft delete — preserves job history
    # A downgrade pause is active=False with paused_reason='entitlement', and the
    # plan reconcile revives exactly those rows on upgrade. Clearing the reason is
    # what makes this a delete: without it, a scraper deleted while paused came
    # back after the next upgrade and was scraped and billed (UX audit F-043).
    config.paused_reason = None
    await db.commit()  # before the history says it happened
    # M7: scraper-config changes were unaudited (audit checklist finding).
    audit_log(
        request, "scraper_deleted", current_user.id,
        f"config_id={config.id} county={config.county}/{config.state}",
    )


def _is_secret_placeholder(value: str) -> bool:
    """A value made up only of asterisks is a redaction placeholder echoed back
    from a UI, not a real secret. Treat it as 'keep stored' so a PATCH never
    persists '******' over a real secret (Codex)."""
    s = value.strip()
    return bool(s) and set(s) == {"*"}


def _merge_deliver(stored: dict, update) -> DeliverConfig:
    """Build the effective delivery config for an edit.

    Write-only secrets (webhook_secret / dialer_webhook_secret /
    phoneburner_access_token) are PRESERVED when the client leaves them blank
    (omitted / null / blank / a '****' placeholder) and REPLACED only when a real
    new value arrives. Non-secret fields fully replace. When a destination URL (or
    the PhoneBurner dialer) is removed, its now-orphaned secret is dropped so it
    can't be silently reused if the destination is re-added later (Codex).

    The merged dict is run through a full DeliverConfig so EVERY delivery validator
    (URL scheme, secret length, dialer allowlist, require-connector-credentials)
    fires on the result — we never model_dump() a None over a stored secret.
    """
    from pydantic import ValidationError

    merged = update.model_dump()
    # GET returns destination URLs masked; an edit form that left one untouched
    # echoes the exact mask back, which means "keep the stored URL". Blank still
    # removes it, any other value replaces it, and an unmatched mask is rejected
    # by DeliverConfig's URL validator below.
    for url_field in WEBHOOK_URL_FIELDS:
        stored_url = stored.get(url_field)
        if stored_url and merged.get(url_field) == mask_webhook_url(stored_url):
            merged[url_field] = stored_url
    for secret in DELIVER_SECRET_FIELDS:
        new_val = merged.get(secret)
        if not (isinstance(new_val, str) and new_val.strip()) or _is_secret_placeholder(new_val):
            merged[secret] = stored.get(secret)  # keep stored
    # The export layout is sticky like a secret: an edit that doesn't send it (every
    # client built before the field existed) keeps the stored value, so saving a
    # schedule change can never switch the CSV headers a customer imports against.
    if merged.get("csv_layout") is None and stored.get("csv_layout") in ("legacy_v1", "crm_v1"):
        merged["csv_layout"] = stored["csv_layout"]
    # Drop orphaned secrets when their destination is gone.
    if not merged.get("webhook_url"):
        merged["webhook_secret"] = None
    if not merged.get("dialer_webhook_url"):
        merged["dialer_webhook_secret"] = None
    if merged.get("dialer_type") != "phoneburner":
        merged["phoneburner_access_token"] = None
        merged["phoneburner_owner_id"] = None
    try:
        return DeliverConfig(**merged)
    except ValidationError as exc:
        first = exc.errors()[0]
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"deliver: {first.get('msg', 'invalid delivery config')}",
        )


@router.patch("/{scraper_id}", response_model=ScraperConfigResponse)
async def update_scraper(
    scraper_id: str,
    body: ScraperConfigUpdate,
    request: Request,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> ScraperConfigResponse:
    """Edit an existing scraper config in place (PATCH). Keeps the config id, so
    job history and a since_last_run cursor survive — unlike delete+recreate,
    which orphans history and resets the cursor.

    Editable: name, fields, enrichment, schedule, deliver, skip_trace_enabled,
    doc_types. Identity (county/state/record_type) is immutable. Each PROVIDED
    top-level field FULLY REPLACES the stored value (sub-objects are not
    deep-merged — the edit wizard pre-fills the complete object); an OMITTED field
    is kept. Blank delivery secrets are kept (see _merge_deliver).
    """
    await rate_limit(request, zone="writes", identifier=current_user.id)  # audit #3 S3-09
    from src.db.models import Job

    # 1. Identity is immutable. county/state/record_type exist on the model only so
    #    we can reject an attempt to change them with a clear 422 rather than
    #    silently ignoring it (Codex P2). model_fields_set so an explicit null trips
    #    it too.
    locked = {"county", "state", "record_type"} & body.model_fields_set
    if locked:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=(
                "Cannot change identity field(s): "
                f"{', '.join(sorted(locked))}. County, state, and record_type are "
                "fixed for a scraper. Create a new one instead."
            ),
        )

    # 1b. Reject an explicit null on a non-nullable editable field (Codex P2). These
    #     fields have no "unset" state — omit them to keep the stored value. Silently
    #     treating null like omission would contradict the provided-vs-omitted
    #     contract and mislead generated clients. (doc_types is genuinely nullable —
    #     null there means "legacy/full output" — so it is intentionally excluded.)
    explicit_nulls = sorted(
        f
        for f in ("name", "fields", "enrichment", "schedule", "deliver", "skip_trace_enabled")
        if f in body.model_fields_set and getattr(body, f) is None
    )
    if explicit_nulls:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Field(s) cannot be null: {', '.join(explicit_nulls)}. Omit them to keep the current value.",
        )

    # 2. Load the OWNED, ACTIVE config. FOR UPDATE serializes concurrent edits on
    #    the same row (belt for the updated_at token below). Soft-deleted configs
    #    are not editable (active filter → 404). RLS is the belt, user_id the
    #    suspenders.
    config = (
        await db.execute(
            select(ScraperConfig)
            .where(
                ScraperConfig.id == scraper_id,
                ScraperConfig.user_id == current_user.id,
                ScraperConfig.active,
            )
            .with_for_update()
        )
    ).scalar_one_or_none()
    if config is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Scraper not found")

    # 2b. Batch children are owned by their parent batch, which suppresses their
    #     schedule + delivery (Codex P1). Editing one directly would let a user set
    #     a recurring schedule on a child (so the beat fires it independently of the
    #     batch) or drift its fields/enrichment from siblings. Reject — batch config
    #     is edited at the batch level, not here.
    if config.batch_id is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="This scraper belongs to a batch; edit it from its batch, not individually.",
        )

    # 3. Optimistic concurrency (Codex P1): the client echoes verbatim the
    #    updated_at it read from GET; 409 unless it still EXACTLY equals the stored
    #    token (compared as the same UTC instant, full microsecond precision). No
    #    precision is discarded, so two commits in the same millisecond can't false-
    #    match — the contract is "send back the exact string GET returned". (A true
    #    version counter would be even stronger but needs a migration; deferred.)
    stored_ts = config.updated_at
    client_ts = body.updated_at
    if stored_ts.tzinfo is None:
        stored_ts = stored_ts.replace(tzinfo=UTC)
    if client_ts.tzinfo is None:
        client_ts = client_ts.replace(tzinfo=UTC)
    if stored_ts != client_ts:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="This scraper was changed elsewhere. Reload and re-apply your edits.",
        )

    # 4. In-flight guard (Codex P1): the worker re-reads the config at runtime, so
    #    editing while a job is active would corrupt that job's fields/deliver/
    #    enrichment output. Block until it finishes or is cancelled.
    #
    #    Start/edit race: the FOR UPDATE lock above (held until this txn commits)
    #    closes it for same-DB job creation. Every execution path inserts a `jobs`
    #    row that FK-references this config, and a child INSERT takes a FOR KEY SHARE
    #    lock on the parent row — which CONFLICTS with our FOR UPDATE. So a job can't
    #    be created mid-edit: a concurrent insert blocks until we commit (then it
    #    reads the NEW config), and a job created first is seen by the check below
    #    (→ 409). The plan's durable fix (snapshot the execution config onto the Job
    #    at creation) is still worthwhile for cross-cutting safety but is not needed
    #    to make THIS endpoint correct. Batch children (which the dispatcher inserts)
    #    are rejected at step 2b.
    active_job = (
        await db.execute(
            select(Job.id)
            .where(
                Job.scraper_config_id == scraper_id,
                Job.user_id == current_user.id,
                Job.status.in_(ACTIVE_STATUSES),
            )
            .limit(1)
        )
    ).first()
    if active_job is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                "Cannot edit while a job is running for this scraper. "
                "Wait for it to finish or cancel it, then try again."
            ),
        )

    fields_set = body.model_fields_set
    stored_deliver = dict(config.deliver or {})

    # 5. Resolve effective values: a provided field replaces, an omitted one keeps
    #    the stored value. Sub-objects are replace-whole (validated at the request
    #    boundary); deliver is merged so blank secrets survive.
    if "name" in fields_set:
        if not (body.name and body.name.strip()):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="name cannot be empty",
            )
        eff_name = body.name.strip()
    else:
        eff_name = config.name

    eff_fields = body.fields.model_dump() if body.fields is not None else config.fields
    eff_enrichment = body.enrichment.model_dump() if body.enrichment is not None else config.enrichment
    eff_schedule = body.schedule.model_dump() if body.schedule is not None else config.schedule
    eff_skip_trace = (
        bool(body.skip_trace_enabled)
        if ("skip_trace_enabled" in fields_set and body.skip_trace_enabled is not None)
        else bool(config.skip_trace_enabled)
    )
    eff_doc_types = body.doc_types if ("doc_types" in fields_set) else config.doc_types
    # Phase 3: OMITTED preserves the stored value (an old None config stays
    # grandfathered — editing it must not silently flip TOD off); PRESENT replaces it.
    # An EXPLICIT null is treated as omitted (None is not a user-selectable state), so a
    # `"include_living_owner_tod": null` PATCH cannot downgrade a False/True probate
    # config back to grandfathered/include-all without an explicit `true` opt-in (Codex P2).
    eff_include_living_owner_tod = effective_tod_on_update(
        "include_living_owner_tod" in fields_set,
        body.include_living_owner_tod,
        config.include_living_owner_tod,
    )

    if "deliver" in fields_set and body.deliver is not None:
        eff_deliver = _merge_deliver(stored_deliver, body.deliver).model_dump()
    else:
        eff_deliver = stored_deliver

    # 6. Re-validate the doc-type selection only when it actually changes — the
    #    connector/record_type are immutable and were validated at create, so
    #    re-checking them would falsely 422 an unrelated edit if the connector was
    #    later deactivated (Codex).
    if "doc_types" in fields_set and eff_doc_types is not None:
        _validate_doc_types(config.county, config.state, config.record_type, eff_doc_types)

    # Phase 3: reject the TOD toggle when newly set on a non-probate config
    # (record_type is immutable, so the stored type is authoritative).
    if "include_living_owner_tod" in fields_set:
        _validate_tod_toggle(config.record_type, body.include_living_owner_tod)

    # 7. Plan/tier gates on the ENABLE-DELTA only: block a PATCH that newly turns
    #    on a gated feature (so a downgraded user can't bypass tiers), but
    #    grandfather a feature that was already on (so they can still rename, etc.).
    stored_enrichment = config.enrichment if isinstance(config.enrichment, dict) else {}
    eff_enrichment_dict = eff_enrichment if isinstance(eff_enrichment, dict) else {}
    # Gate each outbound destination SEPARATELY (Codex P2): the webhook, the dialer
    # webhook, and a native dialer connector (e.g. phoneburner) each independently
    # send lead PII, so a downgraded user who already has one on must still be gated
    # when ADDING another — collapsing them into one boolean would let the new one
    # slip through and save a Business-only config the worker then refuses to run.
    webhook_added = bool(eff_deliver.get("webhook_url")) and not bool(stored_deliver.get("webhook_url"))
    dialer_url_added = bool(eff_deliver.get("dialer_webhook_url")) and not bool(stored_deliver.get("dialer_webhook_url"))
    dialer_native_added = bool(eff_deliver.get("dialer_type")) and not bool(stored_deliver.get("dialer_type"))
    skip_tracing_added = bool(eff_enrichment_dict.get("skip_tracing")) and not bool(
        stored_enrichment.get("skip_tracing")
    )
    # Mirror the enrichment toggle onto the column the worker actually reads,
    # but ONLY on the enable-delta. Mirroring the effective value would let an
    # unrelated PATCH (a rename) silently start paid lookups on a legacy config
    # that has the dead toggle stored true, which is the opposite of a fix.
    if skip_tracing_added:
        eff_skip_trace = True
    # Same enable-delta rule for the two new gates: only formats this PATCH
    # ADDS and a frequency it CHANGES are checked, so a downgraded account can
    # still rename a config that already exports JSON on a daily schedule, but
    # cannot add a second format or move to a frequency above its plan.
    stored_formats = {
        str(f).strip().lower() for f in (stored_deliver.get("formats") or []) if f
    }
    added_formats = {
        str(f).strip().lower() for f in (eff_deliver.get("formats") or []) if f
    } - stored_formats
    def _freq(value: object) -> str:
        # Normalized both sides. ScheduleConfig lowercases and trims on the way
        # in, but a row saved before that validator existed can hold "Daily",
        # and comparing it raw would read an unrelated PATCH as a frequency
        # CHANGE and refuse a grandfathered config on a field it never touched.
        return str(value or "manual").strip().lower()

    stored_frequency = (
        _freq((config.schedule or {}).get("frequency"))
        if isinstance(config.schedule, dict)
        else "manual"
    )
    eff_frequency = (
        _freq(eff_schedule.get("frequency")) if isinstance(eff_schedule, dict) else "manual"
    )
    frequency_changed = eff_frequency != stored_frequency
    _enforce_plan_feature_gates(
        current_user,
        has_webhook=webhook_added,
        has_dialer=dialer_url_added or dialer_native_added,
        skip_tracing=skip_tracing_added,
        skip_trace_enabled=eff_skip_trace and not bool(config.skip_trace_enabled),
        export_formats=added_formats,
        schedule_frequency=eff_frequency if frequency_changed else None,
    )

    # 8. Detect the changed fields (full value compare, incl. secret values so a
    #    secret-only replace still counts). A no-op PATCH must not bump the
    #    concurrency token or emit an audit record (Codex).
    changed_fields: list[str] = []
    if eff_name != config.name:
        changed_fields.append("name")
    if eff_fields != config.fields:
        changed_fields.append("fields")
    if eff_enrichment != config.enrichment:
        changed_fields.append("enrichment")
    if eff_schedule != config.schedule:
        changed_fields.append("schedule")
    if eff_deliver != stored_deliver:
        changed_fields.append("deliver")
    if eff_skip_trace != bool(config.skip_trace_enabled):
        changed_fields.append("skip_trace_enabled")
    if eff_doc_types != config.doc_types:
        changed_fields.append("doc_types")
    if eff_include_living_owner_tod != config.include_living_owner_tod:
        changed_fields.append("include_living_owner_tod")

    if not changed_fields:
        return ScraperConfigResponse.model_validate(config)

    # Build the audit detail BEFORE mutating: changed field names, plus old/new for
    # the small non-secret scalars. Dict fields (fields/enrichment/schedule/deliver)
    # are logged by name only — deliver carries write-only secrets that must never
    # be logged (Codex), and the others are verbose booleans/dates.
    audit_bits = [f"config_id={config.id}", "changed=" + ",".join(sorted(changed_fields))]
    if "name" in changed_fields:
        audit_bits.append(f"name={config.name!r}->{eff_name!r}")
    if "skip_trace_enabled" in changed_fields:
        audit_bits.append(f"skip_trace_enabled={bool(config.skip_trace_enabled)}->{eff_skip_trace}")
    if "doc_types" in changed_fields:
        audit_bits.append(f"doc_types={config.doc_types}->{eff_doc_types}")
    if "include_living_owner_tod" in changed_fields:
        audit_bits.append(
            f"include_living_owner_tod={config.include_living_owner_tod}"
            f"->{eff_include_living_owner_tod}"
        )
    audit_detail = " ".join(audit_bits)

    # 9. Apply, flush, refresh (so the response carries the new updated_at token).
    config.name = eff_name
    config.fields = eff_fields
    config.enrichment = eff_enrichment
    config.schedule = eff_schedule
    config.deliver = eff_deliver
    config.skip_trace_enabled = eff_skip_trace
    config.doc_types = eff_doc_types
    config.include_living_owner_tod = eff_include_living_owner_tod
    await db.flush()
    await db.refresh(config)
    await db.commit()  # before the history says it happened

    audit_log(request, "scraper_updated", current_user.id, audit_detail)
    return ScraperConfigResponse.model_validate(config)


@router.put("/{scraper_id}/csv-layout", response_model=ScraperConfigResponse)
async def set_scraper_csv_layout(
    scraper_id: str,
    body: CsvLayoutUpdate,
    request: Request,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> ScraperConfigResponse:
    """Switch one scraper's CSV export layout (legacy_v1 <-> crm_v1) atomically.

    Writes ONLY deliver.csv_layout; every other stored deliver key (secrets,
    emails, formats, webhooks, legacy keys PATCH would reject) stays untouched.
    Setting the value already stored is a no-op (no updated_at bump, no audit).
    """
    from src.db.models import Job

    await rate_limit(request, zone="writes", identifier=current_user.id)

    # Same owned + active load as update_scraper; FOR UPDATE serializes this write
    # against a concurrent edit or job insert (see update_scraper step 4).
    config = (
        await db.execute(
            select(ScraperConfig)
            .where(
                ScraperConfig.id == scraper_id,
                ScraperConfig.user_id == current_user.id,
                ScraperConfig.active,
            )
            .with_for_update()
        )
    ).scalar_one_or_none()
    if config is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Scraper not found")

    # A malformed stored deliver (not a JSON object) is refused WITHOUT writing: any
    # rebuild would drop settings this endpoint promises never to touch (Codex P1).
    if not isinstance(config.deliver, dict):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="This scraper's delivery settings need to be saved again before the layout can change.",
        )
    old_layout = config.deliver.get("csv_layout")
    # Asking for the layout it already has is a no-op, even for a batch child or
    # while a job runs: nothing changes, so there is nothing to refuse (Codex P2).
    if old_layout == body.csv_layout:
        return ScraperConfigResponse.model_validate(config)

    # A batch delivers ONE combined file built by the batch, which keeps the classic
    # layout; a per-child layout would never reach the customer.
    if config.batch_id is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                "This scraper belongs to a batch. Batch scrapes deliver one combined "
                "file and keep the classic CSV layout."
            ),
        )

    # The worker re-reads the config at runtime: switching mid-job would make that
    # job's initial and enriched exports carry different headers.
    active_job = (
        await db.execute(
            select(Job.id)
            .where(
                Job.scraper_config_id == scraper_id,
                Job.user_id == current_user.id,
                Job.status.in_(ACTIVE_STATUSES),
            )
            .limit(1)
        )
    ).first()
    if active_job is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                "A job is running for this scraper. Try again when it finishes "
                "so its files keep one consistent layout."
            ),
        )

    new_deliver = dict(config.deliver)
    new_deliver["csv_layout"] = body.csv_layout
    # A NEW dict object so SQLAlchemy detects the JSON change (in-place mutation of
    # a plain JSON column is not tracked); onupdate bumps updated_at on flush.
    config.deliver = new_deliver
    await db.flush()
    await db.refresh(config)
    await db.commit()  # before the history says it happened

    # Log allowlisted layout values only, never the deliver dict (it carries secrets)
    # and never an unexpected stored string (Codex P3).
    old_label = old_layout if old_layout in ("legacy_v1", "crm_v1") else "unset"
    audit_log(
        request, "scraper_updated", current_user.id,
        f"config_id={config.id} changed=deliver.csv_layout "
        f"csv_layout={old_label}->{body.csv_layout}",
    )
    return ScraperConfigResponse.model_validate(config)


# ─── Admin: County connector management ──────────────────────────────────────


@router.post(
    "/connectors",
    response_model=ConnectorResponse,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_admin_mfa)],
)
async def create_connector(
    body: ConnectorCreate,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_db, scope="function"),
) -> ConnectorResponse:
    """Add a new county connector. Agency plan only.

    Access (H2-P5): require_admin_mfa gates this route. Creating a connector is a
    state-changing admin op (it registers a new SSRF-allowlisted scrape target),
    so it demands a STEP-UP session — admin + enrolled MFA + a fresh, MFA-backed
    JWT (not an API key). Non-admins get 404; un-enrolled admins get 403
    admin_mfa_enrollment_required; a stale or non-MFA session gets 403
    admin_mfa_step_up_required. The inline is_admin check is gone — central
    dependency so the gate can't drift per-endpoint (Codex HIGH).

    For template-mode connectors, no per-county Python scraper code is needed — the
    registry detects the recorder-platform template from the portal URL. The URL
    must match a known platform (rejected with 400 otherwise).
    """
    # Check for duplicate
    result = await db.execute(
        select(CountyConnector).where(
            CountyConnector.county == body.county,
            func.upper(CountyConnector.state) == body.state.upper(),
        )
    )
    if result.scalar_one_or_none():
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Connector for {body.county}, {body.state} already exists",
        )

    # Validate base_url against SSRF objective rules (scheme + blocked IPs +
    # blocked hostnames) before persisting. require_allowlisted=False because
    # this route is the onboarding path for new county portals — by design
    # the host has not been seen before. We trust the admin caller for the
    # destination but still enforce the SSRF firewall, then register the
    # hostname so subsequent scrape calls (which use the strict default) pass.
    # If the admin chose http:// (typically because the portal's HTTPS 404s),
    # we additionally opt the host into the narrow HTTP allowlist so the
    # validator does not reject plaintext at runtime.
    if body.base_url:
        from urllib.parse import urlparse as _urlparse

        from src.api.middleware.security import (
            add_http_allowed_host,
            add_scrape_domain,
            validate_scraping_target,
        )
        try:
            validate_scraping_target(body.base_url, require_allowlisted=False)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Invalid base_url: {exc}",
            )
        parsed_base = _urlparse(body.base_url)
        new_host = (parsed_base.hostname or "").lower()
        if new_host:
            add_scrape_domain(new_host)
            if parsed_base.scheme == "http":
                add_http_allowed_host(new_host)

    # gis_endpoint is fetched server-side during enrichment (county_gis). Run it
    # through the SSRF firewall here too so a private/metadata endpoint can't be
    # persisted. require_allowlisted=False: GIS hosts are varied public ArcGIS
    # servers, not on the scrape allowlist — the resolve + blocked-IP checks are
    # the gate. (Fetch-time safe_get is the authoritative guard for any path.)
    if body.gis_endpoint:
        from src.api.middleware.security import validate_scraping_target
        try:
            validate_scraping_target(body.gis_endpoint, require_allowlisted=False, resolve=True)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Invalid gis_endpoint: {exc}",
            )

    # assessor_url is also fetched server-side (PACS enrichment), so
    # it must clear the same SSRF firewall as gis_endpoint before we persist
    # it. REDTEAM LOW N3 flagged that gis_endpoint/assessor_url were validated
    # (gis) but never stored, and assessor_url was neither validated nor
    # stored — dead input that silently dropped admin-supplied config.
    if body.assessor_url:
        from src.api.middleware.security import validate_scraping_target
        try:
            validate_scraping_target(body.assessor_url, require_allowlisted=False, resolve=True)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Invalid assessor_url: {exc}",
            )

    # This endpoint only creates template-mode connectors — it has no
    # scraper_class input, so it cannot configure a manual (code-backed) scraper.
    # Manual connectors are provisioned via migrations/seeds with an allowlisted
    # scraper_class. Reject manual mode here rather than persist an empty
    # scraper_class that would crash get_scraper_class() at scrape time.
    from src.scrapers.registry import has_template, is_template_mode
    if not is_template_mode(body.scraper_mode):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=(
                "Only template-mode connectors can be created via the API. "
                "Manual-mode connectors require a code-backed scraper class and are "
                "provisioned via a migration."
            ),
        )

    # Template-mode connectors resolve to a recorder-platform TEMPLATE by base_url.
    # Reject at creation if the URL matches no known template — otherwise the
    # connector would fail at scrape time with UnsupportedCountyError.
    # scraper_class stays empty: template resolution uses base_url (the template
    # branch returns before any scraper_class import).
    if not has_template(body.base_url):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=(
                "No scraper template matches this portal URL. Template-mode connectors "
                "require a recognized recorder platform (EagleWeb, AcclaimWeb, Tyler "
                "SelfService, LandmarkWeb, AVA Fidlar, Laserfiche, Skagit, iDocMarket)."
            ),
        )

    connector = CountyConnector(
        id=str(uuid.uuid4()),
        county=body.county,
        state=body.state.upper(),
        record_types=body.record_types,
        scraper_class="",
        scraper_mode="template",
        base_url=body.base_url,
        # REDTEAM LOW N3: persist the validated enrichment endpoints so the
        # validation isn't dead — enrichment reads these off the connector row.
        gis_endpoint=body.gis_endpoint,
        assessor_url=body.assessor_url,
    )
    db.add(connector)
    await db.flush()
    return ConnectorResponse.model_validate(connector)


@router.post("/{config_id}/jobs/{job_id}/dialer-replay")
async def replay_dialer_push(
    config_id: str,
    job_id: str,
    current_user: CurrentUser,
    request: Request,
    include_unknown: bool = False,
    db: AsyncSession = Depends(get_rls_db),
) -> dict:
    """Re-queue FAILED native-dialer (outbox) deliveries for a job.

    ``include_unknown`` also re-sends contacts whose worker died mid-send, which may
    already be in the dialer: off unless asked for.

    Native bulk-less dialers (e.g. PhoneBurner) deliver one contact per POST, so a
    job can finish with some contacts failed (rate-limit/401/outage). This resets
    only the failed rows to pending and re-runs the outbox drain — delivered rows
    are never re-pushed. The reset runs on the RLS app session (H1: the API holds
    app-role credentials only — no system session in the request path) with the
    explicit user_id filter kept as the suspenders.
    """
    from sqlalchemy import update

    from src.api.routes.jobs import _canonical_job_id
    from src.db.models import DialerDelivery, Job

    await rate_limit(request, zone="general", identifier=current_user.id)
    # Both path ids canonical: a malformed one is 404 "Job not found", never a uuid-cast
    # 500, and the outbox task and the response carry the canonical run id (follow-up A).
    config_id = _canonical_job_id(config_id)
    job_id = _canonical_job_id(job_id)

    job = (
        await db.execute(
            select(Job).where(
                Job.id == job_id,
                Job.user_id == current_user.id,
                Job.scraper_config_id == config_id,
            )
        )
    ).scalar_one_or_none()
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")

    reset = (
        await db.execute(
            update(DialerDelivery)
            .where(
                DialerDelivery.job_id == job_id,
                DialerDelivery.user_id == current_user.id,
                DialerDelivery.status.in_(
                    ("failed", "unknown") if include_unknown else ("failed",)),
            )
            .values(status="pending", last_error=None, touched_at=func.now())
        )
    ).rowcount
    await db.commit()
    reset = int(reset or 0)
    if reset:
        from src.workers.dialer_outbox import process_dialer_outbox
        # Not publish(): the rows are already committed as pending, and the sweep takes
        # 30 minutes to find them, so this waits out the broker's retries off the loop.
        await publish_durable(lambda: process_dialer_outbox.delay(job_id))
    return {"job_id": job_id, "replayed": reset}
