"""GET /api/v1/counties, /api/v1/record-types, /api/v1/usage (P3a).

Coverage is resolved with the worker's own rule (registry.pick_connector): for each
county and record type, the connector a run would use, offered only when that one
connector is healthy or degraded. A county's other rows never stand in for it, so the
API never advertises a connector a run would not use. Connector internals (URLs,
scraper classes, ids, probe times) never leave this module.

``connector_status`` is the health of the connector serving the type, not a promise
about the type: ``healthy`` = it passed its availability checks; ``degraded`` = it is
available but checks could not show reliable output, so a run may find nothing.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field
from sqlalchemy import func, select

from src.api import public_keys as pk
from src.api.quota_window import effective_plan
from src.api.v1.auth import Db, require_api_key
from src.config.constants import (
    ALL_RECORD_TYPES,
    RECORD_TYPES_BY_PLAN,
    normalize_plan,
    record_type_label,
)
from src.db.models import CountyConnector
from src.scrapers.registry import pick_connector

router = APIRouter()

_OFFERED = ("healthy", "degraded")
Status = Literal["healthy", "degraded"]


async def resolve_coverage(db, state: str | None = None) -> dict[tuple[str, str], dict[str, str]]:
    """{(STATE, county): {record_type: connector_status}} for every offered pair."""
    query = select(CountyConnector).where(CountyConnector.active)
    if state is not None:
        query = query.where(func.upper(CountyConnector.state) == state.upper())
    groups: dict[tuple[str, str], list] = {}
    for c in (await db.execute(query)).scalars():
        groups.setdefault(((c.state or "").upper(), (c.county or "").lower()), []).append(c)
    coverage: dict[tuple[str, str], dict[str, str]] = {}
    for where, connectors in groups.items():
        offered = {}
        for record_type in sorted(ALL_RECORD_TYPES):  # never a slug only a JSON row names
            serving = pick_connector(connectors, record_type)
            if serving is not None and serving.health_status in _OFFERED:
                offered[record_type] = serving.health_status
        if offered:
            coverage[where] = offered
    return coverage


class CountyRecordType(BaseModel):
    record_type: str
    label: str
    connector_status: Status = Field(description=(
        "Health of the connector a run of this type uses, not a promise about the type. "
        "healthy: it passed its availability checks (records are still not guaranteed). "
        "degraded: it is available but checks could not show reliable output; a run may "
        "find nothing."))


class County(BaseModel):
    county: str
    state: str
    record_types: list[CountyRecordType]


class CountyList(BaseModel):
    data: list[County]


@router.get("/counties", response_model=CountyList)
async def counties(
    _auth: Annotated[pk.AuthenticatedKey, Depends(require_api_key("coverage:read"))],
    db: Db,
    state: Annotated[str | None, Query(pattern=r"^[A-Za-z]{2}$")] = None,
) -> CountyList:
    coverage = await resolve_coverage(db, state)
    return CountyList(data=[
        County(county=county, state=st, record_types=[
            CountyRecordType(record_type=rt, label=record_type_label(rt), connector_status=status)
            for rt, status in sorted(types.items())])
        for (st, county), types in sorted(coverage.items())
    ])


class RecordType(BaseModel):
    record_type: str
    label: str
    included_in_plan: bool
    county_count: int


class RecordTypeList(BaseModel):
    data: list[RecordType]


@router.get("/record-types", response_model=RecordTypeList)
async def record_types(
    auth: Annotated[pk.AuthenticatedKey, Depends(require_api_key("coverage:read"))],
    db: Db,
) -> RecordTypeList:
    coverage = await resolve_coverage(db)
    included = RECORD_TYPES_BY_PLAN.get(effective_plan(auth.user, auth.at), frozenset())
    return RecordTypeList(data=[
        RecordType(record_type=rt, label=record_type_label(rt), included_in_plan=rt in included,
                   county_count=sum(rt in types for types in coverage.values()))
        for rt in sorted(ALL_RECORD_TYPES)
    ])


class RunEligibility(BaseModel):
    """Clients branch on ``code`` (frozen | ended | over_limit), never on ``message``.
    ``resumes_at`` only for an over_limit account whose quota resets by itself."""
    can_run: bool
    code: Literal["frozen", "ended", "over_limit"] | None
    message: str | None
    resumes_at: datetime | None


class Usage(BaseModel):
    """A snapshot: each billable action checks the account again when it runs.
    records_limit -1 = unlimited (records_remaining is then null). next_reset_at null =
    no automatic reset (paid access ends at entitlement_ends_at)."""
    plan: str
    records_used: int
    records_limit: int
    records_remaining: int | None
    period_start: datetime
    next_reset_at: datetime | None
    pending_plan: str | None
    pending_records_limit: int | None
    entitlement_ends_at: datetime | None
    run_eligibility: RunEligibility


@router.get("/usage", response_model=Usage)
async def usage(
    auth: Annotated[pk.AuthenticatedKey, Depends(require_api_key("usage:read"))],
) -> Usage:
    from src.api.routes.billing import usage_view

    now = auth.at
    view = usage_view(auth.user, now)
    eligibility = view["run_eligibility"]
    return Usage(
        plan=effective_plan(auth.user, now),
        records_used=view["records_used"],
        records_limit=view["records_limit"],
        records_remaining=view["records_remaining"],
        period_start=view["period_start"],
        next_reset_at=view["next_reset_at"],
        pending_plan=normalize_plan(view["pending_plan"]) if view["pending_plan"] else None,
        pending_records_limit=view["pending_records_limit"],
        entitlement_ends_at=view["entitlement_ends_at"],
        run_eligibility=RunEligibility(can_run=eligibility.can_run, code=eligibility.code,
                                       message=eligibility.message,
                                       resumes_at=eligibility.resumes_at),
    )
