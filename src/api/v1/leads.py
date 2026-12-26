"""GET /api/v1/leads and /api/v1/leads/{lead_id} (P3b, leads:read).

The account's delivered leads (src/api/delivered_leads.py): exactly what the dashboard
lists as each finished run's new leads. Read-only: nothing bills, reserves quota or
queues a lookup.

Newest delivery first, then id. Cursors walk a LIVE feed: a lead delivered later (a late
release, a new run) appears at the front, never in pages already read. To sync, read
from the newest page down to the last lead you have, keyed by lead id (upsert), and poll
with an overlapping ``delivered_after`` window: delivery time is when a lead became
deliverable, and commits are not ordered by it, so a strict watermark can miss one.
A later change to a lead (owner found, contacts looked up, a privacy removal) does not
move its delivery time.

Contacts (stored skip-trace phones and emails) need the contacts:read scope as well and
``include_contacts=true``; only what a past lookup already stored is returned.
"""

from __future__ import annotations

import uuid
from datetime import date, datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from pydantic import AwareDatetime, BaseModel, Field, ValidationError
from sqlalchemy import func, literal, tuple_

from src.api import public_keys as pk
from src.api.cursors import InvalidCursorError, decode_cursor, encode_cursor
from src.api.delivered_leads import delivered_at_expr, delivered_leads
from src.api.schemas import ResultRow
from src.api.v1.auth import Db, require_api_key
from src.api.v1.errors import V1Error, statement_deadline
from src.config.constants import ALL_RECORD_TYPES
from src.db.models import Job, Result, ScraperConfig
from src.utils.owner_basis import owner_name_basis
from src.utils.owner_pending import is_king_run, is_king_tax, owner_name_pending

router = APIRouter()

# The read that orders an account's whole delivered history cannot use an index yet
# (delivered time spans two tables). shortcut: bounded by statement_deadline and the
# API's off switch; upgrade to a stored results.delivered_at column with
# (user_id, delivered_at, id) indexed before large accounts use the API.

_ROW_COLUMNS = (
    Result.id, Result.job_id, Result.date_recorded, Result.party_name, Result.heirs,
    Result.legal_description, Result.doc_type, Result.parcel_id, Result.property_address,
    Result.mailing_address, Result.enrichment_data, Result.delinquent_amount,
    Result.delinquent_bill_year, Result.property_state, Result.owner_state,
    Result.absentee_owner, Result.out_of_state_owner, Result.auction_date,
    Result.default_amount, Result.created_at,
    Job.scraper_config_id, ScraperConfig.county, ScraperConfig.state, ScraperConfig.record_type,
)
_CONTACT_COLUMNS = (Result.phone, Result.phone_type, Result.email, Result.phones,
                    Result.emails, Result.skip_trace_status)


class Phone(BaseModel):
    number: str
    type: str | None


class Contacts(BaseModel):
    """Stored by a past skip-trace lookup; empty lists when it found nothing or none ran."""
    phones: list[Phone]
    emails: list[str]
    skip_trace_status: str


class Lead(BaseModel):
    id: str
    run_id: str
    scraper_id: str
    county: str
    state: str
    record_type: str
    delivered_at: datetime
    date_recorded: str | None = Field(
        description="As the source gives it. Null when the source gave only an auction date.")
    doc_type: str | None
    party_name: str | None
    owner_name_pending: bool = Field(
        description="King tax only: the owner name is still being looked up, not absent.")
    heirs: str | None
    legal_description: str | None
    parcel_id: str | None
    located_parcel_id: str | None = Field(
        description="A parcel found by map point when the source gave none (not parcel_id).")
    property_address: str | None
    mailing_address: str | None
    property_state: str | None
    owner_state: str | None
    absentee_owner: bool | None
    out_of_state_owner: bool | None
    delinquent_amount: float | None
    delinquent_bill_year: int | None
    tax_balance_as_of: date | None = Field(
        description="King tax only: the day the county published this balance.")
    tax_balance_status: str | None = Field(
        description="King tax only: Current, Out of date, or Date not recorded. "
                    "Only a Current balance may be read as owed now.")
    tax_payment_status: str | None = Field(
        description="King tax only: Unpaid, Paid, or Not confirmed (the balance is not Current).")
    tax_state: str | None = Field(
        description="King tax only: Not yet due; Past due; Past due, more than one year; "
                    "In tax foreclosure; Tax auction scheduled; Past tax sale date; or Paid.")
    tax_sale_date: date | None = Field(
        description="King tax only: the county's sale date, when the parcel is in its foreclosure filing.")
    owner_name_basis: str | None = Field(
        description="King only: whether party_name is the taxpayer on the county tax account or a name "
                    "in the recorded filing. Never a confirmed legal owner.")
    auction_date: date | None
    default_amount: float | None
    contacts: Contacts | None = Field(
        default=None, description="Only with include_contacts=true and the contacts:read scope.")


class LeadList(BaseModel):
    data: list[Lead]
    has_more: bool
    next_cursor: str | None


def _contacts(row) -> Contacts:
    shown = ResultRow.model_validate({  # the dashboard's own contact cleanup (max 3 each)
        "id": row.id, "date_recorded": None, "party_name": None, "heirs": None,
        "legal_description": None, "parcel_id": None, "property_address": None,
        "mailing_address": None, "enrichment_data": None, "created_at": row.created_at,
        "phones": row.phones, "emails": row.emails})  # validators drop malformed entries
    if row.phones is not None:
        phones = [Phone(number=p.number, type=p.type) for p in shown.phones or []]
    else:  # legacy rows stored only the primary
        phones = [Phone(number=row.phone.strip(), type=row.phone_type)] \
            if isinstance(row.phone, str) and row.phone.strip() else []
    if row.emails is not None:
        emails = list(shown.emails or [])
    else:
        emails = [row.email.strip()] if isinstance(row.email, str) and row.email.strip() else []
    return Contacts(phones=phones, emails=emails, skip_trace_status=row.skip_trace_status)


def _lead(row, with_contacts: bool) -> Lead:
    # Through the dashboard's row model: the same entity cleanup, internal-key stripping,
    # auction-date stand-in and located parcel as the Results page. A non-object
    # enrichment value carries none of those, so it is dropped rather than failing the page.
    enrichment = row.enrichment_data if isinstance(row.enrichment_data, dict) else None
    try:
        shown = ResultRow.model_validate({
            "id": row.id, "date_recorded": row.date_recorded, "party_name": row.party_name,
            "heirs": row.heirs, "legal_description": row.legal_description,
            "doc_type": row.doc_type, "parcel_id": row.parcel_id,
            "property_address": row.property_address, "mailing_address": row.mailing_address,
            "enrichment_data": enrichment, "created_at": row.created_at})
    except ValidationError:
        # Never let the row's values (names, addresses) reach a log: the error text would.
        raise RuntimeError(f"lead {row.id} could not be projected") from None
    return Lead(
        id=str(row.id), run_id=str(row.job_id), scraper_id=str(row.scraper_config_id),
        county=(row.county or "").lower(), state=(row.state or "").upper(),
        record_type=row.record_type, delivered_at=row.delivered_at,
        date_recorded=None if shown.date_is_auction_date else shown.date_recorded,
        doc_type=shown.doc_type, party_name=shown.party_name,
        owner_name_pending=is_king_tax(row.county, row.record_type) and owner_name_pending(
            shown.party_name, shown.parcel_id, shown.enrichment_data),
        heirs=shown.heirs, legal_description=shown.legal_description,
        parcel_id=shown.parcel_id, located_parcel_id=shown.located_parcel_id,
        property_address=shown.property_address, mailing_address=shown.mailing_address,
        property_state=row.property_state, owner_state=row.owner_state,
        absentee_owner=row.absentee_owner, out_of_state_owner=row.out_of_state_owner,
        delinquent_amount=row.delinquent_amount, delinquent_bill_year=row.delinquent_bill_year,
        tax_balance_as_of=shown.tax_balance_as_of, tax_balance_status=shown.tax_balance_status,
        tax_payment_status=shown.tax_payment_status, tax_state=shown.tax_state,
        tax_sale_date=shown.tax_sale_date,
        owner_name_basis=owner_name_basis(
            shown.party_name, enrichment, king=is_king_run(row.county, row.state)),
        auction_date=row.auction_date, default_amount=row.default_amount,
        contacts=_contacts(row) if with_contacts else None,
    )


def _contacts_allowed(auth: pk.AuthenticatedKey, include_contacts: bool) -> bool:
    # require_api_key(contacts_param=True) already refused this before any lead query or
    # account charge; checked again here so the projection can never outrun the scope.
    if include_contacts and "contacts:read" not in auth.scopes:
        raise V1Error(403, "insufficient_scope", "This API key lacks the contacts:read scope.")
    return include_contacts


async def _run(db, query):
    async with statement_deadline(db):
        return (await db.execute(query)).all()


@router.get("/leads", response_model=LeadList, response_model_exclude_none=False)
async def list_leads(
    auth: Annotated[pk.AuthenticatedKey,
                    Depends(require_api_key("leads:read", contacts_param=True))],
    db: Db,
    county: Annotated[str | None, Query(min_length=1, max_length=64,
                                        pattern=r"^[A-Za-z][A-Za-z _'.-]*$")] = None,
    state: Annotated[str | None, Query(pattern=r"^[A-Za-z]{2}$")] = None,
    record_type: Annotated[str | None, Query(max_length=32)] = None,
    run_id: uuid.UUID | None = None,
    delivered_after: Annotated[AwareDatetime | None, Query(
        description="Exclusive. Overlap it with your last poll; upsert by lead id.")] = None,
    delivered_before: Annotated[AwareDatetime | None, Query(description="Exclusive.")] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    cursor: Annotated[str | None, Query(max_length=200)] = None,
    include_contacts: bool = False,
) -> LeadList:
    with_contacts = _contacts_allowed(auth, include_contacts)
    if record_type is not None and record_type not in ALL_RECORD_TYPES:
        raise V1Error(422, "invalid_record_type", "Unknown record_type.")
    for bound in (delivered_after, delivered_before):
        if bound is not None and not 1900 <= bound.year <= 2099:
            raise V1Error(422, "invalid_delivered_range", "Delivery times run 1900 to 2099.")
    before = None
    if cursor is not None:
        try:
            before = decode_cursor(cursor)
        except InvalidCursorError:
            raise V1Error(422, "invalid_cursor", "The cursor is not valid.") from None
    delivered = delivered_at_expr()
    columns = _ROW_COLUMNS + (_CONTACT_COLUMNS if with_contacts else ())
    query = delivered_leads(auth.user.id, auth.at.date(), *columns)
    if county is not None:
        query = query.where(func.lower(ScraperConfig.county) == county.lower())
    if state is not None:
        query = query.where(func.upper(ScraperConfig.state) == state.upper())
    if record_type is not None:
        query = query.where(ScraperConfig.record_type == record_type)
    if run_id is not None:
        query = query.where(Job.id == str(run_id))
    if delivered_after is not None:
        query = query.where(delivered > delivered_after)
    if delivered_before is not None:
        query = query.where(delivered < delivered_before)
    if before is not None:
        when, row_id = before
        query = query.where(tuple_(delivered, Result.id) < tuple_(
            literal(when, Job.finished_at.type), literal(row_id, Result.id.type)))
    rows = await _run(db, query.order_by(delivered.desc(), Result.id.desc()).limit(limit + 1))
    has_more = len(rows) > limit
    rows = rows[:limit]
    return LeadList(
        data=[_lead(r, with_contacts) for r in rows],
        has_more=has_more,
        next_cursor=encode_cursor(rows[-1].delivered_at, str(rows[-1].id)) if has_more else None,
    )


@router.get("/leads/{lead_id}", response_model=Lead)
async def get_lead(
    lead_id: uuid.UUID,
    auth: Annotated[pk.AuthenticatedKey,
                    Depends(require_api_key("leads:read", contacts_param=True))],
    db: Db,
    include_contacts: bool = False,
) -> Lead:
    with_contacts = _contacts_allowed(auth, include_contacts)
    columns = _ROW_COLUMNS + (_CONTACT_COLUMNS if with_contacts else ())
    rows = await _run(db, delivered_leads(auth.user.id, auth.at.date(), *columns)
                      .where(Result.id == str(lead_id)))
    if not rows:
        raise V1Error(404, "lead_not_found", "No delivered lead with that id.")
    return _lead(rows[0], with_contacts)
