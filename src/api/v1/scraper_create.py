"""POST /api/v1/scrapers (scrapers:write). P3c-2c-2.

Creates a scraper the API itself can run: manual, no delivery, no contact lookups. The
body holds only settings that change what a run collects; anything else is refused, so a
key can never set a webhook, an email, a dialer or a paid lookup. The checks and the row
are the dashboard's own (routes/scrapers._build_scraper_config), judged on the plan in
force at the request and always enforced.

Idempotency-Key is required (migration 194): a repeat of the same request returns the
scraper it created, as it is now; the key with another request is refused.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import date
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import AfterValidator, BaseModel, BeforeValidator, Field, StrictBool, model_validator
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from src.api import public_keys as pk
from src.api.entitlements import PAUSED_REASON_ENTITLEMENT
from src.api.middleware.rate_limit import rate_limit
from src.api.quota_window import effective_plan
from src.api.routes.auth_helpers.registration import _integrity_error_fields
from src.api.v1.auth import _LIMIT_BOUND_S, Db, require_api_key, still_allowed
from src.api.v1.errors import V1Error, statement_deadline
from src.api.v1.scrapers import (
    IdempotencyKey,
    Scraper,
    _scrapers,
    api_runnable,
    one_idempotency_key,
)
from src.config.constants import ALL_RECORD_TYPES
from src.db.models import ScraperConfig

router = APIRouter()

_KEY_INDEX = "uq_scraper_configs_user_idempotency_key"
_ISO_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")


def _iso_date(value):
    """Only a YYYY-MM-DD string: pydantic alone would also take timestamps and numbers."""
    if not isinstance(value, str) or not _ISO_DATE.fullmatch(value):
        raise ValueError("expected YYYY-MM-DD")
    return value


def _sane_year(value: date) -> date:
    if not 1900 <= value.year <= 2099:
        raise ValueError("year out of range")
    return value


def _name(value: str) -> str:
    value = value.strip()
    if not value or not value.isprintable():
        raise ValueError("name must be printable text")
    return value


def _unique_sorted(value: list[str]) -> list[str]:
    if len(set(value)) != len(value):
        raise ValueError("duplicate document type")
    return sorted(value)


IsoDate = Annotated[date, BeforeValidator(_iso_date), AfterValidator(_sane_year)]


class ScraperCreate(BaseModel):
    model_config = {"extra": "forbid"}

    name: Annotated[str, AfterValidator(_name)] = Field(min_length=1, max_length=120)
    county: Annotated[str, AfterValidator(lambda v: v.strip().lower())] = Field(
        max_length=64, pattern=r"^[A-Za-z][A-Za-z _'.-]*$",
        description="As GET /counties lists it.")
    state: Annotated[str, AfterValidator(str.upper)] = Field(pattern=r"^[A-Za-z]{2}$")
    record_type: str = Field(max_length=32, description="As GET /record-types lists it.")
    doc_types: Annotated[list[Annotated[str, Field(min_length=1, max_length=64)]],
                         AfterValidator(_unique_sorted)] | None = Field(
        default=None, min_length=1, max_length=10,
        description="pre_foreclosure only: narrow to these document types, where the "
                    "county supports it. Omit for all.")
    include_living_owner_tod: StrictBool | None = Field(
        default=None, description="probate only: include transfer-on-death deeds of living "
                                  "owners. Default false.")
    date_range: Literal["rolling_90", "since_last_run", "custom"] = Field(
        default="rolling_90",
        description="What each run covers. rolling_90: the last 90 days (about 18 months for "
                    "tax_delinquent). since_last_run: from the day after the last covered day, "
                    "or the last 30 days on the first run. custom: date_from to date_to "
                    "(years 1900 to 2099). trustee_sale reads only the length of the range, "
                    "as how many days ahead to look for auctions; a one-day range returns "
                    "every upcoming auction. A county that limits the span gets the most "
                    "recent part; the run shows its dates.")
    date_from: IsoDate | None = Field(default=None, description="custom only, YYYY-MM-DD.")
    date_to: IsoDate | None = Field(default=None, description="custom only, YYYY-MM-DD.")

    @model_validator(mode="after")
    def _dates_match_the_range(self) -> ScraperCreate:
        if self.date_range != "custom":
            if self.date_from or self.date_to:
                raise ValueError("date_from and date_to need date_range custom")
        elif self.date_from is None or self.date_to is None or self.date_from > self.date_to:
            raise ValueError("custom needs date_from on or before date_to")
        return self

    def fingerprint(self) -> str:
        """sha256 of the normalized request: an omitted field equals its default."""
        payload = json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode()).hexdigest()


_REFUSALS = {  # routes/scrapers.ScraperCreateRefusal codes
    "connector_unavailable": "No active source covers this county and state. See GET /counties.",
    "record_type_unsupported": "This county does not offer this record type. See GET /counties.",
    "invalid_doc_types": "These document types are not available for this scraper.",
    "invalid_tod_toggle": "include_living_owner_tod is only valid for probate.",
}


def _refusal(exc: HTTPException) -> HTTPException:
    """The dashboard's create refusal as a fixed v1 error, never its sentence (it quotes
    the request, supported types, upgrade copy)."""
    code = getattr(exc, "code", None)
    if exc.status_code == 422 and code in _REFUSALS:
        return V1Error(422, code, _REFUSALS[code])
    if exc.status_code == 402:
        return V1Error(402, "not_entitled", "Your current plan does not include this scraper, "
                                            "or its county limit is reached.")
    if exc.status_code >= 500:
        return exc  # the v1 5xx handler answers with generic text
    return V1Error(exc.status_code, "scraper_refused", "This scraper cannot be created.")


async def _replay(db, user_id: str, key: str, fingerprint: str) -> ScraperConfig | None:
    """The scraper this account already created with ``key``; None when there is none."""
    async with statement_deadline(db):
        config = (await db.execute(select(ScraperConfig).where(
            ScraperConfig.user_id == user_id, ScraperConfig.idempotency_key == key,
        ).execution_options(populate_existing=True))).scalar_one_or_none()
    if config is None:
        return None
    if config.request_fingerprint != fingerprint:
        raise V1Error(422, "idempotency_key_reused",
                      "This Idempotency-Key was already used for a different scraper request.")
    if not config.active and config.paused_reason == PAUSED_REASON_ENTITLEMENT:
        raise V1Error(409, "scraper_paused",
                      "The scraper this Idempotency-Key created is paused by your current plan.")
    if not config.active:
        raise V1Error(409, "scraper_deleted",
                      "The scraper this Idempotency-Key created has since been deleted.")
    return config


async def _create(db, auth: pk.AuthenticatedKey, body: ScraperCreate, request: Request,
                  key: str, fingerprint: str) -> tuple[ScraperConfig, bool]:
    """(scraper, replayed)."""
    from src.api.routes.scrapers import _audit_config, _build_scraper_config
    from src.api.schemas import ScraperConfigCreate

    user_id = auth.user.id  # plain value: a rollback expires auth.user
    if (found := await _replay(db, user_id, key, fingerprint)) is not None:
        return found, True
    await db.commit()  # no transaction is held while waiting on Redis
    # The dashboard's own per-account budget, on top of the key's: more keys buy no more
    # creates. A replay above does not spend it.
    try:
        await rate_limit(request, zone="writes", identifier=user_id, bound=_LIMIT_BOUND_S)
    except HTTPException as exc:
        # The same request's twin may have committed while this one waited.
        if exc.status_code == 429 and (
                found := await _replay(db, user_id, key, fingerprint)) is not None:
            return found, True
        raise

    schedule = {"frequency": "manual", "date_range_mode": body.date_range}
    if body.date_range == "custom":
        schedule |= {"date_from": body.date_from.isoformat(), "date_to": body.date_to.isoformat()}
    try:
        async with statement_deadline(db):
            await still_allowed(db, auth, "scrapers:write")
            config = await _build_scraper_config(
                db, auth.user,
                ScraperConfigCreate(
                    name=body.name, county=body.county, state=body.state,
                    record_type=body.record_type, schedule=schedule, doc_types=body.doc_types,
                    include_living_owner_tod=body.include_living_owner_tod),
                request,
                plan=effective_plan(auth.user, auth.at), require_enforcement=True,
                idempotency_key=key, request_fingerprint=fingerprint)
    except HTTPException as exc:
        raise _refusal(exc) from None
    except IntegrityError as exc:
        # Only this key's index means "the same request's twin committed first".
        fields = _integrity_error_fields(exc)
        if fields.get("sqlstate") != "23505" or _KEY_INDEX not in (fields.get("constraint_name") or ""):
            raise
        await db.rollback()
        found = await _replay(db, user_id, key, fingerprint)
        if found is None:
            raise RuntimeError("scraper key index fired but no keyed scraper is visible") from None
        await db.refresh(auth.user)
        return found, True
    if not api_runnable(config):
        raise RuntimeError("the public API built a scraper it could not run")  # rolls back
    await db.commit()
    _audit_config(request, "scraper_created", user_id, config)
    return config, False


@router.post("/scrapers", response_model=Scraper, status_code=201,
             responses={200: {"model": Scraper, "description": "A replay: the scraper this "
                              "Idempotency-Key already created, as it is now."}})
async def create_scraper(
    body: ScraperCreate,
    request: Request,
    response: Response,
    auth: Annotated[pk.AuthenticatedKey, Depends(require_api_key("scrapers:write"))],
    db: Db,
    idempotency_key: IdempotencyKey,
) -> Scraper:
    """Create a scraper that runs only when started (POST /scrapers/{id}/runs) and only
    collects leads. No run starts here. 201 for a new scraper, 200 for a replay."""
    one_idempotency_key(request)
    if body.record_type not in ALL_RECORD_TYPES:
        raise V1Error(422, "invalid_record_type", "Unknown record_type.")
    config, replayed = await _create(db, auth, body, request, idempotency_key, body.fingerprint())
    async with statement_deadline(db):  # per transaction: each phase sets its own
        out = (await _scrapers(db, auth, [config]))[0]
    if replayed:
        response.status_code = 200
    return out
