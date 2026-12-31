"""The /api/v1 application. main.py mounts ``public_api`` (the app behind its edge)."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import Depends, FastAPI
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel
from sqlalchemy import select
from starlette.exceptions import HTTPException as StarletteHTTPException

from src.api import public_keys as pk
from src.api.middleware.rate_limit import require_valid_bff_assertion, zone_limit
from src.api.quota_window import effective_plan
from src.api.v1.auth import Db, require_api_key
from src.api.v1.coverage import router as coverage_router
from src.api.v1.errors import CatchAll, PublicApiEdge, V1Error, http_error, validation_error
from src.api.v1.leads import router as leads_router
from src.api.v1.scraper_create import router as scraper_create_router
from src.api.v1.scrapers import router as scrapers_router
from src.api.v1.webhooks import router as webhooks_router
from src.db.models import ApiKey

app = FastAPI(
    title="BridgeLeads Public API",
    version="1.0.0",
    debug=False,
    docs_url=None, redoc_url=None, openapi_url=None,  # the spec is exported, not served
    redirect_slashes=False,
    dependencies=[Depends(require_valid_bff_assertion)],
)
app.add_middleware(CatchAll)
app.add_exception_handler(StarletteHTTPException, http_error)
app.add_exception_handler(RequestValidationError, validation_error)

app.include_router(coverage_router)
app.include_router(leads_router)
app.include_router(scrapers_router)
app.include_router(scraper_create_router)
app.include_router(webhooks_router)

public_api = PublicApiEdge(app)


class MeKey(BaseModel):
    id: str
    name: str
    prefix: str
    scopes: list[str]
    expires_at: datetime | None


class MeAccount(BaseModel):
    plan: str


class MeRateLimits(BaseModel):
    """Configured per-minute ceilings. A request also spends its client IP's budget."""
    key_read_per_minute: int
    key_write_per_minute: int
    account_per_minute: int


class MeResponse(BaseModel):
    key: MeKey
    account: MeAccount
    rate_limits: MeRateLimits


@app.get("/me", response_model=MeResponse)
async def me(auth: Annotated[pk.AuthenticatedKey, Depends(require_api_key())],
             db: Db) -> MeResponse:
    row = (await db.execute(
        select(ApiKey.id, ApiKey.name, ApiKey.key_id, ApiKey.expires_at)
        .where(ApiKey.id == auth.key_id, ApiKey.user_id == auth.user.id)
    )).one_or_none()
    if row is None:  # revoked and purged between the lookup and here
        raise V1Error(401, "invalid_api_key", "The API key is not valid.",
                      headers={"WWW-Authenticate": "Bearer"})
    return MeResponse(
        key=MeKey(id=str(row.id), name=row.name, prefix=f"{pk.TOKEN_PREFIX}{row.key_id}",
                  scopes=sorted(auth.scopes), expires_at=row.expires_at),
        account=MeAccount(plan=effective_plan(auth.user, auth.at)),
        rate_limits=MeRateLimits(key_read_per_minute=zone_limit("api_key_read")[0],
                                 key_write_per_minute=zone_limit("api_key_write")[0],
                                 account_per_minute=zone_limit("account")[0]),
    )
