"""GET /api/v1/counties, /record-types, /usage (P3a). Real Postgres and Redis.

Coverage rows are made in the made-up state ZZ and removed afterwards, so the real
connector rows the migrations seed never affect an assertion.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from sqlalchemy import delete, select, update

from src.api import public_keys as pk
from src.config import settings
from src.config.constants import ALL_RECORD_TYPES
from src.db.models import ApiKey, CountyConnector, User
from src.db.session import AsyncSessionLocal

pytestmark = pytest.mark.asyncio

_T0 = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture(autouse=True)
def enabled(monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", True)


@pytest_asyncio.fixture
async def zz(db):
    """add(county, record_types, health, ...) -> a ZZ connector row; removes only its own."""
    made: list[str] = []

    async def add(county, record_types, health, *, age_days=0, active=True, cid=None):
        cid = cid or str(uuid.uuid4())
        db.add(CountyConnector(
            id=cid, county=county, state="zz", record_types=record_types, health_status=health,
            active=active, scraper_class="internal.Secret", base_url="https://internal.example",
            assessor_url="https://assessor.internal", created_at=_T0 + timedelta(days=age_days)))
        await db.commit()
        made.append(cid)
    yield add
    await db.rollback()
    await db.execute(delete(CountyConnector).where(CountyConnector.id.in_(made)))
    await db.commit()


async def _key(db, user, scopes=("coverage:read", "usage:read")) -> dict[str, str]:
    _, token = await pk.mint_key(db, user.id, name="ci", scopes=list(scopes),
                                 session_generation=int(user.credential_generation or 0))
    await db.commit()
    return {"Authorization": f"Bearer {token}"}


async def test_counties_offer_only_what_a_run_would_use(client, db, business_user, zz):
    await zz("alpha", ["probate", "divorce"], "healthy")
    await zz("Alpha", ["code_violation"], "degraded", age_days=1)     # same county, any case
    await zz("beta", ["probate"], "down")                             # the one a run would use
    await zz("beta", ["probate"], "healthy", age_days=1)              # never stands in for it
    await zz("gamma", ["eviction", "made_up"], "healthy")             # nothing public
    await zz("delta", ["probate"], "unknown")
    await zz("eps", ["probate"], "healthy", active=False)
    auth = await _key(db, business_user)
    r = await client.get("/api/v1/counties?state=zz", headers=auth)
    assert r.status_code == 200, r.text
    assert r.json() == {"data": [{"county": "alpha", "state": "ZZ", "record_types": [
        {"record_type": "code_violation", "label": "Code Violation", "connector_status": "degraded"},
        {"record_type": "divorce", "label": "Divorce", "connector_status": "healthy"},
        {"record_type": "probate", "label": "Probate", "connector_status": "healthy"},
    ]}]}
    for leak in ("internal", "Secret", "assessor", "base_url", "created_at", "id"):
        assert leak not in r.text


async def test_selection_ties_case_and_inactive_rows(client, db, business_user, zz):
    low, high = "00000000-0000-4000-8000-000000000001", "ffffffff-ffff-4fff-8fff-fffffffffffe"
    await zz("tie", ["probate"], "healthy", cid=high)          # same instant: the lower id wins
    await zz("tie", ["probate"], "down", cid=low)
    await zz("case", ["PROBATE"], "degraded")                   # slugs match case-insensitively
    await zz("shadow", ["probate"], "down", active=False)       # an inactive older row never
    await zz("shadow", ["probate"], "healthy", age_days=3)      # shadows the active one
    r = await client.get("/api/v1/counties?state=zz", headers=await _key(db, business_user))
    by_county = {c["county"]: c["record_types"] for c in r.json()["data"]}
    assert "tie" not in by_county
    assert by_county["case"] == [{"record_type": "probate", "label": "Probate",
                                  "connector_status": "degraded"}]
    assert by_county["shadow"][0]["connector_status"] == "healthy"


async def test_the_state_filter(client, db, business_user, zz):
    await zz("alpha", ["probate"], "healthy")
    auth = await _key(db, business_user)
    for bad in ("Z", "ZZZ", "Z1", "ＺＺ", " zz"):
        r = await client.get("/api/v1/counties", params={"state": bad}, headers=auth)
        assert r.status_code == 422, bad
        assert r.json()["error"]["details"][0]["loc"] == ["query", "state"]
    assert (await client.get("/api/v1/counties?state=ZZ", headers=auth)).json()["data"]
    assert (await client.get("/api/v1/counties?state=QQ", headers=auth)).json() == {"data": []}
    every = (await client.get("/api/v1/counties", headers=auth)).json()["data"]
    assert {"county": "alpha", "state": "ZZ", "record_types": [
        {"record_type": "probate", "label": "Probate", "connector_status": "healthy"}]} in every


async def test_record_types_count_the_same_coverage(client, db, business_user, zz):
    before = {t["record_type"]: t["county_count"] for t in (await client.get(
        "/api/v1/record-types", headers=await _key(db, business_user))).json()["data"]}
    await zz("alpha", ["probate", "divorce"], "healthy")
    await zz("beta", ["probate"], "degraded")
    await zz("gamma", ["probate"], "down")
    r = await client.get("/api/v1/record-types", headers=await _key(db, business_user))
    data = r.json()["data"]
    assert [t["record_type"] for t in data] == sorted(ALL_RECORD_TYPES)
    after = {t["record_type"]: t["county_count"] for t in data}
    assert after["probate"] - before["probate"] == 2
    assert after["divorce"] - before["divorce"] == 1
    assert after["trustee_sale"] == before["trustee_sale"]
    assert all(t["included_in_plan"] for t in data)  # business: every type
    assert set(data[0]) == {"record_type", "label", "included_in_plan", "county_count"}


_FUTURE = timedelta(days=10)


@pytest.mark.parametrize("case", ["fresh", "used", "unlimited", "over_limit",
                                  "future_downgrade", "agency_due_downgrade", "frozen"])
async def test_usage_is_the_dashboards_numbers(client, db, business_user, case):
    now = datetime.now(UTC)
    values = {
        "fresh": {},
        "used": {"records_used": 1234},
        "unlimited": {"plan": "agency", "records_limit": -1, "records_used": 77},
        "over_limit": {"records_used": 6000, "records_limit": 5000},
        "future_downgrade": {"pending_plan": "pro", "pending_records_limit": 1000,
                             "quota_period_end": now + _FUTURE},
        "agency_due_downgrade": {"plan": "agency", "pending_plan": "business",
                                 "pending_records_limit": 5000,
                                 "quota_period_start": now - timedelta(days=31),
                                 "quota_period_end": now - timedelta(minutes=1)},
        "frozen": {"subscription_status": "unpaid"},
    }[case]
    if values:
        await db.execute(update(User).where(User.id == business_user.id).values(**values))
        await db.commit()
    auth = await _key(db, business_user)
    dash_login = await client.post("/auth/login", json={"email": business_user.email,
                                                        "password": "TestPass123!"})
    dash = (await client.get("/billing/usage", headers={
        "Authorization": f"Bearer {dash_login.json()['access_token']}"})).json()
    r = await client.get("/api/v1/usage", headers=auth)
    assert r.status_code == 200, r.text
    body = r.json()
    assert set(body) == {"plan", "records_used", "records_limit", "records_remaining",
                         "period_start", "next_reset_at", "pending_plan",
                         "pending_records_limit", "entitlement_ends_at", "run_eligibility"}
    for field in ("records_used", "records_limit", "records_remaining", "period_start",
                  "next_reset_at", "pending_records_limit", "entitlement_ends_at",
                  "run_eligibility"):
        assert body[field] == dash[field], field
    assert body["plan"] == dash["plan"].lower()
    assert body["pending_plan"] == (dash["pending_plan"].lower() if dash["pending_plan"] else None)
    assert set(body["run_eligibility"]) == {"can_run", "code", "message", "resumes_at"}


async def test_scopes_are_enforced_per_route(client, db, business_user):
    coverage_only = await _key(db, business_user, scopes=("coverage:read",))
    usage_only = await _key(db, business_user, scopes=("usage:read",))
    assert (await client.get("/api/v1/usage", headers=coverage_only)).json()["error"]["code"] \
        == "insufficient_scope"
    for path in ("/api/v1/counties", "/api/v1/record-types"):
        assert (await client.get(path, headers=usage_only)).json()["error"]["code"] \
            == "insufficient_scope"


async def test_a_downgrade_due_but_not_yet_rolled_over_closes_the_api(client, db, business_user):
    auth = await _key(db, business_user)
    assert (await client.get("/api/v1/me", headers=auth)).json()["account"]["plan"] == "business"
    login = await client.post("/auth/login", json={"email": business_user.email,
                                                   "password": "TestPass123!"})
    dash = {"Authorization": f"Bearer {login.json()['access_token']}"}
    key_id = (await db.execute(select(ApiKey.id).where(
        ApiKey.user_id == business_user.id))).scalar_one()
    now = datetime.now(UTC)
    await db.execute(update(User).where(User.id == business_user.id).values(
        quota_period_start=now - timedelta(days=31), quota_period_end=now - timedelta(minutes=1),
        pending_plan="pro", pending_records_limit=1000))
    await db.commit()
    for path in ("/api/v1/me", "/api/v1/usage", "/api/v1/counties", "/api/v1/record-types"):
        r = await client.get(path, headers=auth)
        assert (r.status_code, r.json()["error"]["code"]) == (403, "plan_required"), path
    # The dashboard agrees: keys can be seen and revoked, not issued or rotated.
    listed = (await client.get("/auth/api-keys", headers=dash)).json()
    assert listed["api_access_enabled"] is False
    create = await client.post("/auth/api-keys", headers=dash, json={
        "name": "x", "scopes": ["leads:read"], "current_password": "TestPass123!"})
    assert create.status_code == 403
    rotate = await client.post(f"/auth/api-keys/{key_id}/rotate", headers=dash,
                               json={"current_password": "TestPass123!"})
    assert rotate.status_code == 403
    assert (await db.execute(select(ApiKey.revoked_at).where(ApiKey.id == key_id)
                             .execution_options(populate_existing=True))).scalar_one() is None
    assert (await client.delete(f"/auth/api-keys/{key_id}", headers=dash)).status_code == 204
    # Nothing was rolled over by any of it.
    assert (await db.get(User, business_user.id, populate_existing=True)).plan == "business"


async def test_a_downgrade_committed_after_the_owner_was_read_stops_minting(db, business_user):
    stale = await db.get(User, business_user.id)  # read before the downgrade lands
    assert stale.plan == "business"
    now = datetime.now(UTC)
    async with AsyncSessionLocal() as other:
        await other.execute(update(User).where(User.id == business_user.id).values(
            quota_period_start=now - timedelta(days=31),
            quota_period_end=now - timedelta(minutes=1),
            pending_plan="pro", pending_records_limit=1000))
        await other.commit()
    with pytest.raises(pk.KeyRefusedError) as refused:
        await pk.mint_key(db, business_user.id, name="late", scopes=["leads:read"],
                          session_generation=int(stale.credential_generation or 0))
    assert refused.value.code == "plan"
    await db.rollback()
