"""POST /api/v1/scrapers (P3c-2c-2). Real Postgres and Redis.

The checks and the row are the dashboard's own (_build_scraper_config); these tests cover
what the public route adds: a strict body, required idempotency, enforcement on the plan
in force, fixed refusals, and a scraper that can do nothing but scrape.
"""
from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from fastapi import HTTPException
from sqlalchemy import text, update

from src.api import public_keys as pk
from src.api.middleware.rate_limit import _ZONES
from src.api.v1 import scraper_create
from src.api.v1.app import app
from src.api.v1.scraper_create import ScraperCreate
from src.api.v1.scrapers import api_runnable
from src.config import settings
from src.db.models import CountyConnector, ScraperConfig, User
from src.db.session import SyncSessionLocal

pytestmark = pytest.mark.asyncio


@pytest.fixture(autouse=True)
def enabled(monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", True)


@pytest.fixture
def county():
    name, cid = f"apic-{uuid.uuid4().hex[:8]}".translate(str.maketrans("0123456789", "ghijklmnop")), str(uuid.uuid4())
    with SyncSessionLocal() as s:
        s.add(CountyConnector(id=cid, county=name, state="WA",
                              record_types=["probate", "pre_foreclosure"],
                              scraper_class="src.scrapers.base_scraper.BridgeScraper",
                              scraper_mode="manual", base_url=f"https://{name}.example.gov",
                              health_status="healthy", active=True))
        s.commit()
    yield name
    with SyncSessionLocal() as s:
        s.execute(text("DELETE FROM county_connectors WHERE id = :c"), {"c": cid})
        s.commit()


async def _key(db, user, scopes=("scrapers:write",)) -> dict[str, str]:
    _, token = await pk.mint_key(db, user.id, name="ci", scopes=list(scopes),
                                 session_generation=int(user.credential_generation or 0))
    await db.commit()
    return {"Authorization": f"Bearer {token}"}


def _idem() -> str:
    return uuid.uuid4().hex


def _body(county, **kw) -> dict:
    return {"name": "API probate", "county": county, "state": "WA", "record_type": "probate", **kw}


async def _post(client, auth, body, key=None):
    return await client.post("/api/v1/scrapers", json=body,
                             headers={**auth, "Idempotency-Key": key or _idem()})


def _rows(uid) -> list[ScraperConfig]:
    with SyncSessionLocal() as s:
        rows = s.query(ScraperConfig).filter(ScraperConfig.user_id == uid).all()
        s.expunge_all()
        return rows


def _code(r) -> tuple[int, str]:
    return r.status_code, r.json()["error"]["code"]


def _twin(sid, uid, county, key, body) -> ScraperConfig:
    return ScraperConfig(id=sid, user_id=uid, name="API probate", county=county, state="WA",
                         record_type="probate", fields={}, enrichment={}, deliver={},
                         schedule={"frequency": "manual"}, active=True, idempotency_key=key,
                         request_fingerprint=ScraperCreate(**body).fingerprint())


async def test_create_replay_and_what_is_stored(client, db, business_user, county):
    uid, auth, key = business_user.id, await _key(db, business_user), _idem()
    r = await _post(client, auth, _body(county.title(), name="  API probate ", state="wa"), key)
    assert r.status_code == 201, r.text
    made = r.json()
    assert (made["name"], made["county"], made["state"], made["record_type"]) == (
        "API probate", county, "WA", "probate")
    assert made["run_eligibility"]["can_run"] is True
    [row] = _rows(uid)
    assert row.id == made["id"] and row.active and api_runnable(row)
    assert row.schedule["frequency"] == "manual" and row.skip_trace_enabled is False
    assert row.deliver["emails"] == [] and not row.deliver["webhook_url"]
    with SyncSessionLocal() as s:  # creating starts nothing
        assert s.execute(text("SELECT count(*) FROM jobs WHERE user_id = :u"), {"u": uid}).scalar() == 0
    # The same request, spelled differently (a default sent explicitly), is a replay.
    again = await _post(client, auth, _body(county + " ", date_range="rolling_90"), key)
    assert (again.status_code, again.json()) == (200, made)
    assert _code(await _post(client, auth, _body(county, name="Other"), key)) == (
        422, "idempotency_key_reused")
    assert len(_rows(uid)) == 1


async def test_a_replay_survives_edits_and_a_dead_source_but_not_deletion(
        client, db, business_user, county):
    uid, auth, key = business_user.id, await _key(db, business_user), _idem()
    sid = (await _post(client, auth, _body(county), key)).json()["id"]
    with SyncSessionLocal() as s:
        s.execute(text("UPDATE scraper_configs SET name = 'Renamed' WHERE id = :i"), {"i": sid})
        s.execute(text("UPDATE county_connectors SET active = false WHERE county = :c"), {"c": county})
        s.commit()
    again = await _post(client, auth, _body(county), key)
    assert (again.status_code, again.json()["id"], again.json()["name"]) == (200, sid, "Renamed")
    assert _code(await _post(client, auth, _body(county))) == (422, "connector_unavailable")
    # A plan pause is reversible: never reported as a deletion.
    for active, reason, want in ((False, "entitlement", (409, "scraper_paused")),
                                 (True, None, None), (False, None, (409, "scraper_deleted"))):
        with SyncSessionLocal() as s:
            s.execute(text("UPDATE scraper_configs SET active = :a, paused_reason = :r "
                           "WHERE id = :i"), {"a": active, "r": reason, "i": sid})
            s.commit()
        r = await _post(client, auth, _body(county), key)
        assert (_code(r) == want) if want else ((r.status_code, r.json()["id"]) == (200, sid))
    assert len(_rows(uid)) == 1


async def test_the_twin_that_commits_first_is_replayed(client, db, business_user, county):
    """A twin's insert is held open until this request blocks on the key index."""
    uid, auth, key = business_user.id, await _key(db, business_user), _idem()
    body, twin = _body(county), str(uuid.uuid4())
    with SyncSessionLocal() as s:
        s.add(_twin(twin, uid, county, key, body))
        s.flush()
        pending = asyncio.create_task(_post(client, auth, body, key))
        for _ in range(100):
            await asyncio.sleep(0.05)
            with SyncSessionLocal() as w:
                if w.execute(text("SELECT count(*) FROM pg_stat_activity WHERE datname = "
                                  "current_database() AND wait_event_type = 'Lock' "
                                  "AND query LIKE 'INSERT INTO scraper_configs%'")).scalar():
                    break
        else:
            pytest.fail("the request never waited on the twin's insert")
        s.commit()
    r = await pending
    assert (r.status_code, r.json().get("id")) == (200, twin), r.text
    assert r.json()["run_eligibility"]["can_run"] is True
    assert len(_rows(uid)) == 1


async def test_keys_belong_to_one_account(client, db, business_user, starter_user, county):
    await db.execute(update(User).where(User.id == starter_user.id).values(plan="business"))
    await db.commit()
    a, b, key = await _key(db, business_user), await _key(db, starter_user), _idem()
    one, two = await _post(client, a, _body(county), key), await _post(client, b, _body(county), key)
    assert (one.status_code, two.status_code) == (201, 201), two.text
    assert one.json()["id"] != two.json()["id"]


@pytest.mark.parametrize("extra", [
    {"deliver": {"webhook_url": "https://x.test"}}, {"emails": ["a@b.test"]},
    {"schedule": {"frequency": "daily"}}, {"skip_trace_enabled": True}, {"enrichment": {}},
    {"batch_id": "x"}, {"user_id": "x"}, {"name": "   "}, {"name": "x" * 121}, {"name": "a\x00b"},
    {"county": "a\x00b"}, {"state": "Washington"}, {"include_living_owner_tod": "yes"},
    {"doc_types": []}, {"doc_types": ["a", "a"]}, {"date_range": "custom"},
    {"date_range": "custom", "date_from": "2026-02-01", "date_to": "2026-01-01"},
    {"date_range": "custom", "date_from": "2026-02-30", "date_to": "2026-03-01"},
    {"date_range": "custom", "date_from": "01/02/2026", "date_to": "2026-03-01"},
    {"date_range": "custom", "date_from": 1767225600, "date_to": "2026-03-01"},
    {"date_range": "custom", "date_from": "2026-01-01T00:00:00", "date_to": "2026-03-01"},
    {"date_range": "custom", "date_from": "0026-01-01", "date_to": "2026-03-01"},
    {"date_from": "2026-01-01", "date_to": "2026-03-01"}])
async def test_anything_else_in_the_body_is_refused(client, db, business_user, county, extra):
    uid, auth = business_user.id, await _key(db, business_user)
    assert _code(await _post(client, auth, {**_body(county), **extra})) == (422, "invalid_request")
    assert _rows(uid) == []


async def test_a_custom_window_is_stored_as_sent_future_included(client, db, business_user, county):
    uid, auth = business_user.id, await _key(db, business_user)
    until = (datetime.now(UTC) + timedelta(days=60)).date().isoformat()
    r = await _post(client, auth, _body(county, date_range="custom", date_from="2026-01-05",
                                        date_to=until, include_living_owner_tod=True))
    assert r.status_code == 201, r.text
    [row] = _rows(uid)
    assert (row.schedule["date_range_mode"], row.schedule["date_from"], row.schedule["date_to"],
            row.include_living_owner_tod) == ("custom", "2026-01-05", until, True)


async def test_refusals_are_fixed_text(client, db, business_user, county):
    uid, auth = business_user.id, await _key(db, business_user)
    pre = {"record_type": "pre_foreclosure"}
    for body, code in (
            (_body("nowhere-at-all"), "connector_unavailable"),
            (_body(county, record_type="divorce"), "record_type_unsupported"),
            (_body(county, record_type="nonsense"), "invalid_record_type"),
            (_body(county, doc_types=["zzz-type"]), "invalid_doc_types"),
            (_body(county, **pre, doc_types=["zzz-type"]), "invalid_doc_types"),
            (_body(county, **pre, include_living_owner_tod=False), "invalid_tod_toggle")):
        r = await _post(client, auth, body)
        assert _code(r) == (422, code), r.text
        for leak in (county, "nowhere", "zzz", "Supported", "divorce"):
            assert leak not in r.text
    assert _rows(uid) == []


async def test_the_header_and_the_scope_are_required(client, db, business_user, county):
    uid, auth = business_user.id, await _key(db, business_user)
    reader = await _key(db, business_user, ("scrapers:read", "runs:write"))
    url = "/api/v1/scrapers"
    assert _code(await client.post(url, json=_body(county), headers=auth)) == (422, "invalid_request")
    twice = [*auth.items(), ("Idempotency-Key", _idem()), ("Idempotency-Key", _idem())]
    assert _code(await client.post(url, json=_body(county), headers=twice)) == (422, "invalid_request")
    assert _code(await _post(client, reader, _body(county))) == (403, "insufficient_scope")
    assert _rows(uid) == []


async def test_the_plan_in_force_caps_counties_even_in_audit_mode(
        client, db, business_user, county, monkeypatch):
    """Stored plan agency (no cap), its window lapsed into a pending business (10)."""
    monkeypatch.setattr(settings, "ENTITLEMENT_ENFORCEMENT", False)
    uid, auth, now = business_user.id, await _key(db, business_user), datetime.now(UTC)
    for i in range(10):
        db.add(ScraperConfig(id=str(uuid.uuid4()), user_id=uid, name=f"c{i}", county=f"cap{i}",
                             state="WA", record_type="probate", fields={}, enrichment={},
                             schedule={"frequency": "manual"}, deliver={}))
    await db.execute(update(User).where(User.id == uid).values(plan="agency"))
    await db.commit()
    key = _idem()
    assert (await _post(client, auth, _body(county), key)).status_code == 201  # agency: no cap
    await db.execute(text("DELETE FROM scraper_configs WHERE user_id = :u AND county = :c"),
                     {"u": uid, "c": county})
    await db.execute(update(User).where(User.id == uid).values(
        pending_plan="business", quota_anchor_at=now - timedelta(days=40),
        quota_period_start=now - timedelta(days=40), quota_period_end=now - timedelta(days=9)))
    await db.commit()
    r = await _post(client, auth, _body(county))
    assert _code(r) == (402, "not_entitled"), r.text
    assert "upgrade" not in r.text.lower() and "10" not in r.json()["error"]["message"]
    assert len(_rows(uid)) == 10


async def test_a_downgrade_that_lands_while_the_request_waits_caps_it(
        client, db, business_user, county, monkeypatch):
    from src.api.middleware.rate_limit import rate_limit as real

    uid, auth, now = business_user.id, await _key(db, business_user), datetime.now(UTC)
    for i in range(10):
        db.add(ScraperConfig(id=str(uuid.uuid4()), user_id=uid, name=f"c{i}", county=f"cap{i}",
                             state="WA", record_type="probate", fields={}, enrichment={},
                             schedule={"frequency": "manual"}, deliver={}))
    await db.execute(update(User).where(User.id == uid).values(
        plan="agency", pending_plan="business", quota_anchor_at=now - timedelta(days=30),
        quota_period_start=now - timedelta(days=30), quota_period_end=now + timedelta(hours=1)))
    await db.commit()

    async def meanwhile(request, zone, **kw):
        if zone == "writes":  # after the key was read, before the write
            with SyncSessionLocal() as s:
                s.execute(update(User).where(User.id == uid).values(quota_period_end=datetime.now(UTC)))
                s.commit()
        await real(request, zone=zone, **kw)

    monkeypatch.setattr("src.api.v1.scraper_create.rate_limit", meanwhile)
    r = await _post(client, auth, _body(county))
    assert _code(r) == (402, "not_entitled"), r.text
    assert len(_rows(uid)) == 10


async def test_the_account_budget_is_shared_and_never_hides_a_replay(
        client, db, business_user, county, monkeypatch):
    monkeypatch.setitem(_ZONES, "writes", (1, 60))
    uid, key = business_user.id, _idem()
    one, two = await _key(db, business_user), await _key(db, business_user)
    assert (await _post(client, one, _body(county), key)).status_code == 201
    blocked = await _post(client, two, _body(county))  # a second key buys no more creates
    assert _code(blocked) == (429, "rate_limited") and int(blocked.headers["Retry-After"]) >= 1
    assert (await _post(client, two, _body(county), key)).status_code == 200
    assert len(_rows(uid)) == 1


async def test_a_429_rechecks_for_the_twin(client, db, business_user, county, monkeypatch):
    """The twin commits between this request's replay read and its refused budget check."""
    uid, auth, key = business_user.id, await _key(db, business_user), _idem()
    body, twin = _body(county), str(uuid.uuid4())

    async def spent(*a, **kw):
        with SyncSessionLocal() as s:
            s.add(_twin(twin, uid, county, key, body))
            s.commit()
        raise HTTPException(429, detail="slow down", headers={"Retry-After": "9"})
    monkeypatch.setattr(scraper_create, "rate_limit", spent)
    r = await _post(client, auth, body, key)
    assert (r.status_code, r.json().get("id")) == (200, twin), r.text
    assert len(_rows(uid)) == 1


async def test_the_docs_state_what_the_worker_does():
    text_ = app.openapi()["components"]["schemas"]["ScraperCreate"]["properties"]["date_range"][
        "description"]
    for fact in ("day after the last covered day", "trustee_sale reads only the length",
                 "every upcoming auction", "1900 to 2099"):
        assert fact in text_


async def test_a_created_scraper_can_be_started(client, db, business_user, county):
    auth = await _key(db, business_user, ("scrapers:write", "runs:write"))
    sid = (await _post(client, auth, _body(county))).json()["id"]
    r = await client.post(f"/api/v1/scrapers/{sid}/runs",
                          headers={**auth, "Idempotency-Key": _idem()})
    assert (r.status_code, r.json()["trigger"]) == (201, "api"), r.text


@pytest.mark.parametrize("change, code", [("revoke", 401), ("sign_out", 401), ("downgrade", 403)])
async def test_a_key_that_stopped_working_while_the_request_waited_creates_nothing(
        client, db, business_user, county, monkeypatch, change, code):
    from src.api.middleware.rate_limit import rate_limit as real

    auth, uid = await _key(db, business_user), business_user.id

    async def meanwhile(request, zone, **kw):
        if zone == "writes":  # the last wait before the write
            with SyncSessionLocal() as s:
                s.execute(text({"revoke": "UPDATE api_keys SET revoked_at = now() WHERE user_id = :u",
                                "sign_out": "UPDATE users SET credential_generation = credential_generation + 1 "
                                            "WHERE id = :u",
                                "downgrade": "UPDATE users SET plan = 'starter' WHERE id = :u"}[change]), {"u": uid})
                s.commit()
        await real(request, zone=zone, **kw)

    monkeypatch.setattr("src.api.v1.scraper_create.rate_limit", meanwhile)
    r = await _post(client, auth, _body(county))
    assert r.status_code == code, r.text
    assert _rows(uid) == []
