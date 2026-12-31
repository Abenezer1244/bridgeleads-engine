"""GET /api/v1/scrapers[/{id}] and /api/v1/runs[/{id}] (P3c-1). Real Postgres and Redis."""

from __future__ import annotations

import uuid
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import event, text, update

import src.api.v1.errors as v1_errors
import src.db.session as db_session
from src.api import public_keys as pk
from src.api.quota import run_eligibility
from src.api.v1.errors import V1Error, statement_deadline
from src.api.v1.scrapers import api_runnable
from src.config import settings
from src.db.models import Job, Result, ScraperConfig, User

pytestmark = pytest.mark.asyncio

_T = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
_ALL = ("scrapers:read", "runs:read", "leads:read")


@pytest.fixture(autouse=True)
def enabled(monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", True)


@contextmanager
def app_sql():
    seen: list[str] = []
    engine = db_session.async_engine.sync_engine

    def _on(conn, cursor, statement, *args):
        seen.append(statement)

    def _commit(conn):
        seen.append("<COMMIT>")

    event.listen(engine, "before_cursor_execute", _on)
    event.listen(engine, "commit", _commit)
    try:
        yield seen
    finally:
        event.remove(engine, "before_cursor_execute", _on)
        event.remove(engine, "commit", _commit)


async def _key(db, user, scopes=_ALL) -> dict[str, str]:
    _, token = await pk.mint_key(db, user.id, name="ci", scopes=list(scopes),
                                 session_generation=int(user.credential_generation or 0))
    await db.commit()
    return {"Authorization": f"Bearer {token}"}


async def _config(db, user, *, county="king", state="WA", record_type="probate",
                  deliver=None, schedule=None, created_at=None, active=True, **kw) -> str:
    cid = str(uuid.uuid4())
    extra = {"created_at": created_at} if created_at else {}
    db.add(ScraperConfig(id=cid, user_id=user.id, name="My King probate", county=county,
                         state=state, record_type=record_type, fields=[], enrichment={},
                         schedule=schedule or {"frequency": "manual"}, deliver=deliver or {},
                         active=active, **extra, **kw))
    await db.commit()
    return cid


async def _job(db, user, config_id, *, status="done", created_at=None, **kw) -> str:
    jid = str(uuid.uuid4())
    extra = {"created_at": created_at} if created_at else {}
    db.add(Job(id=jid, user_id=user.id, scraper_config_id=config_id, status=status,
               finished_at=_T if status == "done" else None, started_at=_T - timedelta(hours=1),
               **extra, **kw))
    await db.commit()
    return jid


async def _walk(client, auth, path, **params) -> list[dict]:
    out, cursor = [], None
    while True:
        q = {**params, "limit": 2} | ({"cursor": cursor} if cursor else {})
        r = await client.get(f"/api/v1/{path}", params=q, headers=auth)
        assert r.status_code == 200, r.text
        page = r.json()
        out += page["data"]
        if not page["has_more"]:
            return out
        cursor = page["next_cursor"]


# ── scrapers ──────────────────────────────────────────────────────────────────

async def test_a_scraper_shows_only_its_public_fields(client, db, business_user):
    cid = await _config(db, business_user, deliver={"formats": ["csv"], "csv_layout": "crm_v1"})
    auth = await _key(db, business_user)
    got = (await client.get(f"/api/v1/scrapers/{cid}", headers=auth)).json()
    assert set(got) == {"id", "name", "county", "state", "record_type", "created_at",
                        "updated_at", "run_eligibility"}
    assert (got["county"], got["state"], got["record_type"]) == ("king", "WA", "probate")
    assert got["run_eligibility"] == {"can_run": True, "code": None, "message": None,
                                      "resumes_at": None}
    assert [s["id"] for s in await _walk(client, auth, "scrapers")] == [cid]


async def test_settings_never_leave_and_side_effects_make_it_api_unrunnable(
        client, db, business_user):
    risky = {
        "emails": await _config(db, business_user, deliver={"emails": ["a@b.co"]}),
        "webhook": await _config(db, business_user, deliver={
            "webhook_url": "https://hooks.example/x", "webhook_secret": "whsec_SEKRIT"}),
        "dialer": await _config(db, business_user, deliver={"phoneburner_access_token": "PBTOK"}),
        "unknown_key": await _config(db, business_user, deliver={"new_channel": "x"}),
        "schedule": await _config(db, business_user, schedule={"frequency": "daily"}),
        "skip_trace": await _config(db, business_user, skip_trace_enabled=True),
    }
    auth = await _key(db, business_user)
    r = await client.get("/api/v1/scrapers", params={"limit": 100}, headers=auth)
    for leak in ("SEKRIT", "PBTOK", "hooks.example", "a@b.co", "user_id", "\"deliver\""):
        assert leak not in r.text
    codes = {s["id"]: s["run_eligibility"] for s in r.json()["data"]}
    for name, cid in risky.items():
        assert codes[cid]["can_run"] is False and codes[cid]["code"] == "api_run_unsupported", name
        assert codes[cid]["resumes_at"] is None


async def test_api_runnable_fails_closed_on_unknown_shapes():
    def cfg(**kw):
        base = {"batch_id": None, "skip_trace_enabled": False, "schedule": {},
                "enrichment": {}, "deliver": {}}
        return ScraperConfig(**(base | kw))
    assert api_runnable(cfg())
    assert api_runnable(cfg(enrichment=["property_lookup"], deliver={"formats": ["json"]}))
    assert api_runnable(cfg(enrichment=[]))
    assert api_runnable(cfg(enrichment={"property_lookup": True, "skip_tracing": False}))
    for bad in (cfg(batch_id=str(uuid.uuid4())), cfg(schedule=None), cfg(schedule="manual"),
                cfg(deliver=None), cfg(deliver=["x"]), cfg(enrichment={"skip_tracing": True}),
                cfg(enrichment="x"), cfg(schedule={"frequency": "weekly"}),
                cfg(enrichment=None), cfg(enrichment=["skip_tracing"]),
                cfg(enrichment=[{"skip_tracing": True}]), cfg(enrichment=["new_lookup"]),
                cfg(enrichment={"new_lookup": True}), cfg(enrichment={"skip_tracing": "yes"})):
        assert not api_runnable(bad), (bad.enrichment, bad.schedule, bad.deliver)


async def test_over_limit_never_shows_usage_numbers(client, db, business_user):
    await db.execute(update(User).where(User.id == business_user.id)
                     .values(records_used=987654))
    await db.commit()
    cid = await _config(db, business_user)
    auth = await _key(db, business_user, scopes=("scrapers:read",))
    r = await client.get(f"/api/v1/scrapers/{cid}", headers=auth)
    el = r.json()["run_eligibility"]
    assert (el["can_run"], el["code"]) == (False, "over_limit")
    assert el["message"] == "Your account has reached its record limit."
    assert "987654" not in r.text and "5000" not in r.text
    user = await db.get(User, business_user.id, populate_existing=True)
    expected = run_eligibility(user).resumes_at
    assert expected is not None
    assert datetime.fromisoformat(el["resumes_at"]) == expected
    # The account refusal wins over the API-unrunnable settings.
    risky = await _config(db, business_user, deliver={"emails": ["a@b.co"]})
    el = (await client.get(f"/api/v1/scrapers/{risky}", headers=auth)).json()["run_eligibility"]
    assert el["code"] == "over_limit"


async def test_a_running_scraper_reports_its_slot(client, db, business_user):
    cid = await _config(db, business_user)
    await _job(db, business_user, cid, status="scraping")
    auth = await _key(db, business_user)
    el = (await client.get(f"/api/v1/scrapers/{cid}", headers=auth)).json()["run_eligibility"]
    assert (el["can_run"], el["code"], el["resumes_at"]) == (False, "run_in_flight", None)
    assert "job" not in str(el)


async def test_deleted_and_foreign_scrapers_are_not_found(client, db, business_user, starter_user):
    gone = await _config(db, business_user, active=False)
    theirs = await _config(db, starter_user)
    auth = await _key(db, business_user)
    assert await _walk(client, auth, "scrapers") == []
    for cid in (gone, theirs, str(uuid.uuid4())):
        r = await client.get(f"/api/v1/scrapers/{cid}", headers=auth)
        assert (r.status_code, r.json()["error"]["code"]) == (404, "scraper_not_found")
    assert (await client.get("/api/v1/scrapers/nope", headers=auth)).status_code == 422


async def test_scraper_filters_and_tied_pages(client, db, business_user):
    made = [await _config(db, business_user, created_at=_T) for _ in range(5)]
    tax = await _config(db, business_user, county="Pierce", record_type="tax_delinquent")
    auth = await _key(db, business_user)
    seen = [s["id"] for s in await _walk(client, auth, "scrapers")]
    assert sorted(seen) == sorted([*made, tax]) and len(seen) == 6
    assert [s["id"] for s in await _walk(client, auth, "scrapers", county="PIERCE")] == [tax]
    assert len(await _walk(client, auth, "scrapers", record_type="probate", state="wa")) == 5
    r = await client.get("/api/v1/scrapers", params={"cursor": "garbage"}, headers=auth)
    assert (r.status_code, r.json()["error"]["code"]) == (422, "invalid_cursor")
    r = await client.get("/api/v1/scrapers?county=%00", headers=auth)
    assert (r.status_code, r.json()["error"]["code"]) == (422, "invalid_request")


async def test_eligibility_costs_the_same_for_one_scraper_or_many(client, db, business_user,
                                                                  starter_user):
    await db.execute(update(User).where(User.id == starter_user.id).values(plan="business"))
    await db.commit()
    await _config(db, starter_user)
    for _ in range(6):
        await _config(db, business_user)
    one, many = await _key(db, starter_user), await _key(db, business_user)
    with app_sql() as seen_one:
        assert (await client.get("/api/v1/scrapers", headers=one)).status_code == 200
    with app_sql() as seen_many:
        assert (await client.get("/api/v1/scrapers", headers=many)).status_code == 200
    assert len(seen_one) == len(seen_many)


# ── runs ──────────────────────────────────────────────────────────────────────

async def test_a_run_shows_only_its_public_fields(client, db, business_user):
    cid = await _config(db, business_user)
    jid = await _job(db, business_user, cid, trigger="legacy_preview", date_from="05/01/2026",
                     date_to="not a date", error_message="TRACEBACK internal host db-7",
                     export_key="exports/u/secret.csv")
    auth = await _key(db, business_user)
    r = await client.get(f"/api/v1/runs/{jid}", headers=auth)
    got = r.json()
    assert set(got) == {"id", "scraper_id", "status", "trigger", "county", "state",
                        "record_type", "date_from", "date_to", "created_at", "started_at",
                        "finished_at", "lead_count"}
    assert (got["trigger"], got["date_from"], got["date_to"]) == ("unknown", "2026-05-01", None)
    assert (got["scraper_id"], got["status"], got["lead_count"]) == (cid, "done", 0)
    for leak in ("TRACEBACK", "db-7", "secret.csv", "user_id"):
        assert leak not in r.text


async def test_lead_count_is_what_the_leads_endpoint_lists(client, db, business_user):
    cid = await _config(db, business_user)
    done = await _job(db, business_user, cid)
    running = await _job(db, business_user, cid, status="enriching")
    for kw in ({}, {}, {"is_duplicate": True, "duplicate_reason": "prior_run"},
               {"property_address": None}, {"enrichment_data": {
                   "delivery_excluded_reason": "not_qualified"}}):
        db.add(Result(id=str(uuid.uuid4()), job_id=done, user_id=business_user.id,
                      party_name="A", **({"property_address": "1 MAIN ST"} | kw)))
    db.add(Result(id=str(uuid.uuid4()), job_id=running, user_id=business_user.id,
                  party_name="B", property_address="2 MAIN ST"))
    await db.commit()
    auth = await _key(db, business_user)
    runs = {r["id"]: r for r in await _walk(client, auth, "runs")}
    leads = (await client.get("/api/v1/leads", params={"run_id": done, "limit": 100},
                              headers=auth)).json()["data"]
    assert runs[done]["lead_count"] == len(leads) == 2
    assert runs[running]["lead_count"] is None


async def test_runs_of_a_deleted_scraper_stay_listed_foreign_ones_never(client, db, business_user,
                                                                       starter_user):
    gone = await _config(db, business_user, active=False)
    kept = await _job(db, business_user, gone)
    theirs = await _job(db, starter_user, await _config(db, starter_user))
    corrupt = await _job(db, business_user, await _config(db, starter_user))
    auth = await _key(db, business_user)
    assert [r["id"] for r in await _walk(client, auth, "runs")] == [kept]
    assert [r["id"] for r in await _walk(client, auth, "runs", scraper_id=gone)] == [kept]
    for jid in (theirs, corrupt):
        r = await client.get(f"/api/v1/runs/{jid}", headers=auth)
        assert (r.status_code, r.json()["error"]["code"]) == (404, "run_not_found")


async def test_run_filters_and_tied_pages(client, db, business_user):
    a = await _config(db, business_user)
    b = await _config(db, business_user)
    made = [await _job(db, business_user, a, created_at=_T) for _ in range(5)]
    failed = await _job(db, business_user, b, status="failed")
    auth = await _key(db, business_user)
    seen = [r["id"] for r in await _walk(client, auth, "runs")]
    assert sorted(seen) == sorted([*made, failed]) and len(seen) == 6
    assert [r["id"] for r in await _walk(client, auth, "runs", status="failed")] == [failed]
    assert len(await _walk(client, auth, "runs", scraper_id=a)) == 5
    r = await client.get("/api/v1/runs", params={"status": "exploded"}, headers=auth)
    assert r.status_code == 422


async def test_each_resource_needs_its_scope(client, db, business_user):
    cid = await _config(db, business_user)
    jid = await _job(db, business_user, cid)
    scrapers_only = await _key(db, business_user, scopes=("scrapers:read",))
    runs_only = await _key(db, business_user, scopes=("runs:read",))
    for path, auth in ((f"/api/v1/runs/{jid}", scrapers_only), ("/api/v1/runs", scrapers_only),
                       (f"/api/v1/scrapers/{cid}", runs_only), ("/api/v1/scrapers", runs_only)):
        r = await client.get(path, headers=auth)
        assert (r.status_code, r.json()["error"]["code"]) == (403, "insufficient_scope"), path


async def test_a_statement_that_runs_out_is_a_503(db):
    with pytest.raises(V1Error) as caught:
        async with statement_deadline(db, timeout_ms=50):
            await db.execute(text("SELECT pg_sleep(2)"))
    assert (caught.value.status_code, caught.value.code) == (503, "query_timeout")
    assert caught.value.headers == {"Retry-After": "5"}
    await db.rollback()


async def test_every_route_caps_its_statements_before_reading(client, db, business_user):
    cid = await _config(db, business_user)
    jid = await _job(db, business_user, cid)
    auth = await _key(db, business_user)
    for path in ("/api/v1/scrapers", f"/api/v1/scrapers/{cid}", "/api/v1/runs",
                 f"/api/v1/runs/{jid}"):
        with app_sql() as seen:
            assert (await client.get(path, headers=auth)).status_code == 200, path
        cap = next(i for i, q in enumerate(seen) if "statement_timeout" in q)
        reads = [i for i, q in enumerate(seen)
                 if any(t in q for t in ("FROM scraper_configs", "FROM jobs", "FROM results"))]
        assert reads and min(reads) > cap, path
        assert "<COMMIT>" in seen[:cap], path  # the auth commit is seen ...
        assert "<COMMIT>" not in seen[cap:max(reads)], path  # ... none resets the cap


async def test_a_blocked_read_answers_503_not_500(client, db, business_user, monkeypatch):
    await _config(db, business_user)
    auth = await _key(db, business_user)
    monkeypatch.setattr(v1_errors, "STATEMENT_TIMEOUT_MS", 300)
    await db.execute(text("LOCK TABLE scraper_configs IN ACCESS EXCLUSIVE MODE"))
    try:
        r = await client.get("/api/v1/scrapers", headers=auth)
    finally:
        await db.rollback()
    assert (r.status_code, r.json()["error"]["code"]) == (503, "query_timeout")
    assert r.headers["Retry-After"] == "5" and r.json()["error"]["request_id"]
