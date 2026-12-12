"""Integration tests for GET /analytics/summary (Phase 3).

DB-backed — CI-arbitrated (prod-only DB). Do NOT run locally.
Uses real conftest fixtures: `client` (httpx AsyncClient, no auth),
`db` (AsyncSession), `starter_user` + `starter_token`, `business_user` +
`business_token`.

Seeding uses system_sync_session (the worker pathway) so the read path is
exercised from write to API exactly as in production.
"""
import uuid
from datetime import date, datetime, timedelta
from datetime import time as dtime
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import text

from src.api.routes.analytics import _rollup
from src.config.settings import settings
from src.db.session import system_sync_session

# ─── Auth helper ──────────────────────────────────────────────────────────────

def _auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


# ─── Seeding helpers ──────────────────────────────────────────────────────────

def _seed_result(
    user_id: str,
    *,
    county: str = "king",
    state: str = "WA",
    record_type: str = "probate",
    is_duplicate: bool = False,
    skip_trace_status: str = "not_attempted",
    phone: str | None = None,
    email: str | None = None,
) -> str:
    """Insert the full FK chain (scraper_config → job → result) for one result.

    Returns the result id. Uses system_sync_session so the worker write-path is
    exercised end-to-end.
    """
    sc_id = str(uuid.uuid4())
    job_id = str(uuid.uuid4())
    result_id = str(uuid.uuid4())
    with system_sync_session() as db:
        db.execute(
            text("""
                INSERT INTO scraper_configs
                    (id, user_id, name, county, state, record_type,
                     fields, enrichment, schedule, deliver,
                     skip_trace_enabled, active)
                VALUES
                    (:sc_id, :user_id, :name, :county, :state, :record_type,
                     '[]'::json, '[]'::json,
                     '{"frequency":"manual"}'::json,
                     '{"format":"csv","emails":[]}'::json,
                     false, true)
            """),
            {
                "sc_id": sc_id,
                "user_id": user_id,
                "name": f"Test {county} {record_type}",
                "county": county,
                "state": state,
                "record_type": record_type,
            },
        )
        db.execute(
            text("""
                INSERT INTO jobs
                    (id, user_id, scraper_config_id, status, trigger,
                     page_current, page_total, record_count, retry_count)
                VALUES
                    (:job_id, :user_id, :sc_id, 'done', 'manual',
                     0, 0, 0, 0)
            """),
            {"job_id": job_id, "user_id": user_id, "sc_id": sc_id},
        )
        db.execute(
            text("""
                INSERT INTO results
                    (id, job_id, user_id, is_duplicate,
                     skip_trace_status, phone, email, property_address, created_at)
                VALUES
                    (:result_id, :job_id, :user_id, :is_duplicate,
                     :skip_trace_status, :phone, :email, '100 MAIN ST', now())
            """),
            {
                "result_id": result_id,
                "job_id": job_id,
                "user_id": user_id,
                "is_duplicate": is_duplicate,
                "skip_trace_status": skip_trace_status,
                "phone": phone,
                "email": email,
            },
        )
        db.commit()
    return result_id


# ─── Tests ────────────────────────────────────────────────────────────────────

@pytest.mark.integration
@pytest.mark.asyncio
async def test_summary_requires_auth(client):
    """No bearer token → 401 or 403."""
    r = await client.get("/analytics/summary")
    assert r.status_code in (401, 403)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_summary_rejects_bad_window(client, starter_user, starter_token):
    """window=7 is not in Literal[30,90] → 422 Unprocessable Entity."""
    r = await client.get("/analytics/summary?window=7", headers=_auth(starter_token))
    assert r.status_code == 422


@pytest.mark.integration
@pytest.mark.asyncio
async def test_summary_empty_account_all_zeros(client, starter_user, starter_token):
    """Account with no results → 30-point zero-filled trend + empty lists + zero skip_trace."""
    r = await client.get("/analytics/summary?window=30", headers=_auth(starter_token))
    assert r.status_code == 200
    body = r.json()
    assert body["window_days"] == 30
    assert body["timezone"]  # non-empty string
    assert len(body["trend"]) == 30  # dense, zero-filled, incl today
    assert all(p["leads"] == 0 for p in body["trend"])
    assert body["by_record_type"] == []
    assert body["by_county"] == []
    assert body["skip_trace"] == {
        "total": 0,
        "enriched": 0,
        "phone_pct": 0,
        "email_pct": 0,
    }


@pytest.mark.integration
@pytest.mark.asyncio
async def test_summary_90_day_window(client, starter_user, starter_token):
    """window=90 returns a 90-point trend."""
    r = await client.get("/analytics/summary?window=90", headers=_auth(starter_token))
    assert r.status_code == 200
    body = r.json()
    assert body["window_days"] == 90
    assert len(body["trend"]) == 90


@pytest.mark.integration
@pytest.mark.asyncio
async def test_summary_tenant_isolation(
    client, starter_user, starter_token, business_user
):
    """Results seeded under business_user must never appear for starter_user."""
    # Seed one result for the OTHER tenant (business_user).
    _seed_result(business_user.id, county="pierce", state="WA", record_type="probate")

    r = await client.get("/analytics/summary?window=30", headers=_auth(starter_token))
    body = r.json()
    # starter sees zero leads — the other tenant's row is completely hidden.
    assert sum(p["leads"] for p in body["trend"]) == 0
    assert body["skip_trace"]["total"] == 0
    assert body["by_record_type"] == []
    assert body["by_county"] == []


@pytest.mark.integration
@pytest.mark.asyncio
async def test_summary_counts_own_leads(
    client, starter_user, starter_token
):
    """3 non-duplicate King WA probate results + 1 duplicate → only 3 counted."""
    for _ in range(3):
        _seed_result(
            starter_user.id,
            county="king",
            state="WA",
            record_type="probate",
            is_duplicate=False,
        )
    # This duplicate must be excluded from all counts.
    _seed_result(
        starter_user.id,
        county="king",
        state="WA",
        record_type="probate",
        is_duplicate=True,
    )

    r = await client.get("/analytics/summary?window=30", headers=_auth(starter_token))
    assert r.status_code == 200
    body = r.json()

    # Trend total = 3 (duplicate excluded).
    assert sum(p["leads"] for p in body["trend"]) == 3

    # by_record_type: probate → 3
    rt = {x["record_type"]: x["leads"] for x in body["by_record_type"]}
    assert rt.get("probate") == 3

    # by_county: (king, WA) → 3
    counties = {(c["county"], c["state"]): c["leads"] for c in body["by_county"]}
    assert counties.get(("king", "WA")) == 3

    # skip_trace total = 3 (all not_attempted; no phone/email)
    st = body["skip_trace"]
    assert st["total"] == 3
    assert st["enriched"] == 0
    assert st["phone_pct"] == 0
    assert st["email_pct"] == 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_summary_state_collision_king_wa_vs_king_tx(
    client, starter_user, starter_token
):
    """King WA and King TX must appear as separate county+state buckets."""
    _seed_result(
        starter_user.id, county="king", state="WA", record_type="probate"
    )
    _seed_result(
        starter_user.id, county="king", state="TX", record_type="probate"
    )

    r = await client.get("/analytics/summary?window=30", headers=_auth(starter_token))
    assert r.status_code == 200
    body = r.json()

    counties = {(c["county"], c["state"]): c["leads"] for c in body["by_county"]}
    assert counties.get(("king", "WA")) == 1
    assert counties.get(("king", "TX")) == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_summary_skip_trace_hit_counts(client, starter_user, starter_token):
    """enriched counts 'hit' (not the never-written 'done'); pct = contact presence."""
    _seed_result(starter_user.id, skip_trace_status="hit", phone="x", email="x")
    _seed_result(starter_user.id, skip_trace_status="miss")  # traced, no contact
    r = await client.get("/analytics/summary?window=30", headers=_auth(starter_token))
    st = r.json()["skip_trace"]
    assert st["total"] == 2
    assert st["enriched"] == 1   # only the hit, NOT the miss
    assert st["phone_pct"] == 50
    assert st["email_pct"] == 50


def test_analytics_route_registered_in_openapi():
    """Smoke test: /analytics/summary appears in the OpenAPI spec."""
    from main import app

    paths = app.openapi()["paths"]
    assert "/analytics/summary" in paths


# ─── First productive runs (one grouped statement) ────────────────────────────
# A scraper's first productive run is its earliest-created DONE job with at least
# one qualifying lead, all time. Seeds below set jobs.created_at and
# results.created_at explicitly, in ANALYTICS_TIMEZONE, so days are exact.

_TZ = ZoneInfo(settings.ANALYTICS_TIMEZONE)


def _today() -> date:
    return datetime.now(_TZ).date()


def _at(days_ago: int, hh: int = 12, mm: int = 0) -> datetime:
    """A moment `days_ago` local days back, at hh:mm local time."""
    return datetime.combine(_today() - timedelta(days=days_ago), dtime(hh, mm), tzinfo=_TZ)


def _day(days_ago: int) -> str:
    return (_today() - timedelta(days=days_ago)).isoformat()


def _config(user_id: str, county: str = "king", state: str = "WA", record_type: str = "probate") -> str:
    sc_id = str(uuid.uuid4())
    with system_sync_session() as db:
        db.execute(
            text("""
                INSERT INTO scraper_configs
                    (id, user_id, name, county, state, record_type, fields, enrichment,
                     schedule, deliver, skip_trace_enabled, active)
                VALUES (:id, :uid, :name, :county, :state, :rt, '[]'::json, '[]'::json,
                        '{"frequency":"manual"}'::json, '{"format":"csv","emails":[]}'::json,
                        false, true)
            """),
            {"id": sc_id, "uid": user_id, "name": f"{county} {state} {record_type}",
             "county": county, "state": state, "rt": record_type},
        )
        db.commit()
    return sc_id


def _job(user_id: str, sc_id: str, created: datetime, status: str = "done", job_id: str | None = None) -> str:
    job_id = job_id or str(uuid.uuid4())
    with system_sync_session() as db:
        db.execute(
            text("""
                INSERT INTO jobs (id, user_id, scraper_config_id, status, trigger,
                                  page_current, page_total, record_count, retry_count, created_at)
                VALUES (:id, :uid, :sc, :status, 'manual', 0, 0, 0, 0, :created)
            """),
            {"id": job_id, "uid": user_id, "sc": sc_id, "status": status, "created": created},
        )
        db.commit()
    return job_id


def _leads(user_id: str, job_id: str, at: datetime, n: int = 1, *, is_duplicate: bool = False,
           address: str = "100 MAIN ST", enrichment: str | None = None) -> None:
    with system_sync_session() as db:
        for _ in range(n):
            db.execute(
                text("""
                    INSERT INTO results (id, job_id, user_id, is_duplicate, skip_trace_status,
                                         property_address, enrichment_data, created_at)
                    VALUES (:id, :job, :uid, :dup, 'not_attempted', :addr,
                            CAST(:enr AS json), :at)
                """),
                {"id": str(uuid.uuid4()), "job": job_id, "uid": user_id, "dup": is_duplicate,
                 "addr": address, "enr": enrichment, "at": at},
            )
        db.commit()


async def _summary(client, token: str, window: int = 30) -> dict:
    r = await client.get(f"/analytics/summary?window={window}", headers=_auth(token))
    assert r.status_code == 200, r.text
    body = r.json()
    # Every figure comes from the same rows, so the totals always agree.
    total = sum(p["leads"] for p in body["trend"])
    assert total == sum(c["leads"] for c in body["by_county"])
    assert total == sum(t["leads"] for t in body["by_record_type"])
    assert sum(p["first_run_leads"] for p in body["trend"]) == sum(f["leads"] for f in body["first_runs"])
    assert all(0 <= p["first_run_leads"] <= p["leads"] for p in body["trend"])
    # Each first run's per-day leads: unique, ascending, inside the window, positive,
    # matching its first_day and total, and adding up to every day's first_run_leads.
    named = dict.fromkeys((p["date"] for p in body["trend"]), 0)
    for f in body["first_runs"]:
        dates = [d["date"] for d in f["days"]]
        assert dates == sorted(set(dates)) and dates, f
        assert all(d["leads"] > 0 and d["date"] in named for d in f["days"]), f
        assert dates[0] == f["first_day"] and sum(d["leads"] for d in f["days"]) == f["leads"], f
        for d in f["days"]:
            named[d["date"]] += d["leads"]
    assert named == {p["date"]: p["first_run_leads"] for p in body["trend"]}
    # The comparison: two complete-day periods of the window's length, back to back,
    # the current one ending yesterday.
    cmp = body["ongoing_comparison"]
    w = body["window_days"]
    assert (cmp["current"]["start"], cmp["current"]["end"]) == (_day(w), _day(1))
    assert (cmp["previous"]["start"], cmp["previous"]["end"]) == (_day(2 * w), _day(w + 1))
    for period in (cmp["current"], cmp["previous"]):
        assert 0 <= period["first_run_leads"] <= period["leads"]
    return body


def _by_day(body: dict) -> dict[str, tuple[int, int]]:
    return {p["date"]: (p["leads"], p["first_run_leads"]) for p in body["trend"]}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_first_run_spans_midnight_and_later_runs_are_routine(client, starter_user, starter_token):
    """A first run is one run even across local midnight; a second run's leads on
    the same day are routine."""
    uid = starter_user.id
    sc = _config(uid)
    first = _job(uid, sc, _at(4, 23, 0))
    _leads(uid, first, _at(4, 23, 30), 2)
    _leads(uid, first, _at(3, 0, 30), 3)
    second = _job(uid, sc, _at(3, 6, 0))
    _leads(uid, second, _at(3, 12, 0), 4)

    body = await _summary(client, starter_token)
    days = _by_day(body)
    assert days[_day(4)] == (2, 2)
    assert days[_day(3)] == (7, 3)
    assert body["first_runs"] == [
        {"county": "king", "state": "WA", "record_type": "probate", "first_day": _day(4), "leads": 5,
         "days": [{"date": _day(4), "leads": 2}, {"date": _day(3), "leads": 3}]}
    ]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_new_record_type_in_existing_county_is_its_own_first_run(client, starter_user, starter_token):
    """Probate's first run is before the window, so its leads now are routine; a tax
    scraper added later in the same county has its own first run."""
    uid = starter_user.id
    probate = _config(uid, record_type="probate")
    old = _job(uid, probate, _at(60))
    _leads(uid, old, _at(60), 5)
    recent = _job(uid, probate, _at(5))
    _leads(uid, recent, _at(5), 2)
    tax = _config(uid, record_type="tax_delinquent")
    tax_first = _job(uid, tax, _at(4))
    _leads(uid, tax_first, _at(4), 6)

    body = await _summary(client, starter_token)
    days = _by_day(body)
    assert days[_day(5)] == (2, 0)
    assert days[_day(4)] == (6, 6)
    assert [(f["record_type"], f["leads"]) for f in body["first_runs"]] == [("tax_delinquent", 6)]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_unproductive_done_run_is_skipped(client, starter_user, starter_token, business_user):
    """An earlier DONE run with only a duplicate, a delivery-excluded row, a
    placeholder address and ANOTHER tenant's row is not productive: the next run is
    the first. The other tenant's row must not make it productive."""
    uid = starter_user.id
    sc = _config(uid)
    early = _job(uid, sc, _at(20))
    _leads(uid, early, _at(20), 1, is_duplicate=True)
    _leads(uid, early, _at(20), 1, enrichment='{"delivery_excluded_reason": "not_qualified"}')
    _leads(uid, early, _at(20), 1, address="  (enrichment unavailable) ")
    _leads(business_user.id, early, _at(20), 1)  # FK-valid, but another tenant's row
    later = _job(uid, sc, _at(10))
    _leads(uid, later, _at(10), 3)

    body = await _summary(client, starter_token)
    assert sum(p["leads"] for p in body["trend"]) == 3
    assert _by_day(body)[_day(10)] == (3, 3)
    assert body["first_runs"][0]["leads"] == 3


@pytest.mark.integration
@pytest.mark.asyncio
async def test_first_run_is_clipped_to_the_window(client, starter_user, starter_token):
    """A first run with leads on both sides of the window start lists only the
    leads inside it, from the window's first day it has leads."""
    uid = starter_user.id
    sc = _config(uid)
    first = _job(uid, sc, _at(40))
    _leads(uid, first, _at(40), 4)
    _leads(uid, first, _at(10), 2)

    body = await _summary(client, starter_token)
    assert body["first_runs"] == [
        {"county": "king", "state": "WA", "record_type": "probate", "first_day": _day(10), "leads": 2,
         "days": [{"date": _day(10), "leads": 2}]}
    ]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_same_county_and_type_from_two_scrapers_are_merged(client, starter_user, starter_token):
    uid = starter_user.id
    a = _job(uid, _config(uid), _at(8))
    _leads(uid, a, _at(8), 2)
    b = _job(uid, _config(uid), _at(6))
    _leads(uid, b, _at(6), 3)

    body = await _summary(client, starter_token)
    # The second scraper's first run keeps its own day, so day 6 can be named.
    assert body["first_runs"] == [
        {"county": "king", "state": "WA", "record_type": "probate", "first_day": _day(8), "leads": 5,
         "days": [{"date": _day(8), "leads": 2}, {"date": _day(6), "leads": 3}]}
    ]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_merged_row_skips_a_scraper_whose_first_run_is_before_the_window(
    client, starter_user, starter_token
):
    """Two scrapers share county and type. One's first run is 60 days ago, so its
    leads now are routine and add nothing to the row; the other's first run is in
    the window and is the row's only day. 90 days counts the old run too."""
    uid = starter_user.id
    old = _config(uid)
    _leads(uid, _job(uid, old, _at(60)), _at(60), 4)
    _leads(uid, _job(uid, old, _at(5)), _at(5), 7)
    new = _config(uid)
    _leads(uid, _job(uid, new, _at(5)), _at(5), 2)

    body = await _summary(client, starter_token)
    assert _by_day(body)[_day(5)] == (9, 2)
    assert body["first_runs"] == [
        {"county": "king", "state": "WA", "record_type": "probate", "first_day": _day(5), "leads": 2,
         "days": [{"date": _day(5), "leads": 2}]}
    ]

    body = await _summary(client, starter_token, window=90)
    assert [(f["first_day"], f["leads"], f["days"]) for f in body["first_runs"]] == [
        (_day(60), 6, [{"date": _day(60), "leads": 4}, {"date": _day(5), "leads": 2}])
    ]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_earliest_created_done_run_wins_and_ties_break_on_id(client, starter_user, starter_token):
    """Queue order decides: a later-queued run that finished first owns the
    first-run leads only until the earlier one is DONE. Equal created_at: lower id."""
    uid = starter_user.id
    sc = _config(uid)
    queued_first = _job(uid, sc, _at(6), status="running")
    _leads(uid, queued_first, _at(5, 18), 1)
    finished_first = _job(uid, sc, _at(5))
    _leads(uid, finished_first, _at(5), 2)

    body = await _summary(client, starter_token)
    assert _by_day(body)[_day(5)] == (2, 2)

    with system_sync_session() as db:
        db.execute(text("UPDATE jobs SET status='done' WHERE id=:id"), {"id": queued_first})
        db.commit()
    body = await _summary(client, starter_token)
    assert _by_day(body)[_day(5)] == (3, 1)

    sc2 = _config(uid, county="pierce")
    tie = _at(3)
    low = _job(uid, sc2, tie, job_id="00000000-0000-4000-8000-000000000001")
    high = _job(uid, sc2, tie, job_id="00000000-0000-4000-8000-000000000002")
    _leads(uid, high, _at(3), 4)
    _leads(uid, low, _at(2), 1)
    body = await _summary(client, starter_token)
    days = _by_day(body)
    assert days[_day(3)] == (4, 0)
    assert days[_day(2)] == (1, 1)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_county_fold_tie_across_states_and_folded_first_run(client, starter_user, starter_token):
    """Top 8 by count, then county, then state; the rest is ONE 'other' row. A first
    run in a folded county is still listed in first_runs."""
    uid = starter_user.id
    spec = [(f"c{i}", "WA", 11 - i) for i in range(1, 8)]  # c1..c7: 10..4
    spec += [("adams", "WA", 2), ("adams", "OR", 2), ("zeta", "WA", 1)]
    for county, state, n in spec:
        j = _job(uid, _config(uid, county=county, state=state), _at(7))
        _leads(uid, j, _at(7), n)

    body = await _summary(client, starter_token)
    names = [(c["county"], c["state"], c["leads"]) for c in body["by_county"]]
    assert names[7] == ("adams", "OR", 2)
    assert names[8] == ("other", None, 3)
    assert len(names) == 9
    assert ("zeta", "WA") in {(f["county"], f["state"]) for f in body["first_runs"]}


def test_rollup_collapses_missing_counties_into_one_unknown():
    """Rows with no county (one per state today) become ONE 'unknown' row; counts
    on a shared day are added, never overwritten."""
    d = date(2026, 11, 20)
    rows = [
        (d, None, "WA", "probate", False, 2, None),
        (d, None, "OR", "probate", True, 3, None),
        (d, "king", "WA", "unknown", False, 1, None),
        (d, "king", "WA", "probate", True, 4, None),
    ]
    trend, by_type, by_county, runs, _ = _rollup(rows, d, 1)
    assert [(p.leads, p.first_run_leads) for p in trend] == [(10, 7)]
    assert [(c.county, c.state, c.leads) for c in by_county] == [("king", "WA", 5), ("unknown", None, 5)]
    assert [(t.record_type, t.leads) for t in by_type] == [("probate", 9), ("unknown", 1)]
    assert [(r.county, r.state, r.leads) for r in runs] == [("king", "WA", 4), (None, "OR", 3)]
    assert [[(x.date, x.leads) for x in r.days] for r in runs] == [[(d.isoformat(), 4)], [(d.isoformat(), 3)]]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_limiter_waits_without_an_open_transaction(
    client, starter_user, starter_token, business_user, monkeypatch
):
    """A Redis stall must not pin a Postgres connection per dashboard load: when the
    limiter is called, THIS request's session has no open transaction, and the queries
    after it still answer with the caller's leads. (The RLS re-bind itself is proven
    by tests/test_rls_guc_reapply.py; these queries also filter by user_id.)"""
    from contextlib import asynccontextmanager
    from importlib import import_module

    from main import app

    from src.db.session import get_db

    analytics_routes = import_module("src.api.routes.analytics")
    _seed_result(starter_user.id, county="king", state="WA", record_type="probate")
    _seed_result(business_user.id, county="pierce", state="WA", record_type="probate")

    sessions = []

    async def capturing_get_db():
        async with asynccontextmanager(get_db)() as session:
            sessions.append(session)
            yield session

    seen = {}
    real_rate_limit = analytics_routes.rate_limit

    async def observed_rate_limit(request, *, zone, identifier):
        seen["zone"] = zone
        seen["in_transaction"] = [s.in_transaction() for s in sessions]
        await real_rate_limit(request, zone=zone, identifier=identifier)

    monkeypatch.setattr(analytics_routes, "rate_limit", observed_rate_limit)
    monkeypatch.setitem(app.dependency_overrides, get_db, capturing_get_db)

    body = await _summary(client, starter_token)
    assert seen.get("zone") == "general", seen
    assert seen["in_transaction"] == [False], seen  # one session: auth and RLS share it
    assert sum(p["leads"] for p in body["trend"]) == 1
    assert [(c["county"], c["leads"]) for c in body["by_county"]] == [("king", 1)]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_ongoing_comparison_periods_and_split(client, starter_user, starter_token):
    """30 days: current is days 30..1, previous 60..31. Today counts only in the
    window; day 61 counts nowhere. First-run leads are counted apart."""
    uid = starter_user.id
    sc = _config(uid)
    first = _job(uid, sc, _at(70))
    _leads(uid, first, _at(70), 3)  # before both periods
    for days_ago, n in ((61, 50), (60, 2), (31, 4), (30, 8), (1, 16), (0, 32)):
        _leads(uid, _job(uid, sc, _at(days_ago, 6)), _at(days_ago, 9), n)
    tax = _config(uid, record_type="tax_delinquent")
    _leads(uid, _job(uid, tax, _at(45)), _at(45), 5)  # a first run in the previous period
    _leads(uid, _job(uid, tax, _at(10)), _at(10), 7)  # tax's second run: ongoing

    body = await _summary(client, starter_token)
    cmp = body["ongoing_comparison"]
    assert (cmp["previous"]["leads"], cmp["previous"]["first_run_leads"]) == (2 + 4 + 5, 5)
    assert (cmp["current"]["leads"], cmp["current"]["first_run_leads"]) == (8 + 16 + 7, 0)
    assert cmp["history_complete"] is True
    # The window's own figures still start 29 days ago and include today.
    assert sum(p["leads"] for p in body["trend"]) == 16 + 32 + 7

    body = await _summary(client, starter_token, window=90)
    cmp = body["ongoing_comparison"]
    assert (cmp["current"]["leads"], cmp["current"]["first_run_leads"]) == (2 + 4 + 5 + 8 + 16 + 7 + 3 + 50, 5 + 3)
    assert (cmp["previous"]["leads"], cmp["history_complete"]) == (0, False)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_ongoing_comparison_young_account_is_not_complete(client, starter_user, starter_token):
    """The only scraper's first productive run is inside the previous period, so
    the baseline did not have a scraper delivering for all of it."""
    uid = starter_user.id
    sc = _config(uid)
    _leads(uid, _job(uid, sc, _at(59)), _at(59), 4)
    _leads(uid, _job(uid, sc, _at(5)), _at(5), 6)

    cmp = (await _summary(client, starter_token))["ongoing_comparison"]
    assert cmp["history_complete"] is False
    assert (cmp["previous"]["leads"], cmp["previous"]["first_run_leads"]) == (4, 4)
    assert (cmp["current"]["leads"], cmp["current"]["first_run_leads"]) == (6, 0)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_ongoing_comparison_history_starts_on_the_baseline_first_day(client, starter_user, starter_token):
    """A first run queued on the previous period's first day is a complete history;
    an unproductive earlier run does not count."""
    uid = starter_user.id
    sc = _config(uid)
    _leads(uid, _job(uid, sc, _at(80)), _at(80), 1, is_duplicate=True)
    _leads(uid, _job(uid, sc, _at(60, 1)), _at(60, 2), 3)

    cmp = (await _summary(client, starter_token))["ongoing_comparison"]
    assert cmp["history_complete"] is True
    assert cmp["previous"]["first_run_leads"] == 3

    with system_sync_session() as db:
        db.execute(text("DELETE FROM results WHERE user_id = :u AND created_at > :t"),
                   {"u": uid, "t": _at(70)})
        db.commit()
    _leads(uid, _job(uid, sc, _at(59, 1)), _at(59, 2), 3)
    cmp = (await _summary(client, starter_token))["ongoing_comparison"]
    assert cmp["history_complete"] is False


@pytest.mark.integration
@pytest.mark.asyncio
async def test_ongoing_comparison_history_ignores_today(client, starter_user, starter_token):
    """An older scraper's lead TODAY must not open the history gate of two closed
    periods: only scrapers with leads inside the periods count."""
    uid = starter_user.id
    old = _config(uid, county="pierce")
    _leads(uid, _job(uid, old, _at(80)), _at(80), 2)  # before both periods
    young = _config(uid)
    _leads(uid, _job(uid, young, _at(50)), _at(50), 1)  # first run inside the baseline
    _leads(uid, _job(uid, young, _at(40)), _at(40), 25)
    _leads(uid, _job(uid, young, _at(5)), _at(5), 30)

    cmp = (await _summary(client, starter_token))["ongoing_comparison"]
    assert cmp["history_complete"] is False
    _leads(uid, _job(uid, old, _at(0, 1)), _at(0, 2), 1)
    cmp_after = (await _summary(client, starter_token))["ongoing_comparison"]
    assert cmp_after == cmp
