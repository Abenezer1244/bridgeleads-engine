"""POST /api/v1/scrapers/{id}/runs (P3c-2b). Real Postgres and Redis.

The run start is the dashboard's own (routes/jobs.start_run): the same replay, rate
limits and gates. The task is published to the test broker; no worker runs, so nothing
is scraped and nothing is delivered.
"""
from __future__ import annotations

import asyncio
import uuid

import pytest
from fastapi import HTTPException
from sqlalchemy import select, text, update

from src.api import public_keys as pk
from src.api.entitlements import county_cap_violation, plan_limit_http
from src.api.errors import RunRefusedHTTPException
from src.api.v1.scrapers import _v1_refusal
from src.config import settings
from src.config.constants import API_TRIGGER
from src.db.models import Job, ScraperConfig, User
from src.db.session import SyncSessionLocal

pytestmark = pytest.mark.asyncio


@pytest.fixture(autouse=True)
def enabled(monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", True)


async def _key(db, user, scopes=("runs:write",)) -> dict[str, str]:
    _, token = await pk.mint_key(db, user.id, name="ci", scopes=list(scopes),
                                 session_generation=int(user.credential_generation or 0))
    await db.commit()
    return {"Authorization": f"Bearer {token}"}


async def _config(db, user, *, deliver=None, active=True, record_type="probate") -> str:
    cid = str(uuid.uuid4())
    db.add(ScraperConfig(id=cid, user_id=user.id, name="API probate", county="pierce",
                         state="WA", record_type=record_type, fields=[], enrichment={},
                         schedule={"frequency": "manual"}, deliver=deliver or {},
                         active=active))
    await db.commit()
    return cid


async def _jobs(db, cid) -> list[Job]:
    db.expire_all()
    return list((await db.execute(select(Job).where(Job.scraper_config_id == cid))).scalars())


def _idem() -> str:
    return uuid.uuid4().hex


async def _start(client, auth, cid, key=None, **headers):
    h = {**auth, **headers}
    if key is not None:
        h["Idempotency-Key"] = key
    return await client.post(f"/api/v1/scrapers/{cid}/runs", headers=h)


async def test_a_new_run_then_its_replay(client, db, business_user):
    cid = await _config(db, business_user)
    auth, key = await _key(db, business_user), _idem()
    first = await _start(client, auth, cid, key)
    assert first.status_code == 201, first.text
    run = first.json()
    assert (run["scraper_id"], run["status"], run["trigger"], run["lead_count"]) == (
        cid, "pending", "api", None)
    again = await _start(client, auth, cid, key)
    assert again.status_code == 200 and again.json()["id"] == run["id"]
    [job] = await _jobs(db, cid)
    assert (job.id, job.trigger, job.idempotency_key) == (run["id"], API_TRIGGER, key)


async def test_the_answer_shows_what_the_worker_did_since(client, db, business_user, monkeypatch):
    """A worker that picks the run up before the answer is written: the 201 and a later
    replay show its state, never the identity map's stale copy."""
    from src.workers.tasks import run_scrape_job

    def picked_up(args, **kw):  # the broker seam: the worker starts at once
        with SyncSessionLocal() as s:
            s.execute(text("UPDATE jobs SET status = 'scraping' WHERE id = :j"), {"j": args[0]})
            s.commit()
    monkeypatch.setattr(run_scrape_job, "apply_async", picked_up)
    cid = await _config(db, business_user)
    auth, key = await _key(db, business_user), _idem()
    first = await _start(client, auth, cid, key)
    assert (first.status_code, first.json()["status"]) == (201, "scraping"), first.text
    again = await _start(client, auth, cid, key)
    assert (again.status_code, again.json()["status"]) == (200, "scraping")


async def test_the_create_limit_answers_429_with_retry_after_and_still_replays(
        client, db, business_user):
    configs = [await _config(db, business_user) for _ in range(6)]
    auth, first_key = await _key(db, business_user), _idem()
    first = await _start(client, auth, configs[0], first_key)
    assert first.status_code == 201, first.text
    for cid in configs[1:5]:
        assert (await _start(client, auth, cid, _idem())).status_code == 201
    blocked = await _start(client, auth, configs[5], _idem())
    assert (blocked.status_code, blocked.json()["error"]["code"]) == (429, "rate_limited")
    assert int(blocked.headers["Retry-After"]) >= 1
    replay = await _start(client, auth, configs[0], first_key)
    assert (replay.status_code, replay.json()["id"]) == (200, first.json()["id"])


async def test_concurrent_twins_start_one_run(client, db, business_user):
    cid = await _config(db, business_user)
    auth, key = await _key(db, business_user), _idem()
    a, b = await asyncio.gather(_start(client, auth, cid, key), _start(client, auth, cid, key))
    assert sorted((a.status_code, b.status_code)) == [200, 201], (a.text, b.text)
    assert a.json()["id"] == b.json()["id"]
    assert len(await _jobs(db, cid)) == 1


async def test_a_key_is_one_request_across_scrapers_and_the_dashboard(
        client, db, business_user, business_token):
    one, two = await _config(db, business_user), await _config(db, business_user)
    auth, key = await _key(db, business_user), _idem()
    assert (await _start(client, auth, one, key)).status_code == 201
    r = await _start(client, auth, two, key)
    assert (r.status_code, r.json()["error"]["code"]) == (422, "idempotency_key_reused")
    # A dashboard run's key replays nothing through the API (different trigger).
    dash_key = _idem()
    d = await client.post("/jobs", json={"scraper_config_id": two, "trigger": "manual",
                                         "idempotency_key": dash_key},
                          headers={"Authorization": f"Bearer {business_token}"})
    assert d.status_code == 201, d.text
    r = await _start(client, auth, two, dash_key)
    assert (r.status_code, r.json()["error"]["code"]) == (422, "idempotency_key_reused")
    assert len(await _jobs(db, two)) == 1


async def test_the_key_is_required_and_strict(client, db, business_user):
    cid = await _config(db, business_user)
    auth = await _key(db, business_user)
    for key in (None, "short", "x" * 65, "has space!", "dot.not.allowed"):
        r = await _start(client, auth, cid, key)
        assert (r.status_code, r.json()["error"]["code"]) == (422, "invalid_request"), key
    r = await client.post(f"/api/v1/scrapers/{cid}/runs",
                          headers=[("Authorization", auth["Authorization"]),
                                   ("Idempotency-Key", _idem()), ("Idempotency-Key", _idem())])
    assert (r.status_code, r.json()["error"]["code"]) == (422, "invalid_request")
    assert await _jobs(db, cid) == []


async def test_a_scraper_with_side_effects_never_runs_but_an_accepted_run_replays(
        client, db, business_user):
    risky = await _config(db, business_user, deliver={"emails": ["owner@test.bridgeleads.io"]})
    cid = await _config(db, business_user)  # before any request: a refusal rolls back
    auth = await _key(db, business_user)
    r = await _start(client, auth, risky, _idem())
    assert (r.status_code, r.json()["error"]["code"]) == (422, "api_run_unsupported")
    assert await _jobs(db, risky) == []
    # Accepted while plain; a later edit adds an email: the same key still replays it.
    key = _idem()
    assert (await _start(client, auth, cid, key)).status_code == 201
    await db.execute(update(ScraperConfig).where(ScraperConfig.id == cid)
                     .values(deliver={"emails": ["owner@test.bridgeleads.io"]}))
    await db.commit()
    assert (await _start(client, auth, cid, key)).status_code == 200


async def test_a_running_scraper_conflicts_without_naming_the_run(client, db, business_user):
    cid = await _config(db, business_user)
    busy = str(uuid.uuid4())
    db.add(Job(id=busy, user_id=business_user.id, scraper_config_id=cid, status="scraping",
               trigger="scheduled"))
    await db.commit()
    auth = await _key(db, business_user)
    r = await _start(client, auth, cid, _idem())
    assert (r.status_code, r.json()["error"]["code"]) == (409, "run_in_flight")
    assert busy not in r.text


async def test_missing_deleted_and_foreign_scrapers_are_not_found(client, db, business_user,
                                                                 starter_user):
    gone = await _config(db, business_user, active=False)
    theirs = await _config(db, starter_user)
    auth = await _key(db, business_user)
    for cid in (gone, theirs, str(uuid.uuid4())):
        r = await _start(client, auth, cid, _idem())
        assert (r.status_code, r.json()["error"]["code"]) == (404, "scraper_not_found")
    assert await _jobs(db, theirs) == []


async def test_over_the_limit_is_a_402_without_usage_numbers(client, db, business_user):
    await db.execute(update(User).where(User.id == business_user.id).values(records_used=987654))
    await db.commit()
    cid = await _config(db, business_user)
    auth = await _key(db, business_user)
    r = await _start(client, auth, cid, _idem())
    assert (r.status_code, r.json()["error"]["code"]) == (402, "over_limit")
    assert r.json()["error"]["message"] == "Your account has reached its record limit."
    assert "987654" not in r.text and "5000" not in r.text
    assert await _jobs(db, cid) == []


async def test_a_record_type_no_county_source_serves(client, db, business_user):
    cid = await _config(db, business_user, record_type="eviction")
    auth = await _key(db, business_user)
    r = await _start(client, auth, cid, _idem())
    assert (r.status_code, r.json()["error"]["code"]) == (422, "connector_unavailable"), r.text


async def test_starting_needs_runs_write(client, db, business_user):
    cid = await _config(db, business_user)
    auth = await _key(db, business_user, scopes=("runs:read", "scrapers:read"))
    r = await _start(client, auth, cid, _idem())
    assert (r.status_code, r.json()["error"]["code"]) == (403, "insufficient_scope")
    assert await _jobs(db, cid) == []


async def test_every_dashboard_refusal_maps_to_a_fixed_v1_error():
    cases = [
        (RunRefusedHTTPException("ended", "Your plan ended on 2026-05-01 at 9 records.", None),
         402, "ended"),
        (RunRefusedHTTPException("frozen", "Card ending 4242 failed.", None), 402, "frozen"),
        (HTTPException(402, detail="Some sentence with 1234 records."), 402, "run_refused"),
        (HTTPException(429, detail="slow", headers={"Retry-After": "7", "X-Other": "1"}),
         429, "rate_limited"),
        (plan_limit_http(county_cap_violation("starter", 1234, 9)), 402, "not_entitled"),
        (HTTPException(400, detail="raw dashboard words 1234"), 400, "run_refused"),
    ]
    for exc, status, code in cases:
        mapped = _v1_refusal(exc)
        assert (mapped.status_code, mapped.code) == (status, code)
        for leak in ("2026-05-01", "4242", "1234", "9 records", "starter", "upgrade"):
            assert leak not in mapped.detail.lower()
    assert _v1_refusal(cases[3][0]).headers == {"Retry-After": "7"}


async def test_a_run_started_here_is_listed_with_its_trigger(client, db, business_user):
    cid = await _config(db, business_user)
    auth = await _key(db, business_user, scopes=("runs:write", "runs:read"))
    run = (await _start(client, auth, cid, _idem())).json()
    got = (await client.get(f"/api/v1/runs/{run['id']}", headers=auth)).json()
    assert got == run
    assert (await db.execute(text("SELECT count(*) FROM jobs WHERE trigger = 'api' AND "
                                  "scraper_config_id = :c"), {"c": cid})).scalar() == 1


@pytest.mark.parametrize("change, code", [("revoke", 401), ("sign_out", 401), ("downgrade", 403)])
async def test_a_key_that_stopped_working_while_the_request_waited_starts_nothing(
        client, db, business_user, monkeypatch, change, code):
    from src.api.middleware.rate_limit import rate_limit as real

    auth, uid = await _key(db, business_user), business_user.id
    cid = await _config(db, business_user)

    async def meanwhile(request, zone, **kw):
        if zone == "jobs":  # the last wait before the write
            with SyncSessionLocal() as s:
                s.execute(text({"revoke": "UPDATE api_keys SET revoked_at = now() WHERE user_id = :u",
                                "sign_out": "UPDATE users SET credential_generation = credential_generation + 1 "
                                            "WHERE id = :u",
                                "downgrade": "UPDATE users SET plan = 'starter' WHERE id = :u"}[change]), {"u": uid})
                s.commit()
        await real(request, zone=zone, **kw)

    monkeypatch.setattr("src.api.routes.jobs.rate_limit", meanwhile)
    r = await _start(client, auth, cid, _idem())
    assert r.status_code == code, r.text
    assert await _jobs(db, cid) == []
