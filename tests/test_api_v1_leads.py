"""GET /api/v1/leads and /api/v1/leads/{id} (P3b). Real Postgres and Redis.

The public list must be exactly the dashboard's: for every run, the ids GET
/jobs/{id}/results (default view) lists, and an independently written expected set,
so a shared predicate regression cannot pass both sides.
"""

from __future__ import annotations

import base64
import logging
import uuid
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import event, func, select, text

import src.db.session as db_session
from src.api import public_keys as pk
from src.api.delivered_leads import delivered_leads
from src.config import settings
from src.db.models import ApiKey, Job, Result, ScraperConfig, User

pytestmark = pytest.mark.asyncio

_PW = "TestPass123!"
_T = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def enabled(monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", True)


@contextmanager
def app_sql():
    """Every statement the app's engine runs inside the block."""
    seen: list[str] = []
    engine = db_session.async_engine.sync_engine

    def _on(conn, cursor, statement, *args):
        seen.append(statement)

    event.listen(engine, "before_cursor_execute", _on)
    try:
        yield seen
    finally:
        event.remove(engine, "before_cursor_execute", _on)


async def _key(db, user, scopes=("leads:read",)) -> dict[str, str]:
    _, token = await pk.mint_key(db, user.id, name="ci", scopes=list(scopes),
                                 session_generation=int(user.credential_generation or 0))
    await db.commit()
    return {"Authorization": f"Bearer {token}"}


async def _dash(client, user) -> dict[str, str]:
    r = await client.post("/auth/login", json={"email": user.email, "password": _PW})
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


async def _config(db, user, *, county="king", state="WA", record_type="probate") -> str:
    cid = str(uuid.uuid4())
    db.add(ScraperConfig(id=cid, user_id=user.id, name="cfg", county=county, state=state,
                         record_type=record_type, fields=[], enrichment=[],
                         schedule={"frequency": "manual"}, deliver={}))
    await db.commit()
    return cid


async def _job(db, user, config_id, *, status="done", finished_at=_T) -> str:
    jid = str(uuid.uuid4())
    db.add(Job(id=jid, user_id=user.id, scraper_config_id=config_id, status=status,
               finished_at=finished_at if status == "done" else None,
               started_at=_T - timedelta(hours=1)))
    await db.commit()
    return jid


async def _row(db, user, job_id, **kw) -> str:
    rid = kw.pop("id", None) or str(uuid.uuid4())
    kw.setdefault("party_name", "ESTATE OF A")
    kw.setdefault("property_address", "1 MAIN ST")
    db.add(Result(id=rid, job_id=job_id, user_id=user.id, **kw))
    await db.commit()
    return rid


async def _all_public(client, auth, **params) -> list[dict]:
    out, cursor = [], None
    while True:
        q = {**params, "limit": 2} | ({"cursor": cursor} if cursor else {})
        r = await client.get("/api/v1/leads", params=q, headers=auth)
        assert r.status_code == 200, r.text
        page = r.json()
        out += page["data"]
        if not page["has_more"]:
            return out
        cursor = page["next_cursor"]


async def _dashboard_ids(client, dash, job_id) -> set[str]:
    r = await client.get(f"/jobs/{job_id}/results", params={"page_size": 500}, headers=dash)
    assert r.status_code == 200, r.text
    return {item["id"] for item in r.json()["items"]}


# ── the delivered set ─────────────────────────────────────────────────────────

async def test_the_public_list_is_the_dashboards_list(client, db, business_user):
    cfg = await _config(db, business_user)
    done = await _job(db, business_user, cfg)
    failed = await _job(db, business_user, cfg, status="failed")
    running = await _job(db, business_user, cfg, status="enriching")
    expected = {
        await _row(db, business_user, done),
        await _row(db, business_user, done, property_address=None, mailing_address="PO BOX 1"),
    }
    # Not delivered: each rule on its own.
    await _row(db, business_user, done, property_address=None, mailing_address=None)  # no address
    await _row(db, business_user, done, property_address="(enrichment unavailable)")
    await _row(db, business_user, done, is_duplicate=True, duplicate_reason="prior_run")
    await _row(db, business_user, done, is_duplicate=True, duplicate_reason="same_run")
    for reason in ("over_quota", "not_qualified", "no_address"):
        await _row(db, business_user, done, enrichment_data={"delivery_excluded_reason": reason})
    await _row(db, business_user, failed)
    await _row(db, business_user, running)

    auth = await _key(db, business_user)
    dash = await _dash(client, business_user)
    public = {lead["id"] for lead in await _all_public(client, auth)}
    assert public == expected
    for job in (done, failed, running):
        assert {lead["id"] for lead in await _all_public(client, auth, run_id=job)} \
            == await _dashboard_ids(client, dash, job) \
            == (expected if job == done else set())
    # The detail route agrees row by row.
    every = (await db.execute(select(Result.id).where(Result.user_id == business_user.id))).scalars()
    for rid in every:
        r = await client.get(f"/api/v1/leads/{rid}", headers=auth)
        if rid in expected:
            assert r.status_code == 200 and r.json()["id"] == rid
        else:
            assert (r.status_code, r.json()["error"]["code"]) == (404, "lead_not_found")


async def test_privacy_suppressed_and_capped_tax_rows_are_not_leads(client, db, business_user):
    cfg = await _config(db, business_user, record_type="tax_delinquent", county="pierce")
    done = await _job(db, business_user, cfg)
    kept = await _row(db, business_user, done, delinquent_bill_year=datetime.now(UTC).year - 1)
    await _row(db, business_user, done, delinquent_bill_year=datetime.now(UTC).year - 6)
    hidden = await _row(db, business_user, done)
    await db.execute(text("SET LOCAL session_replication_role = replica"))
    await db.execute(text("UPDATE results SET privacy_suppressed_at = now(), privacy_suppression_id = :s "
                          "WHERE id = :i"), {"i": hidden, "s": str(uuid.uuid4())})
    await db.commit()
    auth = await _key(db, business_user)
    dash = await _dash(client, business_user)
    assert {lead["id"] for lead in await _all_public(client, auth)} == {kept} \
        == await _dashboard_ids(client, dash, done)


async def test_another_accounts_leads_never_show(client, db, business_user, starter_user):
    cfg = await _config(db, starter_user)
    theirs = await _row(db, starter_user, await _job(db, starter_user, cfg))
    auth = await _key(db, business_user)
    assert await _all_public(client, auth) == []
    r = await client.get(f"/api/v1/leads/{theirs}", headers=auth)
    assert (r.status_code, r.json()["error"]["code"]) == (404, "lead_not_found")
    r = await client.get("/api/v1/leads", params={"run_id": (await db.execute(
        select(Result.job_id).where(Result.id == theirs))).scalar_one()}, headers=auth)
    assert r.json()["data"] == []
    assert (await client.get("/api/v1/leads/not-a-uuid", headers=auth)).status_code == 422


# ── delivery time, order, paging ──────────────────────────────────────────────

async def test_delivery_time_and_order(client, db, business_user):
    cfg = await _config(db, business_user)
    early = await _job(db, business_user, cfg, finished_at=_T)
    late_job = await _job(db, business_user, cfg, finished_at=_T + timedelta(days=1))
    plain = await _row(db, business_user, early)
    released = await _row(db, business_user, early, enrichment_data={"late_delivery": {
        "delivered_at": (_T + timedelta(days=2)).isoformat()}})
    naive = await _row(db, business_user, early, enrichment_data={"late_delivery": {
        "delivered_at": "2026-06-05T08:00:00"}})
    bad_rows = [await _row(db, business_user, early,
                           enrichment_data={"late_delivery": {"delivered_at": bad}})
                for bad in ("2026-13-01T00:00:00Z", "2026-02-30T12:00:00+00:00",
                            "2026-12-19Tgarbage", "infinity", 7, None,
                            "0001-01-01T00:00:00+01:00", "9999-12-31T23:59:59-01:00")]
    newer = await _row(db, business_user, late_job)
    auth = await _key(db, business_user)
    leads = await _all_public(client, auth)
    when = {lead["id"]: datetime.fromisoformat(lead["delivered_at"]) for lead in leads}
    assert when[plain] == _T and when[newer] == _T + timedelta(days=1)
    assert when[released] == _T + timedelta(days=2)
    assert when[naive] == datetime(2026, 6, 5, 8, tzinfo=UTC)
    assert len(leads) == 12 and len(when) == 12  # malformed stamps fall back, never abort
    assert all(when[r] == _T for r in bad_rows)  # each to its run's finish, exactly
    assert [lead["id"] for lead in leads] == [
        r for r, _ in sorted(when.items(), key=lambda kv: (kv[1], kv[0]), reverse=True)]

    after = await _all_public(client, auth, delivered_after=(_T + timedelta(days=1)).isoformat())
    assert {lead["id"] for lead in after} == {released, naive}  # exclusive bound
    before = await _all_public(client, auth, delivered_before=(_T + timedelta(days=1)).isoformat())
    assert newer not in {lead["id"] for lead in before} and plain in {lead["id"] for lead in before}


async def test_many_ties_page_without_gaps_or_repeats(client, db, business_user):
    cfg = await _config(db, business_user)
    job = await _job(db, business_user, cfg)
    made = {await _row(db, business_user, job) for _ in range(7)}
    auth = await _key(db, business_user)
    for limit in (1, 2, 3, 100):
        seen, cursor = [], None
        while True:
            q = {"limit": limit} | ({"cursor": cursor} if cursor else {})
            page = (await client.get("/api/v1/leads", params=q, headers=auth)).json()
            seen += [lead["id"] for lead in page["data"]]
            if not page["has_more"]:
                break
            cursor = page["next_cursor"]
        assert sorted(seen) == sorted(made) and len(seen) == 7, limit
    for bad in ("garbage", "", "x" * 201):
        r = await client.get("/api/v1/leads", params={"cursor": bad}, headers=auth)
        assert r.status_code == 422, bad


async def test_filters(client, db, business_user):
    king = await _job(db, business_user, await _config(db, business_user))
    pierce = await _job(db, business_user, await _config(
        db, business_user, county="pierce", record_type="tax_delinquent"))
    a = await _row(db, business_user, king)
    b = await _row(db, business_user, pierce)
    auth = await _key(db, business_user)

    async def ids(**p):
        return {lead["id"] for lead in await _all_public(client, auth, **p)}
    assert await ids(county="KING") == {a}
    assert await ids(state="wa") == {a, b}
    assert await ids(record_type="tax_delinquent") == {b}
    assert await ids(run_id=pierce) == {b}
    assert await ids(county="k_ng") == set()  # never a LIKE wildcard
    r = await client.get("/api/v1/leads", params={"record_type": "eviction"}, headers=auth)
    assert r.json()["error"]["code"] == "invalid_record_type"


# ── projection, contacts, billing ─────────────────────────────────────────────

async def test_the_public_shape_and_contacts(client, db, business_user):
    cfg = await _config(db, business_user)
    job = await _job(db, business_user, cfg)
    rid = await _row(db, business_user, job, party_name="SMITH &amp; JONES ",
                     parcel_id="123", enrichment_data={"source": "x", "_internal": 1},
                     phones=[{"number": "2065550100", "type": "Mobile"}, {"bad": 1}],
                     emails=["a@b.co", 3], skip_trace_status="hit")
    legacy = await _row(db, business_user, job, phone="2065550111", phone_type="Landline",
                        email="old@b.co", skip_trace_status="hit")
    plain = await _key(db, business_user)
    both = await _key(db, business_user, scopes=("leads:read", "contacts:read"))
    lead = (await client.get(f"/api/v1/leads/{rid}", headers=plain)).json()
    assert lead["contacts"] is None and lead["party_name"] == "SMITH & JONES"
    assert (lead["county"], lead["state"], lead["record_type"]) == ("king", "WA", "probate")
    assert lead["run_id"] == job and lead["scraper_id"] == cfg
    for leak in ("enrichment_data", "is_duplicate", "dedup_hash", "_internal", "2065550100",
                 "duplicate_reason", "qualification"):
        assert leak not in str(lead)

    r = await client.get(f"/api/v1/leads/{rid}?include_contacts=true", headers=plain)
    assert (r.status_code, r.json()["error"]["code"]) == (403, "insufficient_scope")
    r = await client.get("/api/v1/leads?include_contacts=true", headers=plain)
    assert r.status_code == 403
    got = (await client.get(f"/api/v1/leads/{rid}?include_contacts=true", headers=both)).json()
    assert got["contacts"] == {"phones": [{"number": "2065550100", "type": "Mobile"}],
                               "emails": ["a@b.co"], "skip_trace_status": "hit"}
    old = (await client.get(f"/api/v1/leads/{legacy}?include_contacts=true", headers=both)).json()
    assert old["contacts"]["phones"] == [{"number": "2065550111", "type": "Landline"}]
    assert old["contacts"]["emails"] == ["old@b.co"]
    contacts_only = await _key(db, business_user, scopes=("contacts:read",))
    assert (await client.get("/api/v1/leads", headers=contacts_only)).status_code == 403


async def test_reading_leads_bills_nothing(client, db, business_user):
    uid = business_user.id
    cfg = await _config(db, business_user)
    job = await _job(db, business_user, cfg)
    await _row(db, business_user, job)
    before = (await db.execute(select(User.records_used).where(User.id == uid))).scalar_one()
    statuses = (await db.execute(select(func.count()).select_from(Result).where(
        Result.user_id == uid, Result.skip_trace_status != "not_attempted"))).scalar_one()
    auth = await _key(db, business_user, scopes=("leads:read", "contacts:read"))
    for _ in range(3):
        await _all_public(client, auth, include_contacts="true")
    db.expire_all()
    assert (await db.execute(select(User.records_used).where(User.id == uid))
            ).scalar_one() == before
    assert (await db.execute(select(func.count()).select_from(Result).where(
        Result.user_id == uid, Result.skip_trace_status != "not_attempted"))).scalar_one() == statuses
    assert (await db.execute(select(Job.status).where(Job.id == job))).scalar_one() == "done"


async def test_a_naive_stamp_is_utc_whatever_the_server_zone(db, business_user):
    job = await _job(db, business_user, await _config(db, business_user))
    rid = await _row(db, business_user, job, enrichment_data={"late_delivery": {
        "delivered_at": "2026-06-05T08:00:00"}})
    await db.execute(text("SET LOCAL TIME ZONE 'America/Los_Angeles'"))
    got = (await db.execute(delivered_leads(business_user.id, date(2026, 6, 5), Result.id)
                            .where(Result.id == rid))).one()
    assert got.delivered_at == datetime(2026, 6, 5, 8, tzinfo=UTC)
    await db.rollback()


async def test_a_job_on_another_accounts_scraper_is_not_listed(client, db, business_user,
                                                                starter_user):
    theirs = await _config(db, starter_user)
    job = await _job(db, business_user, theirs)  # corrupt ownership: fail closed
    rid = await _row(db, business_user, job)
    auth = await _key(db, business_user)
    assert await _all_public(client, auth) == []
    assert (await client.get(f"/api/v1/leads/{rid}", headers=auth)).status_code == 404


async def test_a_malformed_row_never_logs_its_values(client, db, business_user, caplog):
    job = await _job(db, business_user, await _config(db, business_user))
    rid = await _row(db, business_user, job, party_name="ZEBULON QUARTERMAIN",
                     enrichment_data=["ZEBULON QUARTERMAIN", "77 SECRET LN"])
    auth = await _key(db, business_user)
    caplog.set_level(logging.DEBUG)
    r = await client.get(f"/api/v1/leads/{rid}", headers=auth)
    assert r.status_code == 200 and r.json()["party_name"] == "ZEBULON QUARTERMAIN"
    assert "77 SECRET LN" not in r.text and "77 SECRET LN" not in caplog.text


async def test_contacts_need_the_scope_before_anything_is_charged(client, db, business_user):
    job = await _job(db, business_user, await _config(db, business_user))
    await _row(db, business_user, job, phones=[{"number": "2065550100", "type": None}])
    plain = await _key(db, business_user)
    with app_sql() as seen:
        r = await client.get("/api/v1/leads?include_contacts=true", headers=plain)
    assert (r.status_code, r.json()["error"]["code"]) == (403, "insufficient_scope")
    assert not any("results" in q for q in seen)  # no lead query
    db.expire_all()
    assert (await db.execute(select(ApiKey.last_used_at))).scalar_one() is None

    with app_sql() as seen:
        assert (await client.get("/api/v1/leads", headers=plain)).status_code == 200
    lead_sql = [q for q in seen if "FROM results" in q]
    assert lead_sql and not any(c in q for q in lead_sql
                                for c in ("results.phone", "results.email", "results.phones",
                                          "results.emails", "skip_trace_status"))
    assert not any(q.lstrip().upper().startswith(("INSERT", "DELETE")) for q in seen)
    assert all("api_keys" in q for q in seen if q.lstrip().upper().startswith("UPDATE"))


async def test_cursors_and_bounds_only_in_the_form_handed_out(client, db, business_user):
    job = await _job(db, business_user, await _config(db, business_user))
    for _ in range(2):
        await _row(db, business_user, job)
    auth = await _key(db, business_user)
    page = (await client.get("/api/v1/leads", params={"limit": 1}, headers=auth)).json()
    raw = base64.urlsafe_b64decode(page["next_cursor"] + "==").decode()
    when, rid = raw.split("|")
    for variant in (f"{when}|{rid.upper()}", f"{when}|{rid.replace('-', '')}",
                    f"{datetime.fromisoformat(when).astimezone(UTC).isoformat()}|{rid}"
                    if not when.endswith("+00:00") else f"{when[:-6]}Z|{rid}"):
        bad = base64.urlsafe_b64encode(variant.encode()).decode().rstrip("=")
        r = await client.get("/api/v1/leads", params={"cursor": bad}, headers=auth)
        assert (r.status_code, r.json()["error"]["code"]) == (422, "invalid_cursor"), variant
    r = await client.get("/api/v1/leads", params={"delivered_after": "0001-01-01T00:00:00+01:00"},
                         headers=auth)
    assert (r.status_code, r.json()["error"]["code"]) == (422, "invalid_delivered_range")


async def test_include_contacts_is_one_parameter_and_must_be_a_boolean(client, db, business_user):
    from src.api.v1.app import app as v1
    for path in ("/leads", "/leads/{lead_id}"):
        names = [p["name"] for p in v1.openapi()["paths"][path]["get"]["parameters"]]
        assert names.count("include_contacts") == 1, path
    auth = await _key(db, business_user)
    r = await client.get("/api/v1/leads", params={"include_contacts": "maybe"}, headers=auth)
    assert (r.status_code, r.json()["error"]["code"]) == (422, "invalid_request")
