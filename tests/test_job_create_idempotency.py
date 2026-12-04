"""Idempotent run start: POST /jobs with an idempotency key (migration 181).

A client whose create response was lost retries with the same key and must get the
job it already has, never a second run, including after that run finished. Real
Postgres, no mocks. POST /jobs is rate limited per user, so each case is its own
test (the autouse Redis flush and a fresh user reset the limit between tests).
"""
import threading
import uuid

import pytest
from httpx import AsyncClient
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models import Job, ScraperConfig, User
from src.db.session import SyncSessionLocal


def _auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def _key() -> str:
    return uuid.uuid4().hex


async def _config(db: AsyncSession, user: User, active: bool = True) -> str:
    cfg = ScraperConfig(
        id=str(uuid.uuid4()), user_id=user.id, name="idempotent start",
        county="pierce", state="WA", record_type="probate", active=active,
        fields=[], enrichment=[], schedule={}, deliver={},
    )
    db.add(cfg)
    await db.commit()
    return cfg.id


async def _jobs_for(db: AsyncSession, config_id: str) -> list[str]:
    return [r[0] for r in (await db.execute(
        select(Job.id).where(Job.scraper_config_id == config_id)
    )).all()]


async def _set_status(db: AsyncSession, job_id: str, status: str) -> None:
    await db.execute(text("UPDATE jobs SET status = :s WHERE id = :i"), {"s": status, "i": job_id})
    await db.commit()


async def test_same_key_while_running_returns_the_same_job(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    config_id = await _config(db, business_user)
    body = {"scraper_config_id": config_id, "trigger": "manual", "idempotency_key": _key()}
    first = await client.post("/jobs", json=body, headers=_auth(business_token))
    assert first.status_code == 201, first.text
    again = await client.post("/jobs", json=body, headers=_auth(business_token))
    # A replay, not the 409 a keyless second click gets.
    assert again.status_code == 201, again.text
    assert again.json()["id"] == first.json()["id"]
    assert await _jobs_for(db, config_id) == [first.json()["id"]]


@pytest.mark.parametrize("status", ["done", "failed", "cancelled"])
async def test_same_key_after_the_run_ended_returns_it_and_starts_nothing(
    status, client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    """The gap this closes: without a key, a finished run lets a retry start a
    second one (test_run_in_flight_guard: a finished run allows a new one)."""
    config_id = await _config(db, business_user)
    body = {"scraper_config_id": config_id, "trigger": "manual", "idempotency_key": _key()}
    first = await client.post("/jobs", json=body, headers=_auth(business_token))
    assert first.status_code == 201, first.text
    await _set_status(db, first.json()["id"], status)
    again = await client.post("/jobs", json=body, headers=_auth(business_token))
    assert again.status_code == 201, again.text
    assert again.json()["id"] == first.json()["id"]
    assert again.json()["status"] == status
    assert await _jobs_for(db, config_id) == [first.json()["id"]]


async def test_replay_survives_the_scraper_being_deactivated(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    """A replay answers a request that was already accepted: a later change (here
    the scraper turned off, which makes a fresh create a 404) does not undo it."""
    config_id = await _config(db, business_user)
    body = {"scraper_config_id": config_id, "trigger": "manual", "idempotency_key": _key()}
    first = await client.post("/jobs", json=body, headers=_auth(business_token))
    assert first.status_code == 201, first.text
    await db.execute(text("UPDATE scraper_configs SET active = false WHERE id = :i"), {"i": config_id})
    await db.commit()
    again = await client.post("/jobs", json=body, headers=_auth(business_token))
    assert again.status_code == 201, again.text
    assert again.json()["id"] == first.json()["id"]


async def test_a_new_key_after_the_run_ended_starts_a_new_run(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    config_id = await _config(db, business_user)
    first = await client.post(
        "/jobs", json={"scraper_config_id": config_id, "trigger": "manual", "idempotency_key": _key()},
        headers=_auth(business_token))
    assert first.status_code == 201, first.text
    await _set_status(db, first.json()["id"], "done")
    second = await client.post(
        "/jobs", json={"scraper_config_id": config_id, "trigger": "manual", "idempotency_key": _key()},
        headers=_auth(business_token))
    assert second.status_code == 201, second.text
    assert second.json()["id"] != first.json()["id"]
    assert len(await _jobs_for(db, config_id)) == 2


async def test_same_key_for_another_scraper_is_422(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    a = await _config(db, business_user)
    b = await _config(db, business_user)
    key = _key()
    first = await client.post(
        "/jobs", json={"scraper_config_id": a, "trigger": "manual", "idempotency_key": key},
        headers=_auth(business_token))
    assert first.status_code == 201, first.text
    other = await client.post(
        "/jobs", json={"scraper_config_id": b, "trigger": "manual", "idempotency_key": key},
        headers=_auth(business_token))
    assert other.status_code == 422, other.text
    assert other.json()["detail"]["code"] == "idempotency_key_reused"
    assert await _jobs_for(db, b) == []


async def test_same_key_with_another_trigger_is_422(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    config_id = await _config(db, business_user)
    key = _key()
    first = await client.post(
        "/jobs", json={"scraper_config_id": config_id, "trigger": "manual", "idempotency_key": key},
        headers=_auth(business_token))
    assert first.status_code == 201, first.text
    await _set_status(db, first.json()["id"], "done")
    other = await client.post(
        "/jobs", json={"scraper_config_id": config_id, "trigger": "test", "idempotency_key": key},
        headers=_auth(business_token))
    assert other.status_code == 422, other.text
    assert other.json()["detail"]["code"] == "idempotency_key_reused"


async def test_keys_are_per_user(
    client: AsyncClient, business_token: str, business_user: User,
    starter_token: str, starter_user: User, db: AsyncSession,
):
    """The same key from two accounts is two independent requests: one account's
    key can neither replay nor block another's run."""
    key = _key()
    mine = await _config(db, business_user)
    theirs = await _config(db, starter_user)
    a = await client.post(
        "/jobs", json={"scraper_config_id": mine, "trigger": "manual", "idempotency_key": key},
        headers=_auth(business_token))
    assert a.status_code == 201, a.text
    b = await client.post(
        "/jobs", json={"scraper_config_id": theirs, "trigger": "manual", "idempotency_key": key},
        headers=_auth(starter_token))
    # Whatever the starter plan's own gates answer, it is never the other
    # account's job and never a key-reuse refusal.
    assert b.status_code != 422 or b.json().get("detail", {}).get("code") != "idempotency_key_reused"
    if b.status_code == 201:
        assert b.json()["id"] != a.json()["id"]


@pytest.mark.parametrize("bad", ["short", "has space in it", "x" * 65, "semi;colon-key"])
async def test_a_malformed_key_is_422(
    bad, client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    config_id = await _config(db, business_user)
    resp = await client.post(
        "/jobs", json={"scraper_config_id": config_id, "trigger": "manual", "idempotency_key": bad},
        headers=_auth(business_token))
    assert resp.status_code == 422
    assert await _jobs_for(db, config_id) == []


async def test_without_a_key_nothing_changes(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    config_id = await _config(db, business_user)
    body = {"scraper_config_id": config_id, "trigger": "manual"}
    first = await client.post("/jobs", json=body, headers=_auth(business_token))
    assert first.status_code == 201, first.text
    second = await client.post("/jobs", json=body, headers=_auth(business_token))
    assert second.status_code == 409
    assert second.json()["detail"]["code"] == "run_in_flight"
    job = (await db.execute(select(Job).where(Job.id == first.json()["id"]))).scalar_one()
    assert job.idempotency_key is None


@pytest.mark.parametrize("winner_status", ["done", "queued"])
async def test_a_concurrent_create_with_the_same_key_is_replayed(
    winner_status, client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    """Forces the race deterministically, as test_run_in_flight_guard does. Another
    connection inserts a job carrying the same key and holds its transaction open,
    so POST /jobs passes its replay read and run gate (it cannot see uncommitted
    rows), then blocks on a unique index until that commits. A finished winner
    trips the key index; an active one may trip the one-active index first. Either
    way the answer is the winner's job, 201, never a 409, 500 or a second run."""
    config_id = await _config(db, business_user)
    user_id = business_user.id
    key = _key()
    winner_id = str(uuid.uuid4())
    inserted = threading.Event()

    def _hold_then_commit():
        with SyncSessionLocal() as s:
            s.add(Job(id=winner_id, user_id=user_id, scraper_config_id=config_id,
                      status=winner_status, trigger="manual", idempotency_key=key))
            s.flush()
            inserted.set()
            threading.Event().wait(2.0)  # POST /jobs runs and blocks meanwhile
            s.commit()

    holder = threading.Thread(target=_hold_then_commit)
    holder.start()
    assert inserted.wait(10)
    resp = await client.post(
        "/jobs", json={"scraper_config_id": config_id, "trigger": "manual", "idempotency_key": key},
        headers=_auth(business_token))
    holder.join(10)
    assert resp.status_code == 201, resp.text
    assert resp.json()["id"] == winner_id
    assert await _jobs_for(db, config_id) == [winner_id]
    assert (await client.get("/jobs", headers=_auth(business_token))).status_code == 200


def test_the_key_index_is_partial_and_per_user():
    with SyncSessionLocal() as s:
        row = s.execute(text(
            "SELECT pg_get_indexdef(c.oid), i.indisunique, i.indisvalid FROM pg_class c "
            "JOIN pg_index i ON i.indexrelid = c.oid WHERE c.relname = 'uq_jobs_user_idempotency_key'"
        )).first()
    assert row is not None, "migration 181's index is missing"
    indexdef, unique, valid = row
    assert unique and valid
    assert "(user_id, idempotency_key)" in indexdef
    assert "idempotency_key IS NOT NULL" in indexdef
