"""Idempotent run start: POST /jobs with an idempotency key (migration 181).

A client whose create response was lost retries with the same key and must get the
job it already has, never a second run, including after that run finished. Real
Postgres, no mocks. POST /jobs is rate limited per user, so each case is its own
test (the autouse Redis flush and a fresh user reset the limit between tests).
"""
import importlib.util
import threading
import uuid
from pathlib import Path

import pytest
from httpx import AsyncClient
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from src.api.auth import create_secure_token, hash_password
from src.db.models import Job, ScraperConfig, User
from src.db.session import SyncSessionLocal, sync_engine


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
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession,
):
    """The same key from two accounts is two independent requests: one account's
    key can neither replay nor block another's run."""
    other = User(
        id=str(uuid.uuid4()), email=f"idem_{uuid.uuid4().hex[:10]}@test.bridgeleads.io",
        password_hash=hash_password("TestPass123!"), plan="business",
        records_used=0, records_limit=5000,
    )
    db.add(other)
    await db.commit()
    key = _key()
    mine = await _config(db, business_user)
    theirs = await _config(db, other)
    a = await client.post(
        "/jobs", json={"scraper_config_id": mine, "trigger": "manual", "idempotency_key": key},
        headers=_auth(business_token))
    b = await client.post(
        "/jobs", json={"scraper_config_id": theirs, "trigger": "manual", "idempotency_key": key},
        headers=_auth(create_secure_token(other.id)))
    assert (a.status_code, b.status_code) == (201, 201), (a.text, b.text)
    assert a.json()["id"] != b.json()["id"]
    assert await _jobs_for(db, mine) == [a.json()["id"]]
    assert await _jobs_for(db, theirs) == [b.json()["id"]]


async def test_a_replay_is_answered_even_at_the_create_limit(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    """The create limit (5 a minute) spends only on creates: a client whose create
    response was lost can still get its job back when the limit is used up."""
    first_key = _key()
    first_cfg = await _config(db, business_user)
    first = await client.post(
        "/jobs", json={"scraper_config_id": first_cfg, "trigger": "manual", "idempotency_key": first_key},
        headers=_auth(business_token))
    assert first.status_code == 201, first.text
    for _ in range(4):
        cfg = await _config(db, business_user)
        ok = await client.post(
            "/jobs", json={"scraper_config_id": cfg, "trigger": "manual", "idempotency_key": _key()},
            headers=_auth(business_token))
        assert ok.status_code == 201, ok.text
    blocked = await client.post(
        "/jobs", json={"scraper_config_id": await _config(db, business_user), "trigger": "manual",
                       "idempotency_key": _key()},
        headers=_auth(business_token))
    assert blocked.status_code == 429, blocked.text
    replay = await client.post(
        "/jobs", json={"scraper_config_id": first_cfg, "trigger": "manual", "idempotency_key": first_key},
        headers=_auth(business_token))
    assert replay.status_code == 201, replay.text
    assert replay.json()["id"] == first.json()["id"]


async def test_replay_matches_a_canonical_uuid_and_the_default_trigger(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    config_id = await _config(db, business_user)
    key = _key()
    first = await client.post(
        "/jobs", json={"scraper_config_id": config_id.upper(), "idempotency_key": key},
        headers=_auth(business_token))
    assert first.status_code == 201, first.text
    again = await client.post(
        "/jobs", json={"scraper_config_id": config_id, "trigger": "manual", "idempotency_key": key},
        headers=_auth(business_token))
    assert again.status_code == 201, again.text
    assert again.json()["id"] == first.json()["id"]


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


def _hold_then_commit(job: Job, inserted: threading.Event, max_hold_s: float = 10.0):
    """Insert ``job`` on another connection and hold its transaction open, so a
    request started meanwhile cannot see it, then commit as soon as that request
    is seen waiting on this insert: well inside the API's lock_timeout."""
    with SyncSessionLocal() as s:
        s.add(job)
        s.flush()
        pid = s.execute(text("SELECT pg_backend_pid()")).scalar_one()
        inserted.set()
        with SyncSessionLocal() as probe:
            for _ in range(int(max_hold_s / 0.01)):
                if probe.execute(text("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                                      "AND wait_event_type = 'Lock' AND wait_event = 'transactionid' "
                                      "AND :p = ANY(pg_blocking_pids(pid))"), {"p": pid}).scalar_one():
                    break
                probe.rollback()
                threading.Event().wait(0.01)
            else:
                raise AssertionError("the request never waited on the held insert")
        s.commit()


async def test_a_concurrent_create_with_the_same_key_is_replayed(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    """Forces the key-index race, as test_run_in_flight_guard forces the other. A
    FINISHED winner holds no run slot, so only the key index can fire: POST /jobs
    passes its replay read and run gate (the winner is uncommitted), blocks on the
    key index until the winner commits, and must replay it: 201, one job."""
    config_id = await _config(db, business_user)
    key = _key()
    winner_id = str(uuid.uuid4())
    inserted = threading.Event()
    holder = threading.Thread(target=_hold_then_commit, args=(
        Job(id=winner_id, user_id=business_user.id, scraper_config_id=config_id,
            status="done", trigger="manual", idempotency_key=key), inserted))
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


async def test_an_active_run_under_another_key_still_refuses_with_its_id(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    """The one-active-run index fires for a winner holding a DIFFERENT key: the
    keyed request finds nothing to replay and keeps the plain 409 naming the run
    that holds the slot, never a replay of someone else's job."""
    config_id = await _config(db, business_user)
    winner_id = str(uuid.uuid4())
    inserted = threading.Event()
    holder = threading.Thread(target=_hold_then_commit, args=(
        Job(id=winner_id, user_id=business_user.id, scraper_config_id=config_id,
            status="queued", trigger="manual", idempotency_key=_key()), inserted))
    holder.start()
    assert inserted.wait(10)
    resp = await client.post(
        "/jobs", json={"scraper_config_id": config_id, "trigger": "manual", "idempotency_key": _key()},
        headers=_auth(business_token))
    holder.join(10)
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"]["code"] == "run_in_flight"
    assert resp.json()["detail"]["job_id"] == winner_id
    assert await _jobs_for(db, config_id) == [winner_id]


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


def _mig181():
    path = Path(__file__).resolve().parents[1] / "alembic" / "versions" / "181_jobs_idempotency_key.py"
    spec = importlib.util.spec_from_file_location("_mig181", path)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    return mig


def _autocommit():
    return sync_engine.connect().execution_options(isolation_level="AUTOCOMMIT")


def _index_row(conn):
    return conn.execute(text(
        "SELECT pg_get_indexdef(i.indexrelid), i.indisvalid FROM pg_index i "
        "JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = 'uq_jobs_user_idempotency_key'"
    )).first()


def _has_column(conn) -> bool:
    return conn.execute(text(
        "SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' "
        "AND table_name = 'jobs' AND column_name = 'idempotency_key'"
    )).first() is not None


def test_migration_181_runs_down_and_up_again_and_reruns_cleanly():
    """Up, down and up on the suite's (guarded) test database; a second upgrade on
    a finished one is a no-op. The schema is always left as 181 builds it."""
    mig = _mig181()
    with _autocommit() as conn:
        try:
            mig._drop(conn)
            assert not _has_column(conn) and _index_row(conn) is None
            mig._add_column(conn)
            mig._build_index(conn)
            mig._add_column(conn)  # restart after the column already exists
            mig._build_index(conn)
            assert _has_column(conn)
            assert _index_row(conn) == (mig._INDEX_DEF, True)
        finally:
            mig._add_column(conn)
            mig._build_index(conn)


def test_migration_181_rebuilds_a_same_named_index_of_another_shape():
    mig = _mig181()
    with _autocommit() as conn:
        try:
            conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{mig._INDEX}"))
            # Not unique and no predicate: same name, wrong index.
            conn.execute(text(f"CREATE INDEX CONCURRENTLY {mig._INDEX} ON public.jobs (user_id)"))
            mig._build_index(conn)
            assert _index_row(conn) == (mig._INDEX_DEF, True)
        finally:
            mig._build_index(conn)


def test_migration_181_refuses_a_name_owned_by_something_else():
    """A table (or view, sequence...) holding the index's name in public would make
    CREATE INDEX IF NOT EXISTS skip the build and the migration pass without the
    guarantee. It must fail instead, and leave that object alone."""
    mig = _mig181()
    with _autocommit() as conn:
        try:
            conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{mig._INDEX}"))
            conn.execute(text(f"CREATE TABLE public.{mig._INDEX} (id int)"))
            with pytest.raises(RuntimeError, match="not an index on public.jobs"):
                mig._build_index(conn)
            assert conn.execute(text(f"SELECT to_regclass('public.{mig._INDEX}')")).scalar()
        finally:
            conn.execute(text(f"DROP TABLE IF EXISTS public.{mig._INDEX}"))
            mig._build_index(conn)


def test_the_model_declares_what_the_migration_builds_and_autogenerate_skips_it():
    import re

    idx = {i.name: i for i in Job.__table__.indexes}["uq_jobs_user_idempotency_key"]
    assert idx.unique
    assert [c.name for c in idx.columns] == ["user_id", "idempotency_key"]
    assert "idempotency_key IS NOT NULL" in str(idx.dialect_options["postgresql"]["where"])
    env = (Path(__file__).resolve().parents[1] / "alembic" / "env.py").read_text()
    block = re.search(r"CONCURRENT_INDEXES = \{(.*?)\}", env, re.S).group(1)
    assert '"uq_jobs_user_idempotency_key"' in block
