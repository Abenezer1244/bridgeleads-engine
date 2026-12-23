"""Idempotent batch create: POST /batches with an idempotency key (migration 187).

A client whose create response was lost (a timeout, a double click, a proxy retry)
retries with the same key and must get the batch it already has, never a second
fan-out of paid scrapes. Real Postgres and Redis, no mocks. The forced races prove
the request was blocked by the held winner (pg_blocking_pids) before releasing it.
"""
import asyncio
import importlib.util
import re
import threading
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from httpx import AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

from src.api.auth import create_secure_token, hash_password
from src.api.routes.batches import _request_fingerprint
from src.api.schemas import BatchCreateRequest
from src.db.models import BatchRun, ScraperBatch, ScraperConfig, User
from src.db.session import sync_engine
from tests.test_concurrency_integrity import _held_engine, _wait_blocked_by

_BODY = {"state": "WA", "counties": ["king"], "record_types": ["probate"]}


def _auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def _key() -> str:
    return uuid.uuid4().hex


# Read committed: each statement sees what is committed, no rollback needed (one
# would expire the fixtures' ORM users mid-test).
async def _batches(db: AsyncSession, user_id: str) -> list[str]:
    return [r[0] for r in (await db.execute(
        text("SELECT id::text FROM scraper_batches WHERE user_id = :u ORDER BY created_at"), {"u": user_id}
    )).all()]


@pytest.fixture
def publishes(monkeypatch) -> list[str]:
    """Every dispatch the route publishes (the real publish still runs): a replay must
    publish nothing, or a retried request would start the paid fan-out twice."""
    import src.api.routes.batches as batches

    real, sent = batches.publish, []

    async def counting(fn):
        sent.append("dispatch_batch_run")
        return await real(fn)

    monkeypatch.setattr(batches, "publish", counting)
    return sent


async def _runs(db: AsyncSession, batch_id: str) -> int:
    return (await db.execute(
        text("SELECT count(*) FROM batch_runs WHERE batch_id = :b"), {"b": batch_id}
    )).scalar()


async def test_same_key_and_request_returns_the_same_batch_and_starts_nothing(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession, publishes
):
    body = {**_BODY, "idempotency_key": _key()}
    first = await client.post("/batches", json=body, headers=_auth(business_token))
    assert first.status_code == 201, first.text
    assert len(publishes) == 1
    again = await client.post("/batches", json=body, headers=_auth(business_token))
    assert again.status_code == 201, again.text
    assert again.json() == first.json()
    assert len(publishes) == 1, "a replay published the dispatch again"
    assert await _batches(db, business_user.id) == [first.json()["batch_id"]]
    assert await _runs(db, first.json()["batch_id"]) == 1


async def test_omitting_a_field_and_sending_its_default_are_different_requests(
    client: AsyncClient, db: AsyncSession
):
    """Below Business an omitted delivery_mode becomes 'everything' while an explicit
    'overlaps_only' is refused: the same key must not let the second through as a
    replay of the first."""
    pro = User(
        id=str(uuid.uuid4()), email=f"idem_{uuid.uuid4().hex[:10]}@test.bridgeleads.io",
        password_hash=hash_password("TestPass123!"), plan="pro",
        records_used=0, records_limit=5000,
    )
    db.add(pro)
    await db.commit()
    pro_id, token = pro.id, create_secure_token(pro.id)
    key = _key()
    first = await client.post("/batches", json={**_BODY, "idempotency_key": key}, headers=_auth(token))
    assert first.status_code == 201, first.text
    explicit = await client.post(
        "/batches", json={**_BODY, "delivery_mode": "overlaps_only", "idempotency_key": key},
        headers=_auth(token))
    assert explicit.status_code == 422, explicit.text
    assert explicit.json()["detail"]["code"] == "idempotency_key_reused"
    assert await _batches(db, pro_id) == [first.json()["batch_id"]]


async def test_a_replay_is_answered_at_the_create_limit_and_publishes_nothing(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession, publishes
):
    """30 creates a minute: once they are used up a new create is a 429, but a
    client whose create response was lost still gets its batch back."""
    key = _key()
    first = await client.post("/batches", json={**_BODY, "idempotency_key": key},
                              headers=_auth(business_token))
    assert first.status_code == 201, first.text
    for _ in range(29):
        ok = await client.post("/batches", json=_BODY, headers=_auth(business_token))
        assert ok.status_code == 201, ok.text
    blocked = await client.post("/batches", json={**_BODY, "idempotency_key": _key()},
                                headers=_auth(business_token))
    assert blocked.status_code == 429, blocked.text
    sent = len(publishes)
    replay = await client.post("/batches", json={**_BODY, "idempotency_key": key},
                               headers=_auth(business_token))
    assert replay.status_code == 201, replay.text
    assert replay.json()["batch_id"] == first.json()["batch_id"]
    assert len(publishes) == sent
    assert len(await _batches(db, business_user.id)) == 30


async def test_a_replay_reports_the_run_as_it_is_now(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    body = {**_BODY, "idempotency_key": _key()}
    first = await client.post("/batches", json=body, headers=_auth(business_token))
    assert first.status_code == 201, first.text
    batch_id = first.json()["batch_id"]
    await db.execute(text("UPDATE batch_runs SET status = 'done' WHERE batch_id = :b"), {"b": batch_id})
    # A later (scheduled) run: the replay reports the newest run, not the first.
    db.add(BatchRun(id=str(uuid.uuid4()), batch_id=batch_id, user_id=business_user.id,
                    status="running", child_job_ids=[],
                    created_at=datetime.now(UTC) + timedelta(minutes=1)))
    await db.commit()
    again = await client.post("/batches", json=body, headers=_auth(business_token))
    assert again.status_code == 201, again.text
    assert again.json()["batch_id"] == batch_id
    assert again.json()["status"] == "running"
    assert await _runs(db, batch_id) == 2


async def test_same_key_with_a_different_request_is_422(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    key = _key()
    first = await client.post("/batches", json={**_BODY, "idempotency_key": key},
                              headers=_auth(business_token))
    assert first.status_code == 201, first.text
    other = await client.post("/batches", json={**_BODY, "name": "another", "idempotency_key": key},
                              headers=_auth(business_token))
    assert other.status_code == 422, other.text
    assert other.json()["detail"]["code"] == "idempotency_key_reused"
    assert await _batches(db, business_user.id) == [first.json()["batch_id"]]


async def test_the_same_request_in_another_order_is_a_replay(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    """Validation sorts and dedupes counties and record types before the fingerprint,
    so a retry that lists them differently is still the same request."""
    key = _key()
    a = {"state": "wa", "counties": ["king", "pierce"], "record_types": ["probate"], "idempotency_key": key}
    b = {"state": "WA", "counties": ["Pierce", "king", "king"], "record_types": ["probate"], "idempotency_key": key}
    first = await client.post("/batches", json=a, headers=_auth(business_token))
    assert first.status_code == 201, first.text
    again = await client.post("/batches", json=b, headers=_auth(business_token))
    assert again.status_code == 201, again.text
    assert again.json()["batch_id"] == first.json()["batch_id"]
    assert await _batches(db, business_user.id) == [first.json()["batch_id"]]


async def test_a_replay_survives_a_plan_change_that_refuses_new_batches(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    """The replay runs before every gate: the request was already accepted, so a
    later change (here a plan without batches, which makes a new create a 402) does
    not undo it, and it starts nothing."""
    key = _key()
    first = await client.post("/batches", json={**_BODY, "idempotency_key": key},
                              headers=_auth(business_token))
    assert first.status_code == 201, first.text
    await db.execute(text("UPDATE users SET plan = 'free' WHERE id = :u"), {"u": business_user.id})
    await db.commit()
    again = await client.post("/batches", json={**_BODY, "idempotency_key": key},
                              headers=_auth(business_token))
    assert again.status_code == 201, again.text
    assert again.json()["batch_id"] == first.json()["batch_id"]
    fresh = await client.post("/batches", json={**_BODY, "idempotency_key": _key()},
                              headers=_auth(business_token))
    assert fresh.status_code == 402, fresh.text
    assert await _batches(db, business_user.id) == [first.json()["batch_id"]]


async def test_a_new_key_creates_a_new_batch(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    first = await client.post("/batches", json={**_BODY, "idempotency_key": _key()},
                              headers=_auth(business_token))
    second = await client.post("/batches", json={**_BODY, "idempotency_key": _key()},
                               headers=_auth(business_token))
    assert (first.status_code, second.status_code) == (201, 201), (first.text, second.text)
    assert first.json()["batch_id"] != second.json()["batch_id"]
    assert len(await _batches(db, business_user.id)) == 2


async def test_without_a_key_nothing_changes(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    first = await client.post("/batches", json=_BODY, headers=_auth(business_token))
    second = await client.post("/batches", json=_BODY, headers=_auth(business_token))
    assert (first.status_code, second.status_code) == (201, 201), (first.text, second.text)
    assert len(await _batches(db, business_user.id)) == 2
    keys = (await db.execute(text(
        "SELECT idempotency_key, request_fingerprint FROM scraper_batches WHERE user_id = :u"
    ), {"u": business_user.id})).all()
    assert keys == [(None, None), (None, None)]


async def test_keys_are_per_user(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    other = User(
        id=str(uuid.uuid4()), email=f"idem_{uuid.uuid4().hex[:10]}@test.bridgeleads.io",
        password_hash=hash_password("TestPass123!"), plan="business",
        records_used=0, records_limit=5000,
    )
    db.add(other)
    await db.commit()
    key = _key()
    a = await client.post("/batches", json={**_BODY, "idempotency_key": key}, headers=_auth(business_token))
    b = await client.post("/batches", json={**_BODY, "idempotency_key": key},
                          headers=_auth(create_secure_token(other.id)))
    assert (a.status_code, b.status_code) == (201, 201), (a.text, b.text)
    assert a.json()["batch_id"] != b.json()["batch_id"]
    assert await _batches(db, business_user.id) == [a.json()["batch_id"]]
    assert await _batches(db, other.id) == [b.json()["batch_id"]]


@pytest.mark.parametrize("bad", ["short", "has space in it", "x" * 65, "semi;colon-key"])
async def test_a_malformed_key_is_422(
    bad, client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    resp = await client.post("/batches", json={**_BODY, "idempotency_key": bad},
                             headers=_auth(business_token))
    assert resp.status_code == 422
    assert await _batches(db, business_user.id) == []


async def test_three_identical_creates_sent_together_make_one_batch(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    """Outcome check of a double click: every response names the same batch."""
    body = {**_BODY, "idempotency_key": _key()}
    results = await asyncio.gather(
        *(client.post("/batches", json=body, headers=_auth(business_token)) for _ in range(3)),
        return_exceptions=True,
    )
    for r in results:
        if isinstance(r, BaseException):
            raise r
    assert [r.status_code for r in results] == [201] * 3, [r.text for r in results]
    ids = {r.json()["batch_id"] for r in results}
    assert len(ids) == 1
    assert await _batches(db, business_user.id) == list(ids)
    assert await _runs(db, ids.pop()) == 1


# ─── Forced races: a held winner, the request proven blocked behind it ───────

class _Winner(threading.Thread):
    """Inserts a keyed batch on its own bounded connection, holds the transaction
    until `release`, then commits or rolls back. Errors are kept for finish()."""

    def __init__(self, user_id: str, key: str, fingerprint: str, commit: bool):
        super().__init__(daemon=True)
        self.batch_id = str(uuid.uuid4())
        self.user_id, self.key, self.fingerprint, self.commit = user_id, key, fingerprint, commit
        self.release, self.ready = threading.Event(), threading.Event()
        self.pid: int | None = None
        self.error: BaseException | None = None
        self.done = False

    def run(self):
        try:
            with Session(_held_engine) as s:
                self.pid = s.execute(text("SELECT pg_backend_pid()")).scalar()
                # A whole winner, as the route writes it: the batch, its one child
                # and its pending-then-running run, so a replay's answer is checkable.
                s.add(ScraperBatch(
                    id=self.batch_id, user_id=self.user_id, name=None, state="WA",
                    fields=[], enrichment=[], schedule={}, deliver={}, status="active",
                    delivery_mode="overlaps_only", idempotency_key=self.key,
                    request_fingerprint=self.fingerprint,
                ))
                s.flush()
                s.add(ScraperConfig(
                    id=str(uuid.uuid4()), user_id=self.user_id, batch_id=self.batch_id,
                    name="winner child", county="king", state="WA", record_type="probate",
                    fields=[], enrichment=[], schedule={}, deliver={},
                ))
                s.add(BatchRun(
                    id=str(uuid.uuid4()), batch_id=self.batch_id, user_id=self.user_id,
                    status="running", child_job_ids=[],
                ))
                s.flush()
                self.ready.set()
                released = self.release.wait(20)
                if released and self.commit:
                    s.commit()
                else:
                    s.rollback()
                self.done = released
        except BaseException as exc:  # noqa: BLE001 - surfaced by finish()
            self.error = exc
            self.ready.set()

    def finish(self) -> None:
        self.release.set()
        self.join(120)
        assert not self.is_alive(), "winner thread still running"
        if self.error:
            raise self.error
        assert self.done


async def _race(winner: _Winner, request):
    winner.start()
    task = None
    try:
        assert winner.ready.wait(15) and winner.error is None, winner.error
        task = asyncio.create_task(request())
        await _wait_blocked_by(winner.pid, 1)
    finally:
        winner.release.set()
        try:
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)
        finally:
            winner.finish()
    return task.result()


async def test_a_create_that_loses_to_a_committed_twin_replays_it(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession, publishes
):
    """The request passes its replay read (the twin is uncommitted), blocks on the
    key index behind it, and once the twin commits must answer with the twin: 201,
    one batch, no run of its own."""
    key = _key()
    body = {**_BODY, "idempotency_key": key}
    winner = _Winner(business_user.id, key, _request_fingerprint(BatchCreateRequest(**body)), commit=True)
    resp = await _race(winner, lambda: client.post("/batches", json=body, headers=_auth(business_token)))
    assert resp.status_code == 201, resp.text
    assert resp.json() == {"batch_id": winner.batch_id, "child_count": 1, "status": "running"}
    assert await _batches(db, business_user.id) == [winner.batch_id]
    assert await _runs(db, winner.batch_id) == 1
    assert publishes == []


async def test_a_committed_twin_under_the_key_with_another_request_is_422(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession
):
    key = _key()
    body = {**_BODY, "idempotency_key": key}
    winner = _Winner(business_user.id, key, "0" * 64, commit=True)
    resp = await _race(winner, lambda: client.post("/batches", json=body, headers=_auth(business_token)))
    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"]["code"] == "idempotency_key_reused"
    assert await _batches(db, business_user.id) == [winner.batch_id]


async def test_a_create_whose_twin_rolls_back_creates_the_batch_itself(
    client: AsyncClient, business_token: str, business_user: User, db: AsyncSession, publishes
):
    key = _key()
    body = {**_BODY, "idempotency_key": key}
    winner = _Winner(business_user.id, key, _request_fingerprint(BatchCreateRequest(**body)), commit=False)
    resp = await _race(winner, lambda: client.post("/batches", json=body, headers=_auth(business_token)))
    assert resp.status_code == 201, resp.text
    assert resp.json()["batch_id"] != winner.batch_id
    assert await _batches(db, business_user.id) == [resp.json()["batch_id"]]
    assert await _runs(db, resp.json()["batch_id"]) == 1
    assert len(publishes) == 1


# ─── Schema: the index, the model and migration 187 ───────────────────────────

def _mig187():
    path = Path(__file__).resolve().parents[1] / "alembic" / "versions" / "187_batch_idempotency_key.py"
    spec = importlib.util.spec_from_file_location("_mig187", path)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    return mig


def _autocommit():
    return sync_engine.connect().execution_options(isolation_level="AUTOCOMMIT")


def _index_row(conn):
    return conn.execute(text(
        "SELECT pg_get_indexdef(i.indexrelid), i.indisvalid FROM pg_index i "
        "JOIN pg_class c ON c.oid = i.indexrelid "
        "WHERE c.relname = 'uq_scraper_batches_user_idempotency_key'"
    )).first()


def _columns(conn) -> set[str]:
    return {r[0] for r in conn.execute(text(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' "
        "AND table_name = 'scraper_batches' AND column_name IN ('idempotency_key', 'request_fingerprint')"
    ))}


def test_the_key_index_is_unique_partial_and_per_user():
    mig = _mig187()
    with _autocommit() as conn:
        assert _index_row(conn) == (mig._INDEX_DEF, True), "migration 187's index is missing"
        assert _columns(conn) == {"idempotency_key", "request_fingerprint"}


def test_migration_187_runs_down_and_up_again_and_reruns_cleanly():
    mig = _mig187()
    with _autocommit() as conn:
        try:
            mig._drop(conn)
            assert _columns(conn) == set() and _index_row(conn) is None
            mig._add_columns(conn)
            mig._build_index(conn)
            mig._add_columns(conn)  # restart after the columns already exist
            mig._build_index(conn)
            assert _index_row(conn) == (mig._INDEX_DEF, True)
        finally:
            mig._add_columns(conn)
            mig._build_index(conn)
            # Migration 195's column grants went with the columns.
            conn.execute(text("GRANT UPDATE (idempotency_key, request_fingerprint) "
                              "ON public.scraper_batches TO bridgeleads_purge"))


def test_migration_187_rebuilds_a_same_named_index_of_another_shape():
    mig = _mig187()
    with _autocommit() as conn:
        try:
            conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{mig._INDEX}"))
            conn.execute(text(f"CREATE INDEX CONCURRENTLY {mig._INDEX} ON public.scraper_batches (user_id)"))
            mig._build_index(conn)
            assert _index_row(conn) == (mig._INDEX_DEF, True)
        finally:
            mig._build_index(conn)


def test_migration_187_refuses_a_name_owned_by_something_else():
    mig = _mig187()
    with _autocommit() as conn:
        try:
            conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{mig._INDEX}"))
            conn.execute(text(f"CREATE TABLE public.{mig._INDEX} (id int)"))
            with pytest.raises(RuntimeError, match="not an index on public.scraper_batches"):
                mig._build_index(conn)
            assert conn.execute(text(f"SELECT to_regclass('public.{mig._INDEX}')")).scalar()
        finally:
            conn.execute(text(f"DROP TABLE IF EXISTS public.{mig._INDEX}"))
            mig._build_index(conn)


def test_the_model_declares_what_the_migration_builds_and_autogenerate_skips_it():
    idx = {i.name: i for i in ScraperBatch.__table__.indexes}["uq_scraper_batches_user_idempotency_key"]
    assert idx.unique
    assert [c.name for c in idx.columns] == ["user_id", "idempotency_key"]
    assert "idempotency_key IS NOT NULL" in str(idx.dialect_options["postgresql"]["where"])
    env = (Path(__file__).resolve().parents[1] / "alembic" / "env.py").read_text()
    block = re.search(r"CONCURRENT_INDEXES = \{(.*?)\}", env, re.S).group(1)
    assert '"uq_scraper_batches_user_idempotency_key"' in block
