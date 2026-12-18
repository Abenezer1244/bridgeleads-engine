"""Phase 5 ops metrics: the API's response counters (src/utils/ops_counters.py) and the
beat check that alerts on them (src/workers/ops_metrics.py).

Real app, Postgres and Redis (no mocks): a temporary trigger makes signup fail for real,
counters are flushed into the suite's Redis, alerts are read back from audit_events. Every
test uses its own key prefix and queue and turns the alert routes off, so nothing shared
(counters, a real queue, an inbox) is touched.
"""

import time
import uuid
from datetime import UTC, datetime

import pytest
import redis.asyncio as aioredis
from httpx import AsyncClient
from sqlalchemy import delete, select, text
from sqlalchemy.exc import DBAPIError

from src.api.routes.auth_helpers.tokens import _mint_verify_token
from src.config import settings
from src.config.constants import LEGAL_DOCUMENT_VERSIONS
from src.db import PendingRegistration
from src.utils import ops_counters
from src.utils.crypto import blind_index
from src.workers import ops_metrics
from src.workers.ops_metrics import evaluate


@pytest.fixture(autouse=True)
def _isolated(monkeypatch, redis_client):
    prefix = f"test:{uuid.uuid4().hex[:8]}:"
    monkeypatch.setattr(ops_counters, "MINUTE_KEY", prefix + "m:{}")
    monkeypatch.setattr(ops_counters, "FRESH_KEY", prefix + "fresh")
    monkeypatch.setattr(ops_counters, "_BATCH_KEY", prefix + "batch:{}")
    monkeypatch.setattr(ops_counters, "_last_stamp", 0.0)
    monkeypatch.setattr(settings, "OPS_ALERT_EMAIL", "")
    monkeypatch.setattr(settings, "OPS_ALERT_WEBHOOK_URL", "")
    ops_counters._buf.clear()
    ops_counters._pending.clear()
    ops_metrics._local_last.clear()
    yield
    ops_counters._buf.clear()
    ops_counters._pending.clear()
    ops_metrics._local_last.clear()
    for key in redis_client.scan_iter(prefix + "*"):
        redis_client.delete(key)


def _counted() -> dict[str, int]:
    out: dict[str, int] = {}
    for fields in ops_counters._buf.values():
        for f, v in fields.items():
            out[f] = out.get(f, 0) + v
    return out


@pytest.fixture
async def session_insert_fails(db):
    await db.execute(text(
        "CREATE OR REPLACE FUNCTION pg_temp_fail_session_insert() RETURNS trigger "
        "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'session insert refused (test)'; END $$"))
    await db.execute(text(
        "CREATE TRIGGER t_fail_session_insert BEFORE INSERT ON user_sessions "
        "FOR EACH ROW EXECUTE FUNCTION pg_temp_fail_session_insert()"))
    await db.commit()
    try:
        yield
    finally:
        await db.execute(text("DROP TRIGGER IF EXISTS t_fail_session_insert ON user_sessions"))
        await db.execute(text("DROP FUNCTION IF EXISTS pg_temp_fail_session_insert()"))
        await db.commit()


_CURRENT = {
    "accepted_terms_version": LEGAL_DOCUMENT_VERSIONS["terms"],
    "accepted_privacy_version": LEGAL_DOCUMENT_VERSIONS["privacy"],
}


def _signup_body() -> dict:
    return {"email": f"opsm_{uuid.uuid4().hex[:10]}@test.bridgeleads.io",
            "password": "SecurePass1!", "first_name": "Ops", "last_name": "Metric"}


# ─── the middleware ──────────────────────────────────────────────────────────

async def test_probes_are_not_counted_and_answers_are(client: AsyncClient):
    await client.get("/health")
    await client.options("/auth/me")
    assert _counted() == {}
    r = await client.get("/auth/me")  # no token
    assert r.status_code == 401
    assert _counted() == {"total": 1}


async def test_a_failing_signup_counts_as_signup_5xx(client: AsyncClient, session_insert_fails):
    with pytest.raises(DBAPIError):  # the suite's client re-raises; production answers 500
        await client.post("/auth/register", json=_signup_body())
    c = _counted()
    assert c["total"] == 1 and c["5xx"] == 1 and c["signup"] == 1 and c["signup_5xx"] == 1


async def test_auth_busy_counts_only_for_register(client: AsyncClient, db, monkeypatch):
    monkeypatch.setattr(settings, "SIGNUP_HASH_SLOTS", 0)  # every signup slot taken
    r = await client.post("/auth/register", json=_signup_body())
    assert r.status_code == 503 and r.json()["detail"] == "auth-busy"
    c = _counted()
    assert c["signup"] == 1 and c["signup_busy"] == 1 and "signup_5xx" not in c

    # verify-email draws on the same slots: refused auth-busy too, but it is not a signup
    monkeypatch.setattr(settings, "EMAIL_VERIFICATION_ENABLED", True)
    monkeypatch.setattr(settings, "SIGNUP_HASH_SLOTS", 4)
    email = _signup_body()["email"]
    try:
        r = await client.post("/auth/register", json={"email": email, **_CURRENT})
        assert r.status_code == 200  # no password yet: no hash slot taken
        pending = (await db.execute(select(PendingRegistration).where(
            PendingRegistration.email_hmac == blind_index(email)))).scalars().one()
        monkeypatch.setattr(settings, "SIGNUP_HASH_SLOTS", 0)
        ops_counters._buf.clear()
        r = await client.post("/auth/verify-email", json={
            "token": _mint_verify_token(pending.id, pending.expires_at),
            "new_password": "SecurePass1!", "first_name": "Ops", "last_name": "Busy", **_CURRENT})
        assert r.status_code == 503 and r.json()["detail"] == "auth-busy"
        assert _counted() == {"total": 1, "5xx": 1, "503": 1}  # no signup, no signup_busy
    finally:
        await db.execute(delete(PendingRegistration).where(
            PendingRegistration.email_hmac == blind_index(email)))
        await db.commit()


def test_the_buffer_is_capped_when_nothing_flushes():
    now = ops_counters._minute()
    for m in range(now - 30, now - 30 + ops_counters._KEEP_MINUTES):
        ops_counters._buf[m] = {"total": 1}
    ops_counters._record("/jobs", "GET", 200, {})
    assert len(ops_counters._buf) == ops_counters._KEEP_MINUTES
    assert now in ops_counters._buf and now - 30 not in ops_counters._buf


# ─── the flush ───────────────────────────────────────────────────────────────

async def test_a_flush_adds_the_counts_once_even_when_a_batch_is_sent_twice(redis_client):
    r = aioredis.from_url(settings.REDIS_URL)
    try:
        key = ops_counters.MINUTE_KEY.format(ops_counters._minute())
        ops_counters._record("/jobs", "GET", 200, {})
        ops_counters._record("/jobs", "GET", 503, {})
        ops_counters._take()
        batch = ops_counters._pending[0]
        await ops_counters.flush_once(r)
        assert ops_counters._pending == []
        ops_counters._pending.append(batch)  # its reply was lost: the same batch again
        await ops_counters.flush_once(r)
        assert {k: int(v) for k, v in redis_client.hgetall(key).items()} == {
            "total": 2, "5xx": 1, "503": 1}
        assert 0 < redis_client.ttl(key) <= 7200
        assert ops_counters.PROCESS_ID in redis_client.hgetall(ops_counters.FRESH_KEY)
    finally:
        await r.aclose()


@pytest.mark.parametrize("bad", ["oops", "01", "-0", "1" * 17])
async def test_a_non_counter_value_writes_nothing_and_keeps_the_batch(redis_client, bad):
    key = ops_counters.MINUTE_KEY.format(ops_counters._minute())
    redis_client.hset(key, mapping={"total": "7", "5xx": bad})
    ops_counters._record("/jobs", "GET", 200, {})
    ops_counters._record("/jobs", "GET", 500, {})
    r = aioredis.from_url(settings.REDIS_URL)
    try:
        with pytest.raises(Exception, match="not a counter"):
            await ops_counters.flush_once(r)
        assert redis_client.hgetall(key) == {"total": "7", "5xx": bad}  # nothing half-applied
        redis_client.hset(key, "5xx", "0")
        await ops_counters.flush_once(r)  # the kept batch lands whole
        assert redis_client.hgetall(key) == {"total": "9", "5xx": "1"}  # 7 + 2 requests, 0 + 1
    finally:
        await r.aclose()


async def test_a_wrong_type_key_writes_nothing_and_keeps_the_batch(redis_client):
    key = ops_counters.MINUTE_KEY.format(ops_counters._minute())
    redis_client.set(key, "not a hash")
    ops_counters._record("/jobs", "GET", 200, {})
    r = aioredis.from_url(settings.REDIS_URL)
    try:
        with pytest.raises(Exception, match="ops counters"):
            await ops_counters.flush_once(r)
        assert redis_client.get(key) == "not a hash"
        assert not redis_client.exists(ops_counters.FRESH_KEY)  # not stamped fresh
        assert len(ops_counters._pending) == 1
        redis_client.delete(key)  # fixed: the kept batch must still be applied, not lost
        await ops_counters.flush_once(r)
        assert redis_client.hgetall(key) == {"total": "1"}
    finally:
        await r.aclose()


async def test_an_idle_process_stamps_freshness_once_a_minute(redis_client):
    r = aioredis.from_url(settings.REDIS_URL)
    try:
        await ops_counters.flush_once(r)
        first = redis_client.hget(ops_counters.FRESH_KEY, ops_counters.PROCESS_ID)
        assert abs(int(first) - time.time()) < 5
        redis_client.delete(ops_counters.FRESH_KEY)
        await ops_counters.flush_once(r)  # idle, within the minute: no write
        assert not redis_client.exists(ops_counters.FRESH_KEY)
    finally:
        await r.aclose()


async def test_a_failed_flush_keeps_the_batch():
    ops_counters._record("/jobs", "GET", 200, {})
    dead = aioredis.from_url("redis://127.0.0.1:1/0", socket_connect_timeout=0.5)
    try:
        with pytest.raises(Exception):  # noqa: B017 - any connection error
            await ops_counters.flush_once(dead)
    finally:
        await dead.aclose()
    assert len(ops_counters._pending) == 1


# ─── the rules ───────────────────────────────────────────────────────────────

NOW = 1_000_000.0
LIVE = {"api-1:7": NOW}


def _kinds(short, long=None, fresh=None, depths=None):
    return {(sev, kind) for sev, kind, _, _ in
            evaluate(NOW, short, long or {}, LIVE if fresh is None else fresh, depths)}


def test_5xx_needs_volume_and_grades_by_ratio():
    assert _kinds({"total": 49, "5xx": 49}) == set()
    assert _kinds({"total": 100, "5xx": 2}) == set()
    assert _kinds({"total": 100, "5xx": 3}) == {("P2", "metrics_5xx")}
    assert _kinds({"total": 100, "5xx": 6}) == {("P1", "metrics_5xx")}


def test_429_spike_needs_count_and_ratio():
    assert _kinds({"total": 10000, "429": 400}) == set()  # 4%: busy, not a spike
    assert _kinds({"total": 1000, "429": 299}) == set()
    assert _kinds({"total": 1000, "429": 300}) == {("P2", "metrics_429")}


def test_signup_failures_are_judged_on_real_attempts():
    assert _kinds({"signup": 20, "signup_5xx": 2, "signup_busy": 9}) == set()  # 2 of 11
    assert _kinds({"signup": 20, "signup_5xx": 3, "signup_busy": 9}) == {("P1", "metrics_signup")}
    assert _kinds({"signup": 20, "signup_busy": 12}) == {("P2", "metrics_signup_busy")}


def test_slow_signup_failures_use_the_hour():
    assert _kinds({"signup": 3, "signup_5xx": 3},
                  {"signup": 4, "signup_5xx": 3}) == {("P2", "metrics_signup")}
    assert _kinds({}, {"signup": 10, "signup_5xx": 3}) == set()


def test_silence_stale_processes_and_queue_backlog():
    assert _kinds({}, fresh={}) == {("P2", "metrics_silent")}
    assert _kinds({}, fresh={"a": NOW - 901}) == {("P2", "metrics_silent")}
    assert _kinds({}, fresh={"a": NOW - 899}) == set()
    assert _kinds({}, fresh={"a": NOW, "b": NOW - 901}) == {("P2", "metrics_process_stale")}
    assert _kinds({}, depths={"scrape": 501, "celery": 0}) == {("P2", "queue_depth:scrape")}


def test_unreadable_readings_judge_nothing_from_them():
    assert evaluate(NOW, None, None, None, None) == []


# ─── the beat check, end to end ──────────────────────────────────────────────

def test_queue_depth_counts_priority_messages():
    from src.workers import app

    queue = f"ops-metrics-test-{uuid.uuid4().hex[:8]}"  # never a live queue
    with app.connection_for_write() as conn:
        try:
            app.send_task("src.workers.tests_never_run", queue=queue, connection=conn)
            app.send_task("src.workers.tests_never_run", queue=queue, priority=9, connection=conn)
            assert ops_metrics._queue_depths((queue,)) == {queue: 2}
        finally:
            conn.default_channel.queue_purge(queue)
            conn.default_channel.queue_delete(queue)


def test_the_check_reads_the_counters_and_alerts(redis_client, monkeypatch):
    # sync, like its real caller (a Celery worker): send_ops_alert then writes the row inline
    from src.db.session import system_sync_session

    monkeypatch.setattr(ops_metrics, "_queue_depths", lambda: {})  # the broker is another test
    since = datetime.now(UTC)
    now = time.time()
    end = ops_metrics.window_end(now)
    redis_client.hset(ops_counters.MINUTE_KEY.format(end), mapping={"total": 200, "5xx": 20})
    redis_client.hset(ops_counters.FRESH_KEY, mapping={"api-1:7": int(now), "gone:9": int(now) - 8000})
    alerts = ops_metrics.check_ops_metrics()
    assert {(a[0], a[1]) for a in alerts} == {("P1", "metrics_5xx")}
    assert redis_client.hkeys(ops_counters.FRESH_KEY) == ["api-1:7"]  # the long-gone one forgotten
    with system_sync_session() as s:
        row = s.execute(text(
            "SELECT detail FROM audit_events WHERE event = 'ops_alert' AND path = 'metrics_5xx:P1' "
            "ORDER BY created_at DESC LIMIT 1")).scalar_one()
    assert "[P1] API 5xx rate 10.0%" in row
    assert ops_metrics.check_ops_metrics() == alerts  # judged again ...
    with system_sync_session() as s:  # ... but this process does not send it again
        n = s.execute(text(
            "SELECT count(*) FROM audit_events WHERE event = 'ops_alert' AND path = 'metrics_5xx:P1' "
            "AND created_at >= :since"), {"since": since}).scalar_one()
    assert n == 1
