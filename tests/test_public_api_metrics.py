"""Public API and webhook metrics (P7): what is counted, and what alerts.

Real app, Postgres, Redis and a loopback receiver, with the fixtures of the suites that
test the counters and the sender. Every counter has its own key prefix.
"""
from __future__ import annotations

import logging
import socket
import time
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from src.api.v1 import errors
from src.config import settings
from src.db.models import WebhookDelivery
from src.db.session import sync_engine
from src.utils import ops_counters
from src.workers import ops_metrics
from src.workers import webhooks as W
from src.workers.ops_metrics import evaluate
from tests.test_api_v1_leads import _key
from tests.test_ops_metrics import _counted, _isolated  # noqa: F401 - fixture
from tests.test_webhook_sending import (  # noqa: F401 - fixtures
    _delivery,
    _endpoint,
    _event,
    _get,
    _send_once,
    accounts,
    queued,
    receiver,
)


@pytest.fixture
def api_on(monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", True)


def _v1(counts: dict) -> dict:
    return {f: v for f, v in counts.items() if f.startswith("v1") and not f.endswith(":ms")}


def _hour(redis_client) -> dict[str, int]:
    out: dict[str, int] = {}
    for m in range(ops_counters._minute() - 2, ops_counters._minute() + 1):
        for f, v in redis_client.hgetall(ops_counters.MINUTE_KEY.format(m)).items():
            out[f] = out.get(f, 0) + int(v)
    return out


# ── the API ──────────────────────────────────────────────────────────────────

async def test_requests_are_counted_by_operation_never_by_path(client, db, business_user, api_on):
    auth = await _key(db, business_user)
    assert (await client.get("/api/v1/leads", headers=auth)).status_code == 200
    assert (await client.get(f"/api/v1/leads/{uuid.uuid4()}", headers=auth)).status_code == 404
    assert (await client.get("/api/v1/scrapers", headers=auth)).status_code == 403  # no scope
    assert (await client.get("/api/v1/leads")).status_code == 401
    assert (await client.get("/api/v1/S3NTINEL?q=S3NTINEL")).status_code == 404
    counts = _counted()
    assert _v1(counts) == {
        "v1": 5, "v1_401": 1, "v1:list_leads:n": 2, "v1:list_leads:4xx": 1, "v1:get_lead:n": 1,
        "v1:get_lead:4xx": 1, "v1:list_scrapers:n": 1, "v1:list_scrapers:4xx": 1,
        "v1:unmatched:n": 1, "v1:unmatched:4xx": 1}
    assert counts["total"] == 5 and "S3NTINEL" not in str(counts)


async def test_nothing_of_the_api_is_counted_while_it_is_off(client, monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", False)
    await client.get("/api/v1/leads")
    assert _counted() == {"total": 1}


async def test_a_query_that_runs_out_of_time_is_counted_as_one(client, db, business_user, api_on, monkeypatch):
    auth = await _key(db, business_user)
    await db.execute(text("LOCK TABLE results IN ACCESS EXCLUSIVE MODE"))  # the read waits, then times out
    monkeypatch.setattr(errors, "STATEMENT_TIMEOUT_MS", 100)
    monkeypatch.setattr(ops_counters, "SLOW_MS", 100)
    try:
        r = await client.get("/api/v1/leads", headers=auth)
    finally:
        await db.rollback()
    assert r.status_code == 503 and r.json()["error"]["code"] == "query_timeout"
    counts = _counted()
    assert _v1(counts) == {"v1": 1, "v1_5xx": 1, "v1_slow": 1, "v1_query_timeout": 1,
                           "v1:list_leads:n": 1, "v1:list_leads:5xx": 1}
    assert counts["v1:list_leads:ms"] >= 100


# ── webhooks ─────────────────────────────────────────────────────────────────

def test_each_outcome_is_counted_once(accounts, receiver, queued, redis_client):  # noqa: F811
    uid = accounts()
    ep = _endpoint(uid, receiver.url)
    began = datetime.now(UTC) - timedelta(seconds=30)
    _send_once(_delivery(uid, ep, _event(uid, created_at=began, fanned_out_at=began)))
    counts = _hour(redis_client)
    assert 30_000 <= counts.pop("wh_first_ms") < 60_000
    assert counts == {"wh": 1, "wh_ok": 1, "wh_first_n": 1}
    key = next(k for k in redis_client.scan_iter(ops_counters.MINUTE_KEY.format("*")))
    assert 0 < redis_client.ttl(key) <= ops_counters._TTL_S  # a worker-only minute expires too

    _send_once(_delivery(uid, ep, attempts=1))  # accepted at its second attempt
    _send_once(_delivery(uid, ep, retried_at=datetime.now(UTC)))  # retried by hand: attempts restarted
    receiver.reply = lambda h: receiver.status(h, 500)
    _send_once(_delivery(uid, ep))  # fails, will be retried
    _send_once(_delivery(uid, ep, attempts=W.MAX_ATTEMPTS - 1))  # its last
    _send_once(_delivery(uid, ep, _event(uid, type=W.TEST_EVENT, fanned_out_at=began)))  # a test
    counts = _hour(redis_client)
    counts.pop("wh_first_ms")
    assert counts == {"wh": 5, "wh_ok": 3, "wh_first_n": 1, "wh_retry": 3, "wh_dead": 1}


def test_a_sender_that_died_on_its_last_attempt_is_a_dead_letter(accounts, queued, redis_client):  # noqa: F811
    uid = accounts()
    long_ago = datetime.now(UTC) - timedelta(minutes=10)
    lost = _delivery(uid, _endpoint(uid), status="sending", attempts=W.MAX_ATTEMPTS, last_error="interrupted",
                     claim_token=str(uuid.uuid4()), claimed_at=long_ago)
    W.dispatch_webhooks()
    assert _get(WebhookDelivery, lost).status == "exhausted"
    assert _hour(redis_client) == {"wh_dead": 1}


def test_an_unreadable_endpoint_is_counted_even_for_a_test(accounts, queued, redis_client):  # noqa: F811
    uid = accounts()
    ep = _endpoint(uid)
    with sync_engine.begin() as c:
        c.execute(text("UPDATE webhook_endpoints SET secret = 'not-fernet' WHERE id = :i"), {"i": ep})
    _send_once(_delivery(uid, ep, _event(uid, type=W.TEST_EVENT, fanned_out_at=datetime.now(UTC))))
    assert _hour(redis_client) == {"wh_unreadable": 1}
    _send_once(_delivery(uid, ep))  # a real one was never sent either, so it is no attempt
    assert _hour(redis_client) == {"wh_unreadable": 2}


def test_a_stalled_redis_costs_one_short_wait_and_no_webhook(accounts, receiver, queued, monkeypatch, caplog):  # noqa: F811
    monkeypatch.setattr(ops_counters, "_worker_client", None)
    monkeypatch.setattr(ops_counters, "_worker_paused_until", 0.0)
    monkeypatch.setattr(ops_counters._logger, "propagate", True)
    uid = accounts()
    ep = _endpoint(uid, receiver.url)
    sent = []
    with socket.create_server(("127.0.0.1", 0)) as stalled:  # accepts, never answers
        monkeypatch.setattr(settings, "REDIS_URL", f"redis://127.0.0.1:{stalled.getsockname()[1]}/0")
        with caplog.at_level(logging.WARNING, logger="api.ops_counters"):
            began = time.monotonic()
            ops_counters.add({"wh": 1})
            assert time.monotonic() - began < 2
            for _ in range(2):  # added one at a time: a sender leases whatever else is due
                sent.append(_delivery(uid, ep))
                _send_once(sent[-1])
    assert [_get(WebhookDelivery, d).status for d in sent] == ["delivered", "delivered"]
    assert caplog.text.count("not counted: TimeoutError") == 1 and "S3NTINEL" not in caplog.text


def test_the_hours_reading_knows_new_failures_from_old_ones(accounts, api_on):  # noqa: F811
    now = datetime.now(UTC)
    until = now - timedelta(minutes=2)  # the counters' hour ends a little behind
    before = W.last_hour(until)
    new, old, later, gone, well = (accounts() for _ in range(5))
    _endpoint(new, failing_since=now - timedelta(minutes=5), last_failed_at=now - timedelta(minutes=5))
    _endpoint(new, failing_since=now - timedelta(minutes=9))
    _endpoint(old, failing_since=now - timedelta(days=2), last_failed_at=now - timedelta(hours=5))  # nothing sent since
    _endpoint(gone, enabled=False, disabled_reason="gone", failing_since=now - timedelta(minutes=5),
              last_failed_at=now - timedelta(minutes=5))  # switched off by the failure itself
    _endpoint(well, last_failed_at=now - timedelta(minutes=1))  # and has delivered since
    _endpoint(later, failing_since=now - timedelta(minutes=1))
    _event(later, created_at=now - timedelta(minutes=1), fanned_out_at=now)
    _event(new, created_at=now - timedelta(minutes=5), fanned_out_at=now)
    _event(new, type=W.TEST_EVENT, created_at=now - timedelta(minutes=5), fanned_out_at=now)
    _event(new, created_at=now - timedelta(hours=2), fanned_out_at=now)
    after = W.last_hour(until)
    assert {k: after[k] - before[k] for k in after} == {
        "events": 1, "failing_endpoints": 4, "failing_accounts": 2, "newly_failing_accounts": 1}


# ── what alerts ──────────────────────────────────────────────────────────────

def _found(short=None, long=None, **kw) -> list[tuple[str, str]]:
    return [(a[0], a[1]) for a in evaluate(0, short, long, None, None, **kw)]


@pytest.mark.parametrize(("short", "want"), [
    ({"v1": 20, "v1_5xx": 5}, [("P1", "v1_5xx")]),
    ({"v1": 20, "v1_5xx": 4}, [("P2", "v1_5xx")]),
    ({"v1": 20, "v1_5xx": 2}, []),  # 10%, but two failures are not an incident
    ({"v1": 19, "v1_5xx": 19}, []),
    ({"v1": 1000, "v1_429": 300}, [("P2", "v1_429")]),
    ({"v1": 199, "v1_401": 100}, [("P2", "v1_401")]),
    ({"v1": 200, "v1_401": 100}, []),
    ({"v1": 50, "v1_slow": 6}, [("P2", "v1_slow")]),
    ({"v1": 50, "v1_slow": 5}, []),
])
def test_public_api_thresholds(short, want):
    assert _found(short) == want


def test_one_broken_operation_alerts_at_low_traffic():
    broken = {"v1:create_scraper:n": 5, "v1:create_scraper:5xx": 3, "v1:list_leads:n": 900, "v1:list_leads:5xx": 3}
    [(sev, kind, subject, body)] = evaluate(0, None, broken, None, None)
    assert (sev, kind) == ("P2", "v1_operation") and "create_scraper: 3 of 5" in subject
    assert "list_leads" not in body
    for n in ({}, {"v1:get_run:n": 0}):  # a damaged count is not judged, and stops nothing
        assert _found(long={"v1:get_run:5xx": 3, **n}) == []
    assert _found(long={"v1:unmatched:n": 9, "v1:unmatched:5xx": 9}) == []


def test_one_customers_dead_server_never_pages():
    hour = {"wh": 100, "wh_ok": 10}
    assert _found(long=hour, hooks={"newly_failing_accounts": 2}) == []
    assert _found(long=hour, hooks={"newly_failing_accounts": 3}) == [("P2", "webhook_failing")]
    assert _found(long={"wh": 100, "wh_ok": 50}, hooks={"newly_failing_accounts": 9}) == []
    few = {"newly_failing_accounts": 3}
    assert _found(long={"wh": 19}, hooks=few) == []
    assert _found(long={"wh": 20}, hooks=few) == [("P2", "webhook_failing")]
    # Our own broken key is one alert, and not blamed on the network.
    assert _found(long={"wh_unreadable": 20}, hooks=few) == [("P2", "webhook_unreadable")]
    assert _found(long={"wh": 20, "wh_ok": 9, "wh_unreadable": 1}, hooks=few) == [
        ("P2", "webhook_unreadable"), ("P2", "webhook_failing")]
    assert _found(long=hour, hooks=None) == []  # not read: not judged
    assert _found(long={"wh_unreadable": 1}) == [("P2", "webhook_unreadable")]


def test_nothing_delivered_at_all_is_an_incident_however_few_the_customers():
    two = {"failing_accounts": 2, "newly_failing_accounts": 0}
    assert _found(long={"wh": 5}, hooks=two) == [("P1", "webhook_none_delivered")]
    assert _found(long={"wh": 100}, hooks={**two, "newly_failing_accounts": 9}) == [("P1", "webhook_none_delivered")]
    assert _found(long={"wh": 4}, hooks=two) == []
    assert _found(long={"wh": 5, "wh_ok": 1}, hooks=two) == []
    assert _found(long={"wh": 50}, hooks={**two, "failing_accounts": 1}) == []  # one dead server is its owner's


def test_the_site_rule_is_quiet_only_when_the_api_explains_it():
    api_down = {"total": 1000, "5xx": 40, "v1": 40, "v1_5xx": 40}  # 4% of the site: P2
    assert _found(api_down) == [("P1", "v1_5xx")]
    both = {"total": 1000, "5xx": 140, "v1": 40, "v1_5xx": 40}
    assert _found(both) == [("P1", "metrics_5xx"), ("P1", "v1_5xx")]
    assert _found({"total": 60, "5xx": 30, "v1": 15, "v1_5xx": 15}) == [("P1", "metrics_5xx")]  # too few for v1
    worse = {"total": 100, "5xx": 6, "v1": 90, "v1_5xx": 4}  # the API's own is only a P2
    assert _found(worse) == [("P1", "metrics_5xx"), ("P2", "v1_5xx")]
    assert _found({"total": 2000, "429": 300, "v1": 1500, "v1_429": 300}) == [("P2", "v1_429")]
    assert _found({"total": 2000, "429": 700, "v1": 1000, "v1_429": 300}) == [
        ("P2", "metrics_429"), ("P2", "v1_429")]


def test_an_api_incident_is_reported_as_its_own_and_the_log_has_the_numbers(redis_client, monkeypatch, api_on, caplog):
    monkeypatch.setattr(ops_metrics, "_queue_depths", lambda: {})
    monkeypatch.setattr(ops_metrics._logger, "propagate", True)
    now = time.time()
    since = datetime.now(UTC)
    redis_client.hset(ops_counters.MINUTE_KEY.format(ops_metrics.window_end(now)), mapping={
        "total": 1000, "5xx": 30, "v1": 40, "v1_5xx": 30, "v1:list_leads:n": 40, "v1:list_leads:5xx": 30,
        "v1:list_leads:ms": 4000, "wh": 4, "wh_ok": 3, "wh_first_n": 2, "wh_first_ms": 900,
        "wh_retry": "broken", "v1:broken": 1})  # bad fields blind nothing
    redis_client.hset(ops_counters.FRESH_KEY, "api-1:7", int(now))
    with caplog.at_level(logging.INFO, logger="worker.ops_metrics"):
        found = {(a[0], a[1]) for a in ops_metrics.check_ops_metrics()}
    assert found == {("P1", "v1_5xx"), ("P2", "v1_operation")}  # the second names what broke
    assert "list_leads n=40 mean=100ms 4xx=0 5xx=30" in caplog.text
    assert "wh=4 wh_ok=3" in caplog.text and "first_attempt_mean=450ms" in caplog.text
    with sync_engine.connect() as c:
        rows = c.execute(text("SELECT path FROM audit_events WHERE event = 'ops_alert' AND created_at >= :s "
                              "AND (path LIKE 'v1%' OR path LIKE 'metrics%')"), {"s": since}).scalars().all()
    assert sorted(rows) == ["v1_5xx:P1", "v1_operation:P2"]
