"""Celery publishes run off the API event loop (Phase 2b; src/api/task_publish.py)."""
from __future__ import annotations

import ast
import asyncio
import importlib
import json
import threading
import time
import uuid
from pathlib import Path

import pytest
import redis.asyncio as aioredis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from src.api import task_publish as tp
from src.config import settings

rl = importlib.import_module("src.api.middleware.rate_limit")
_SRC = Path(__file__).resolve().parents[1] / "src"


async def _worst_loop_gap(stop: asyncio.Event) -> float:
    """The longest time the event loop went without running this task."""
    worst, last = 0.0, time.monotonic()
    while not stop.is_set():
        await asyncio.sleep(0.02)
        now = time.monotonic()
        worst, last = max(worst, now - last), now
    return worst


def _free_slots() -> int:
    got = 0
    while tp._slots.acquire(blocking=False):
        got += 1
    for _ in range(got):
        tp._slots.release()
    return got


async def _all_slots_back() -> None:
    async with asyncio.timeout(10):
        while _free_slots() < tp._MAX_OUTSTANDING:
            await asyncio.sleep(0.05)


# ── the publisher ────────────────────────────────────────────────────────────

async def test_a_stalled_publish_times_out_and_never_blocks_the_loop():
    release, stop = threading.Event(), asyncio.Event()
    gap = asyncio.create_task(_worst_loop_gap(stop))
    start = time.monotonic()
    try:
        with pytest.raises(TimeoutError):
            await tp.publish(lambda: release.wait(20))
    finally:
        elapsed = time.monotonic() - start
        stop.set()
        release.set()
    assert tp.PUBLISH_BOUND_S - 0.2 <= elapsed < tp.PUBLISH_BOUND_S + 1
    assert await gap < 1
    await _all_slots_back()


async def test_a_stall_sheds_past_the_limit_and_skips_what_was_abandoned():
    release, ran = threading.Event(), []
    blocked = [asyncio.create_task(tp.publish(lambda: release.wait(20)))
               for _ in range(tp._THREADS)]
    queued = [asyncio.create_task(tp.publish(lambda: ran.append(1)))
              for _ in range(tp._MAX_OUTSTANDING - tp._THREADS)]
    try:
        await asyncio.sleep(0.2)
        start = time.monotonic()
        with pytest.raises(tp.PublishBusyError):
            await tp.publish(lambda: ran.append(1))
        assert time.monotonic() - start < 0.5  # refused at once, not after the bound
        results = await asyncio.gather(*blocked, *queued, return_exceptions=True)
        assert {type(r) for r in results} == {TimeoutError}
        # Abandoned calls keep their slots until a thread skips them: a long stall
        # cannot queue more than the limit.
        assert _free_slots() == 0
    finally:
        release.set()
    await _all_slots_back()
    assert ran == []


async def test_a_broker_error_reaches_the_caller_and_frees_the_slot():
    def boom():
        raise ConnectionError("broker refused")

    with pytest.raises(ConnectionError, match="broker refused"):
        await tp.publish(boom)
    await _all_slots_back()


async def test_a_pool_that_will_not_start_frees_the_slot(monkeypatch):
    def no_threads(*_a):
        raise RuntimeError("can't start new thread")

    with monkeypatch.context() as m:
        m.setattr(tp._pool, "submit", no_threads)
        with pytest.raises(RuntimeError):
            await tp.publish(lambda: None)
    await _all_slots_back()


async def test_a_durable_publish_survives_its_request_being_cancelled():
    release, ran = threading.Event(), []
    blockers = [asyncio.create_task(tp.publish_durable(lambda: release.wait(20)))
                for _ in range(2)]  # both threads busy: the next call is only queued
    await asyncio.sleep(0.1)
    task = asyncio.create_task(tp.publish_durable(lambda: ran.append(1)))
    await asyncio.sleep(0)  # its first step runs, and then it is cancelled
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    release.set()
    await asyncio.gather(*blockers)
    await tp.publish_durable(lambda: None)  # queued behind it
    assert ran == [1]


async def test_a_durable_publish_raises_the_broker_error():
    def boom():
        raise ConnectionError("broker refused")

    with pytest.raises(ConnectionError, match="broker refused"):
        await tp.publish_durable(boom)


def test_no_api_code_publishes_on_the_event_loop():
    """Every .delay / .apply_async under src/api sits in a lambda handed to publish()
    or publish_durable()."""
    off_loop_already = {
        ("routes/billing.py", "_enqueue_payment_notification"),  # a sync BackgroundTask
        ("routes/jobs.py", "_publish_blocking"),                 # contact lookups' own pool
    }
    bad, seen = [], 0
    for f in (_SRC / "api").rglob("*.py"):
        tree, rel = ast.parse(f.read_text(encoding="utf-8")), f.relative_to(_SRC / "api").as_posix()
        ok = set()
        for node in ast.walk(tree):
            if (isinstance(node, ast.Call)
                    and getattr(node.func, "id", None) in ("publish", "publish_durable")
                    and node.args and isinstance(node.args[0], ast.Lambda)):
                ok |= {id(n) for n in ast.walk(node.args[0])}
            if isinstance(node, ast.FunctionDef) and (rel, node.name) in off_loop_already:
                ok |= {id(n) for n in ast.walk(node)}
        for node in ast.walk(tree):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr in ("delay", "apply_async")):
                seen += 1
                if id(node) not in ok:
                    bad.append(f"{rel}:{node.lineno}")
    assert bad == []
    assert seen >= 8  # the scan really found the call sites


# ── call sites ───────────────────────────────────────────────────────────────

async def test_the_tracerfy_webhook_answers_503_when_the_broker_is_down(client, monkeypatch):
    from src.workers.tracerfy_ingest import ingest_tracerfy_batch

    threads = []

    def down(**_kw):
        threads.append(threading.current_thread())
        raise ConnectionError("broker refused")

    secret = "s" * 40
    monkeypatch.setattr(settings, "TRACERFY_WEBHOOK_SECRET", secret)
    monkeypatch.setattr(ingest_tracerfy_batch, "delay", down)
    resp = await client.post(
        "/webhooks/tracerfy", headers={"X-Tracerfy-Webhook-Secret": secret},
        json={"id": 987654321, "pending": False, "download_url": "https://tracerfy.com/x.csv"},
    )
    assert resp.status_code == 503, resp.text
    assert resp.headers["Retry-After"] == "60"
    assert threads and threads[0] is not threading.main_thread()


async def test_batch_create_stays_throttled_while_redis_is_down(client, starter_token, monkeypatch):
    # A starter is refused by the plan gate, which runs after the limiter.
    dead = aioredis.from_url(
        "redis://127.0.0.1:1/0", socket_connect_timeout=0.05, socket_timeout=0.05,
        retry=Retry(NoBackoff(), 0), retry_on_error=[],
    )
    monkeypatch.setattr(rl, "_redis_client", dead)
    monkeypatch.setattr(rl, "_fallback_hits", {})
    body = {"state": "WA", "counties": ["king"], "record_types": ["probate"]}
    try:
        codes = [(await client.post("/batches", json=body, headers={
            "Authorization": f"Bearer {starter_token}"})).status_code for _ in range(31)]
    finally:
        await dead.aclose()
    assert codes == [402] * 30 + [429]


async def test_the_lockout_notice_is_published_sealed_and_off_the_loop():
    from celery.signals import before_task_publish

    from src.api.middleware.auth_hardening import BruteForceProtection
    from src.utils.crypto import unseal_task_args

    published = []

    def capture(sender=None, body=None, headers=None, **_kw):
        published.append((sender, body, headers, threading.current_thread()))

    email, ip = f"jane+{uuid.uuid4().hex[:8]}@marker.example", "203.0.113.77"
    before_task_publish.connect(capture, weak=False)
    try:
        for _ in range(BruteForceProtection._NOTIFY_THRESHOLD + 2):
            await BruteForceProtection.record_failure(ip, email)
    finally:
        before_task_publish.disconnect(capture)
    (_, body, headers, thread), = [
        p for p in published if p[0].endswith("deliver_lockout_notification")]
    assert thread is not threading.main_thread()
    wire = json.dumps([body, headers], default=str).lower()
    assert "marker" not in wire and ip not in wire
    assert unseal_task_args(body[1]["sealed"], required=("email", "failure_count", "ip")) == {
        "email": email, "failure_count": BruteForceProtection._NOTIFY_THRESHOLD, "ip": ip}


def test_the_lockout_task_sends_the_same_email(monkeypatch):
    import resend

    from src.utils.crypto import seal_task_args
    from src.workers import delivery

    sent: list[dict] = []
    monkeypatch.setattr(settings, "RESEND_API_KEY", "re_test_key")
    monkeypatch.setattr(resend.Emails, "send", lambda params: sent.append(params) or {"id": "x"})
    delivery.send_lockout_notification("jane@marker.example", 10, "203.0.113.77")
    sealed = seal_task_args({"email": "jane@marker.example", "failure_count": 10,
                             "ip": "203.0.113.77"})
    assert delivery.deliver_lockout_notification.apply(kwargs={"sealed": sealed}).successful()
    assert len(sent) == 2 and sent[0] == sent[1]


async def test_a_lockout_publish_failure_never_breaks_the_login(monkeypatch):
    from src.api.middleware.auth_hardening import BruteForceProtection
    from src.workers.delivery import deliver_lockout_notification

    calls = []

    def down(**_kw):
        calls.append(1)
        raise ConnectionError("broker refused")

    monkeypatch.setattr(deliver_lockout_notification, "delay", down)
    email = f"jane+{uuid.uuid4().hex[:8]}@marker.example"
    for _ in range(BruteForceProtection._NOTIFY_THRESHOLD):
        await BruteForceProtection.record_failure("203.0.113.78", email)  # never raises
    assert calls == [1]


@pytest.mark.parametrize("failure, released", [("busy", True), ("error", False)])
async def test_the_signup_notice_gate_is_released_only_when_nothing_was_sent(
    monkeypatch, failure, released,
):
    from src.api.middleware import once_per
    from src.api.routes.auth_helpers.registration import _notify_existing_account
    from src.utils.logger import email_fingerprint
    from src.workers.onboarding_emails import send_duplicate_signup_email

    email = f"jane+{uuid.uuid4().hex[:8]}@marker.example"
    taken = 0
    if failure == "busy":
        while tp._slots.acquire(blocking=False):
            taken += 1
    else:
        def down(**_kw):
            raise ConnectionError("broker refused")  # may have been accepted first
        monkeypatch.setattr(send_duplicate_signup_email, "delay", down)
    try:
        await _notify_existing_account(email)  # never raises
    finally:
        for _ in range(taken):
            tp._slots.release()
    assert await once_per(f"dupsignup:{email_fingerprint(email)}", 60) is released


async def test_a_duplicate_signup_holds_no_transaction_while_its_notice_waits(
    client, starter_user, monkeypatch,
):
    from src.api.routes.auth_helpers import registration

    sessions, in_tx = [], []

    async def notice(_email):
        in_tx.extend(s.in_transaction() for s in sessions)

    from main import app as api

    from src.db import get_db

    async def tracked_db():
        async for s in get_db():
            sessions.append(s)
            yield s

    monkeypatch.setattr(registration, "_notify_existing_account", notice)
    monkeypatch.setitem(api.dependency_overrides, get_db, tracked_db)
    resp = await client.post("/auth/register", json={
        "first_name": "Dup", "last_name": "User", "email": starter_user.email,
        "password": "SecurePass1!"})
    assert resp.status_code == 400, resp.text
    assert in_tx == [False]


async def test_publishing_never_touches_the_result_backend(monkeypatch):
    from src.workers import app
    from src.workers.delivery import deliver_lockout_notification

    asked = []
    monkeypatch.setattr(type(app.backend), "on_task_call", lambda *a, **k: asked.append(a))
    await tp.publish(lambda: deliver_lockout_notification.delay(sealed="x"))
    assert asked == []

    app.loader.import_default_modules()
    ours = [t for n, t in app.tasks.items() if n.startswith("src.")]
    assert ours and all(t.ignore_result for t in ours)
