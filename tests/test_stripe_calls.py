"""Stripe's blocking SDK never stops the event loop, and never outlives its locks."""
import ast
import asyncio
import inspect
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import stripe
from fastapi import HTTPException
from sqlalchemy import text

from src.api import stripe_calls as sc
from src.api.routes import billing

SLOW_S = 1.5


@pytest.fixture
def slow_stripe(monkeypatch):
    """A local HTTP server in Stripe's place that takes SLOW_S to answer anything."""

    class Handler(BaseHTTPRequestHandler):
        def _answer(self):
            time.sleep(SLOW_S)
            body = b'{"object":"list","data":[],"has_more":false,"url":"/v1/subscriptions"}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_GET = do_POST = _answer

        def log_message(self, *a):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setattr(stripe, "api_base", f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setattr(stripe, "api_key", "sk_test_local_server_only")
    yield
    server.shutdown()


async def _longest_gap(work) -> float:
    """The longest the event loop stopped while ``work`` ran."""
    worst, done = 0.0, asyncio.ensure_future(work)
    while not done.done():
        t = time.monotonic()
        await asyncio.sleep(0.02)
        worst = max(worst, time.monotonic() - t)
    await done
    return worst


async def test_a_slow_stripe_does_not_stop_the_event_loop(client, starter_user, starter_token, db, slow_stripe):
    starter_user.stripe_customer_id = f"cus_{uuid.uuid4().hex}"
    await db.commit()
    headers = {"Authorization": f"Bearer {starter_token}"}
    took = time.monotonic()
    responses = []

    async def call():
        responses.append(await client.get("/billing/subscription", headers=headers))

    gap = await _longest_gap(call())
    assert responses[0].status_code == 200, responses[0].text
    assert time.monotonic() - took >= SLOW_S  # it really did wait on the slow server
    assert gap < SLOW_S / 2


async def test_a_cancelled_request_keeps_its_lock_until_stripe_answers():
    from src.db.session import AsyncSessionLocal

    key, started, release, finished = uuid.uuid4().hex, threading.Event(), threading.Event(), []

    def slow_change():
        started.set()
        release.wait(20)

    @sc.finishes_once_started(sc.user_slot)
    async def handler(db):
        await db.execute(text("SELECT pg_advisory_xact_lock(4243, hashtext(:k))"), {"k": key})
        await sc.off_loop(slow_change)
        finished.append("later steps ran")

    async def request():
        async with AsyncSessionLocal() as db:
            await handler(db)

    async def lock_is_free() -> bool:
        async with AsyncSessionLocal() as other:
            return (await other.execute(
                text("SELECT pg_try_advisory_xact_lock(4243, hashtext(:k))"), {"k": key}
            )).scalar_one()

    task = asyncio.create_task(request())
    assert await asyncio.to_thread(started.wait, 10)
    for _ in range(3):
        task.cancel()
        await asyncio.sleep(0.05)
    try:
        assert not task.done() and not await lock_is_free()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert finished == ["later steps ran"] and await lock_is_free()
    assert sc._in_use["user"] == 0


async def test_a_cancelled_anyio_scope_does_not_spin_the_loop():
    import anyio

    started, release = threading.Event(), threading.Event()

    @sc.finishes_once_started(sc.user_slot)
    async def handler():
        await sc.off_loop(lambda: (started.set(), release.wait(20)))

    async def request():
        with anyio.CancelScope() as scope:
            scopes.append(scope)
            await handler()

    scopes = []
    task = asyncio.create_task(request())
    assert await asyncio.to_thread(started.wait, 10)
    waits = []
    real_wait = asyncio.wait

    async def counted(*a, **k):
        waits.append(1)
        return await real_wait(*a, **k)

    asyncio.wait = counted
    try:
        scopes[0].cancel()
        await asyncio.sleep(0.2)
    finally:
        asyncio.wait = real_wait
        release.set()
    await task
    assert len(waits) <= 2


async def test_the_handler_error_and_result_reach_the_caller():
    @sc.finishes_once_started(sc.user_slot)
    async def ok(value):
        return value

    @sc.finishes_once_started(sc.user_slot)
    async def bad():
        raise HTTPException(409)

    assert await ok(7) == 7
    with pytest.raises(HTTPException):
        await bad()
    assert sc._in_use["user"] == 0


async def test_user_requests_past_the_cap_get_503_and_webhooks_wait(monkeypatch):
    monkeypatch.setitem(sc._in_use, "user", sc._USER_SLOTS)
    with pytest.raises(HTTPException) as refused:
        async with sc.user_slot():
            pass
    assert refused.value.status_code == 503 and refused.value.headers["Retry-After"]

    monkeypatch.setitem(sc._in_use, "webhook", sc._WEBHOOK_SLOTS)
    ran = []

    async def webhook():
        async with sc.webhook_slot():
            ran.append(1)

    waiting = asyncio.create_task(webhook())
    await asyncio.sleep(0.3)
    assert ran == []
    sc._in_use["webhook"] -= 1
    await asyncio.wait_for(waiting, 5)
    assert ran == [1]

    monkeypatch.setattr(sc, "_WEBHOOK_WAIT_S", 0.2)
    sc._in_use["webhook"] = sc._WEBHOOK_SLOTS
    with pytest.raises(HTTPException):
        await webhook()


async def test_every_admitted_request_has_its_own_thread():
    n = sc._USER_SLOTS + sc._WEBHOOK_SLOTS + 1
    gate = threading.Barrier(n)
    await asyncio.wait_for(
        asyncio.gather(*(sc.off_loop(lambda: gate.wait(10)) for _ in range(n))), 15)


async def test_one_founding_lookup_at_a_time(monkeypatch):
    import redis.asyncio as aioredis

    from src.config import settings

    r = aioredis.from_url(settings.REDIS_URL, **settings.redis_kwargs())
    await r.delete(billing._FOUNDING_CACHE_KEY)
    calls = []

    def slow(_id):
        calls.append(1)
        time.sleep(0.5)
        raise stripe.error.APIConnectionError("down")

    monkeypatch.setattr(stripe.Coupon, "retrieve", slow)
    offers = await asyncio.gather(*(billing._get_founding_offer() for _ in range(10)))
    await r.delete(billing._FOUNDING_CACHE_KEY)
    await r.aclose()
    assert len(calls) == 1 and billing._founding_refreshing is False
    assert all(o["active"] is False for o in offers)


@pytest.mark.parametrize("how", ["task", "anyio scope"])
async def test_a_cancelled_webhook_still_sends_what_it_committed(monkeypatch, how):
    """The committed event is never redelivered, so its notification must not be lost."""
    import anyio
    from starlette.background import BackgroundTasks

    from src.config import settings

    sent, entered, release = threading.Event(), asyncio.Event(), asyncio.Event()

    @sc.finishes_once_started(sc.webhook_slot)
    async def apply(event, db, background_tasks):
        entered.set()
        await release.wait()
        background_tasks.add_task(billing._run_notification, sent.set)

    async def no_limit(*a, **k):
        return None

    class Req:
        async def body(self):
            return b"{}"

    monkeypatch.setattr(billing, "_apply_stripe_event", apply)
    monkeypatch.setattr(billing, "rate_limit", no_limit)
    monkeypatch.setattr(settings, "STRIPE_WEBHOOK_SECRET", "w" * 40)
    monkeypatch.setattr(stripe.Webhook, "construct_event", lambda *a, **k: {"id": "evt_x"})
    scope, answered = anyio.CancelScope(), []

    async def request():
        with scope:
            answered.append(await billing.stripe_webhook(Req(), BackgroundTasks(), None, "sig"))

    task = asyncio.create_task(request())
    await entered.wait()
    (task if how == "task" else scope).cancel()
    await asyncio.sleep(0.05)
    release.set()
    await asyncio.wait({task})
    assert answered == []
    assert await asyncio.to_thread(sent.wait, 5)


async def test_a_cancelled_lookup_keeps_its_slot_until_stripe_answers(
    starter_user, monkeypatch,
):
    started, release = threading.Event(), threading.Event()
    starter_user.stripe_customer_id = "cus_local"

    def slow(**_k):
        started.set()
        release.wait(20)
        raise stripe.error.APIConnectionError("down")

    monkeypatch.setattr(stripe.Subscription, "list", slow)
    task = asyncio.create_task(billing.get_subscription(None, starter_user))
    assert await asyncio.to_thread(started.wait, 10)
    task.cancel()
    await asyncio.sleep(0.1)
    try:
        assert sc._in_use["user"] == 1
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert sc._in_use["user"] == 0


def test_no_async_billing_code_calls_stripe_on_the_loop():
    """In billing.py every Stripe call in an async function, and every call to a sync
    helper that reaches Stripe, sits inside off_loop(...)."""
    tree = ast.parse(inspect.getsource(billing))
    defs = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}

    def name(call):
        return ast.unparse(call.func)

    def hits(node, blocking):
        return [c for c in ast.walk(node) if isinstance(c, ast.Call) and (
            (name(c).startswith("stripe.") and name(c) != "stripe.Webhook.construct_event")
            or name(c) in blocking)]

    # Until no new helper is found: a helper may reach Stripe through another.
    blocking = {"_alert_billing_gap"}
    while new := {n for n, d in defs.items() if hits(d, blocking)} - blocking:
        blocking |= new
    assert {"_live_subscription", "_checkout_renewal_terms", "_coupon_of"} <= blocking

    bad, off = [], 0
    for fn in ast.walk(tree):
        if not isinstance(fn, ast.AsyncFunctionDef):
            continue
        inside = set()
        for call in ast.walk(fn):
            if isinstance(call, ast.Call) and name(call) == "off_loop":
                off += 1
                # Only a lambda's body: a plain argument runs before off_loop does.
                inside |= {id(x) for arg in call.args if isinstance(arg, ast.Lambda)
                           for x in ast.walk(arg.body)}
        bad += [f"{fn.name}:{c.lineno}" for c in hits(fn, blocking) if id(c) not in inside]
    assert bad == [] and off >= 20
