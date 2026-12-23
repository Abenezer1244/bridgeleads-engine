"""Test sends and manual retries (P4c-3), from the dashboard and from /api/v1. Real Postgres
and Redis. The sender's side is in tests/test_webhook_sending.py, the roles' in
tests/test_webhook_events.py."""
from __future__ import annotations

import asyncio
import importlib
import uuid
from datetime import UTC, datetime, timedelta

import pytest
import redis.asyncio as aioredis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from sqlalchemy import null, select, text, update

from src.api import webhook_endpoints as we
from src.api.middleware.rate_limit import _ZONES
from src.api.routes import webhook_endpoints as routes
from src.config import settings
from src.db.models import AuditEvent, WebhookDelivery, WebhookEvent
from src.db.session import sync_engine
from src.utils import webhooks as wh
from tests.test_api_keys_routes import _audit_settled, _session
from tests.test_api_v1_scraper_create import _key
from tests.test_api_v1_webhooks import _RW, _code, _new, _until_waiting
from tests.test_api_v1_webhooks import _URL as V1
from tests.test_webhook_endpoints_routes import _URL as DASHBOARD
from tests.test_webhook_endpoints_routes import _delivery, _owe, _row, _set_user

pytestmark = pytest.mark.asyncio
# The package re-exports the rate_limit function under the module name.
rl = importlib.import_module("src.api.middleware.rate_limit")


@pytest.fixture(autouse=True)
def _public_api_on(monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", True)
    monkeypatch.setattr(wh, "check_url", lambda _url: None)


@pytest.fixture(params=[V1, DASHBOARD], ids=["v1", "dashboard"])
def base(request):
    return request.param


async def _who(base, client, db, user):
    return await _key(db, user, _RW) if base == V1 else await _session(client, user)


async def _setup(client, db, user, base, **body) -> tuple[dict, str, str]:
    """(headers, endpoint id, the endpoint's URL on this surface)"""
    endpoint = (await _new(client, await _key(db, user, _RW), **body))["endpoint"]["id"]
    return await _who(base, client, db, user), endpoint, f"{base}/{endpoint}"


async def _failed(db, user, endpoint, status="exhausted", **cols) -> str:
    return await _owe(db, user, endpoint, status, **{
        "attempts": 8, "last_status_code": 503, "last_error": "http_status", **cols})


def _refused(r, base, status, code) -> bool:
    return (_code(r) == (status, code)) if base == V1 else r.status_code == status


async def _switch_off(db, endpoint) -> None:
    await db.execute(text("UPDATE webhook_endpoints SET enabled = false WHERE id = :e"), {"e": endpoint})
    await db.commit()


async def test_a_test_is_one_event_for_this_endpoint_alone(client, db, business_user, base):
    auth, endpoint, one = await _setup(client, db, business_user, base)
    await _new(client, await _key(db, business_user, _RW))  # another endpoint, which must get nothing
    r = await client.post(f"{one}/test", headers=auth)
    assert r.status_code == 202, r.text
    sent = r.json()
    assert (sent["event_type"], sent["status"], sent["attempts"], sent["retried_at"]) == (
        "webhook.test", "pending", 0, None)
    [row] = (await db.execute(select(WebhookDelivery).where(WebhookDelivery.user_id == business_user.id))).scalars()
    [event] = (await db.execute(select(WebhookEvent).where(WebhookEvent.user_id == business_user.id))).scalars()
    assert (str(row.id), str(row.endpoint_id), row.event_id) == (sent["id"], endpoint, event.id)
    assert event.data == {"endpoint_id": endpoint} and event.fanned_out_at is not None
    assert (await client.get(f"{one}/deliveries/{sent['id']}", headers=auth)).json() | {"body": None} == (
        sent | {"body": None})
    await _audit_settled()
    [detail] = (await db.execute(select(AuditEvent.detail).where(
        AuditEvent.user_id == business_user.id, AuditEvent.event == "webhook_test_sent"))).scalars()
    assert endpoint in detail and sent["id"] in detail and ("api_key=" in detail) is (base == V1)


async def test_one_test_at_a_time_until_it_ends(client, db, business_user, base):
    auth, endpoint, one = await _setup(client, db, business_user, base)
    await _owe(db, business_user, endpoint)  # an ordinary delivery does not count
    first = (await client.post(f"{one}/test", headers=auth)).json()["id"]
    assert _refused(await client.post(f"{one}/test", headers=auth), base, 409, "webhook_test_in_progress")
    await db.execute(text("UPDATE webhook_deliveries SET status = 'sending', claimed_at = now(), "
                          "claim_token = gen_random_uuid() WHERE id = :d"), {"d": first})
    await db.commit()
    assert _refused(await client.post(f"{one}/test", headers=auth), base, 409, "webhook_test_in_progress")
    await db.execute(text("UPDATE webhook_deliveries SET status = 'exhausted', claimed_at = NULL, "
                          "claim_token = NULL WHERE id = :d"), {"d": first})
    await db.commit()
    assert (await client.post(f"{one}/test", headers=auth)).status_code == 202


@pytest.mark.parametrize("status", ["exhausted", "cancelled"])
async def test_a_failed_delivery_goes_out_again_once(client, db, business_user, base, status):
    auth, endpoint, one = await _setup(client, db, business_user, base)
    # An ended delivery keeps whatever due time it had.
    due = datetime.now(UTC) + timedelta(days=1) if status == "cancelled" else null()
    d = await _failed(db, business_user, endpoint, status, next_attempt_at=due)
    assert ((await _delivery(db, d)).next_attempt_at is None) is (status == "exhausted")
    before = (await client.get(f"{one}/deliveries/{d}", headers=auth)).json()
    r = await client.post(f"{one}/deliveries/{d}/retry", headers=auth)
    assert r.status_code == 202, r.text
    now = r.json()
    assert (now["status"], now["attempts"], now["last_status_code"], now["last_error"]) == ("pending", 0, None, None)
    assert now["retried_at"] is not None and now["next_attempt_at"] == now["retried_at"]
    assert all(now[k] == before[k] for k in ("id", "event_id", "event_type", "created_at"))
    await db.execute(text("UPDATE webhook_deliveries SET status = :s WHERE id = :d"), {"s": status, "d": d})
    await db.commit()
    assert _refused(await client.post(f"{one}/deliveries/{d}/retry", headers=auth), base,
                    409, "webhook_delivery_not_retryable")
    await _audit_settled()
    [detail] = (await db.execute(select(AuditEvent.detail).where(
        AuditEvent.user_id == business_user.id, AuditEvent.event == "webhook_delivery_retried"))).scalars()
    assert f"delivery={d} was={status}/8" in detail


async def test_what_cannot_be_retried(client, db, business_user, monkeypatch):
    monkeypatch.setitem(_ZONES, "webhook_sends", (50, 60))
    auth, endpoint, one = await _setup(client, db, business_user, V1)
    now = datetime.now(UTC)
    waiting = await _owe(db, business_user, endpoint)
    sending = await _owe(db, business_user, endpoint, "sending", claimed_at=now, claim_token=str(uuid.uuid4()))
    delivered = await _owe(db, business_user, endpoint, "delivered", delivered_at=now)
    old, a_test, unsubscribed = [await _failed(db, business_user, endpoint) for _ in range(3)]
    for d, change in ((old, "created_at = now() - interval '30 days 1 minute'"), (a_test, "type = 'webhook.test'"),
                      (unsubscribed, "type = 'run.failed'")):
        await db.execute(text(f"UPDATE webhook_events SET {change} WHERE id = "
                              "(SELECT event_id FROM webhook_deliveries WHERE id = :d)"), {"d": d})
    await db.commit()
    for d in (waiting, sending, delivered, old, a_test, unsubscribed):
        before = (await _delivery(db, d)).status
        r = await client.post(f"{one}/deliveries/{d}/retry", headers=auth)
        row = await _delivery(db, d)
        assert (_code(r), row.status, row.retried_at) == ((409, "webhook_delivery_not_retryable"), before, None)


async def test_a_switched_off_endpoint_gets_neither_and_a_missing_delivery_is_not_found_first(
        client, db, business_user, base):
    auth, endpoint, one = await _setup(client, db, business_user, base)
    d = await _failed(db, business_user, endpoint)
    await _switch_off(db, endpoint)
    assert _refused(await client.post(f"{one}/test", headers=auth), base, 409, "webhook_endpoint_disabled")
    assert _refused(await client.post(f"{one}/deliveries/{d}/retry", headers=auth), base,
                    409, "webhook_endpoint_disabled")
    assert _refused(await client.post(f"{one}/deliveries/{uuid.uuid4()}/retry", headers=auth), base, 404, "not_found")
    assert (await _delivery(db, d)).status == "exhausted"


async def test_only_its_owner_and_only_through_its_endpoint(client, db, business_user, starter_user, base):
    auth, endpoint, one = await _setup(client, db, business_user, base)
    other = (await _new(client, await _key(db, business_user, _RW)))["endpoint"]["id"]
    d = await _failed(db, business_user, endpoint)
    await _set_user(db, starter_user, plan="business")
    stranger = await _who(base, client, db, starter_user)
    for path, who in ((f"{one}/test", stranger), (f"{one}/deliveries/{d}/retry", stranger),
                      (f"{base}/{other}/deliveries/{d}/retry", auth)):
        assert _refused(await client.post(path, headers=who), base, 404, "not_found"), path
    assert (await _delivery(db, d)).status == "exhausted"
    assert (await db.execute(select(WebhookEvent.id).where(WebhookEvent.type == "webhook.test"))).first() is None


async def test_reading_or_an_ended_plan_or_the_switch_off_sends_nothing(client, db, business_user, monkeypatch):
    auth, endpoint, one = await _setup(client, db, business_user, V1)
    session = await _session(client, business_user)
    d = await _failed(db, business_user, endpoint)
    reader = await _key(db, business_user, ("webhooks:read",))
    paths = ("test", f"deliveries/{d}/retry")
    for p in paths:
        assert _code(await client.post(f"{one}/{p}", headers=reader)) == (403, "insufficient_scope")
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", False)
    for p in paths:
        assert (await client.post(f"{DASHBOARD}/{endpoint}/{p}", headers=session)).status_code == 404
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", True)
    await _set_user(db, business_user, plan="free")
    for p in paths:
        assert (await client.post(f"{DASHBOARD}/{endpoint}/{p}", headers=session)).status_code == 403
    assert (await _delivery(db, d)).status == "exhausted" and (await _row(db, endpoint)).enabled


async def test_the_dashboard_and_every_key_share_five_a_minute(client, db, business_user):
    auth, endpoint, one = await _setup(client, db, business_user, V1)
    session, second = await _session(client, business_user), await _key(db, business_user, _RW)
    dashboard = f"{DASHBOARD}/{endpoint}"
    d = [await _failed(db, business_user, endpoint) for _ in range(6)]
    for i, (where, who) in enumerate(((one, auth), (dashboard, session), (one, second), (dashboard, session),
                                      (one, auth))):
        assert (await client.post(f"{where}/deliveries/{d[i]}/retry", headers=who)).status_code == 202
    for where, who in ((one, auth), (one, second), (dashboard, session)):
        for path in (f"deliveries/{d[5]}/retry", "test"):
            assert (await client.post(f"{where}/{path}", headers=who)).status_code == 429
    assert (await _delivery(db, d[5])).status == "exhausted"


async def test_two_at_once_send_one(client, db, business_user):
    auth, endpoint, one = await _setup(client, db, business_user, V1)
    d = await _failed(db, business_user, endpoint)
    for path in ("test", f"deliveries/{d}/retry"):
        await _audit_settled()
        with sync_engine.connect() as holder:
            holder.execute(text("SELECT 1 FROM users WHERE id = :u FOR UPDATE"), {"u": business_user.id})
            both = asyncio.gather(*(client.post(f"{one}/{path}", headers=auth) for _ in range(2)))
            await _until_waiting(holder, 2)
            holder.rollback()
        assert sorted(r.status_code for r in await both) == [202, 409], path


async def test_a_change_to_the_endpoint_is_seen_by_the_functions_themselves(client, db, business_user):
    """Each function locks the endpoint: it judges what a change under way leaves behind."""
    _auth, endpoint, _one = await _setup(client, db, business_user, V1)
    other = (await _new(client, _auth))["endpoint"]["id"]
    d, theirs = await _failed(db, business_user, endpoint), await _failed(db, business_user, other)
    uid = str(business_user.id)

    def call(sql, d=d):
        with sync_engine.begin() as c:
            c.execute(text("SELECT set_config('app.current_user_id', :u, true)"), {"u": uid})
            return c.execute(text(sql), {"e": endpoint, "d": d}).scalar()

    assert call("SELECT public.retry_webhook_delivery(:e, :d)", theirs) is False  # another endpoint's
    for sql, nothing in (("SELECT public.create_webhook_test(:e)", None),
                         ("SELECT public.retry_webhook_delivery(:e, :d)", False)):
        await db.execute(text("UPDATE webhook_endpoints SET enabled = true WHERE id = :e"), {"e": endpoint})
        await db.commit()
        with sync_engine.connect() as holder:
            holder.execute(text("UPDATE webhook_endpoints SET enabled = false WHERE id = :e"), {"e": endpoint})
            answer = asyncio.ensure_future(asyncio.to_thread(call, sql))
            await _until_waiting(holder, 1)
            holder.commit()
        assert await answer is nothing, sql
    assert (await _delivery(db, d)).status == "exhausted"


async def test_an_old_senders_answer_cannot_end_the_retry(client, db, business_user):
    """The first cycle's lease is gone: what its sender still stores changes nothing."""
    from src.db.session import SyncSessionLocal
    from src.workers import webhooks as W
    _auth, endpoint, one = await _setup(client, db, business_user, V1)
    d, token = await _owe(db, business_user, endpoint), str(uuid.uuid4())
    await db.execute(update(WebhookDelivery).where(WebhookDelivery.id == d).values(
        status="sending", claim_token=token, claimed_at=datetime.now(UTC)))
    await db.commit()
    with SyncSessionLocal() as s:
        stale = W._begin(s, str(d), token)
        for enabled in (False, True):  # off and on again: the delivery was cancelled
            assert (await client.patch(one, headers=_auth, json={"enabled": enabled})).status_code == 200
        assert (await client.post(f"{one}/deliveries/{d}/retry", headers=_auth)).status_code == 202
        # The retry's own sender is out when the old answer arrives.
        token = str(uuid.uuid4())
        await db.execute(update(WebhookDelivery).where(WebhookDelivery.id == d).values(
            status="sending", claim_token=token, claimed_at=datetime.now(UTC)))
        await db.commit()
        current = W._begin(s, str(d), token)
        assert W._settle(s, stale, 410, None) is None
        row = await _delivery(db, d)
        assert (row.status, row.claim_token, row.attempts) == ("sending", current.token, 1)
        assert (await _row(db, endpoint)).enabled
        await db.rollback()
        assert W._settle(s, current, 200, None) == "delivered"


async def test_an_event_just_inside_thirty_days_can_be_retried(client, db, business_user):
    auth, endpoint, one = await _setup(client, db, business_user, V1)
    d = await _failed(db, business_user, endpoint)
    await db.execute(update(WebhookEvent).where(WebhookEvent.user_id == business_user.id).values(
        created_at=datetime.now(UTC) - timedelta(days=29, hours=23)))
    await db.commit()
    assert (await client.post(f"{one}/deliveries/{d}/retry", headers=auth)).status_code == 202


async def test_a_lease_that_expires_meanwhile_is_not_retried_as_if_it_had_ended(
        client, db, business_user, monkeypatch):
    auth, endpoint, one = await _setup(client, db, business_user, V1)
    d = await _owe(db, business_user, endpoint, "sending", attempts=8, claimed_at=datetime.now(UTC),
                   claim_token=str(uuid.uuid4()))
    real = we.read_delivery

    async def then_recovered(*args):
        found = await real(*args)
        monkeypatch.setattr(we, "read_delivery", real)  # once
        with sync_engine.begin() as c:  # what the dispatcher does to an expired lease
            c.execute(text("UPDATE webhook_deliveries SET status = 'exhausted', claimed_at = NULL, claim_token = NULL "
                           "WHERE id = :d"), {"d": d})
        return found

    monkeypatch.setattr(we, "read_delivery", then_recovered)
    assert _code(await client.post(f"{one}/deliveries/{d}/retry", headers=auth)) == (
        409, "webhook_delivery_not_retryable")
    row = await _delivery(db, d)
    assert (row.status, row.retried_at) == ("exhausted", None)


async def test_no_transaction_waits_on_the_limiter(client, db, business_user, base, monkeypatch):
    auth, endpoint, one = await _setup(client, db, business_user, base)
    d = await _failed(db, business_user, endpoint)
    await _audit_settled()
    await db.rollback()
    real, held = routes.rate_limit, []

    async def limiter(request, **kw):
        if kw["zone"] == "webhook_sends":
            with sync_engine.connect() as c:
                held.append(c.execute(text(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                    "AND state LIKE 'idle in transaction%'")).scalar())
        await real(request, **kw)

    monkeypatch.setattr(routes, "rate_limit", limiter)
    for path in ("test", f"deliveries/{d}/retry"):
        assert (await client.post(f"{one}/{path}", headers=auth)).status_code == 202
    assert held == [0, 0]


async def test_sends_are_refused_while_redis_is_down(client, db, business_user, monkeypatch):
    _auth, endpoint, _one = await _setup(client, db, business_user, V1)
    session = await _session(client, business_user)
    down = aioredis.Redis(host="127.0.0.1", port=1, retry=Retry(NoBackoff(), 0))
    monkeypatch.setattr(rl, "_get_redis", lambda: down)
    assert (await client.post(f"{DASHBOARD}/{endpoint}/test", headers=session)).status_code == 503
    assert (await db.execute(select(WebhookEvent.id))).first() is None
