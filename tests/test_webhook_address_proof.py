"""A webhook address gets nothing but tests until its owner gives back the code one carried
(migration 210), from the dashboard and from /api/v1. Real Postgres and Redis, and a
loopback receiver."""
from __future__ import annotations

import asyncio
import json
import uuid

import pytest
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError

from src.db.models import AuditEvent, WebhookDelivery, WebhookEvent
from src.db.session import sync_engine
from src.utils import webhooks as wh
from src.workers import webhooks as W
from tests.test_api_keys_routes import _audit_settled, _session
from tests.test_api_v1_scraper_create import _key
from tests.test_api_v1_webhooks import _RW, _code, _create
from tests.test_api_v1_webhooks import _URL as V1
from tests.test_webhook_endpoints_routes import _URL as DASHBOARD
from tests.test_webhook_endpoints_routes import _row, _set_user
from tests.test_webhook_events import _config, _job, _migration, _set, _user
from tests.test_webhook_sending import queued, receiver  # noqa: F401 - fixtures


@pytest.fixture(params=[V1, DASHBOARD], ids=["v1", "dashboard"])
def base(request):
    return request.param


async def _setup(client, db, user, base, url) -> tuple[dict, str, str]:
    """(headers, endpoint id, the endpoint's URL on this surface): new, so not verified."""
    key = await _key(db, user, _RW)
    r = await _create(client, key, url=url)
    assert r.status_code == 201, r.text
    item = r.json()["endpoint"]
    assert (item["enabled"], item["disabled_reason"], item["verified_at"]) == (False, "unverified", None)
    return key if base == V1 else await _session(client, user), item["id"], f"{base}/{item['id']}"


async def _tested(client, auth, one, queued, receiver) -> dict:  # noqa: F811
    """What a test puts in the receiver's hands."""
    r = await client.post(f"{one}/test", headers=auth)
    assert r.status_code == 202, r.text
    await asyncio.to_thread(W.dispatch_webhooks)
    await asyncio.to_thread(W.send_webhook, *queued.pop())
    return json.loads(receiver.requests.pop()[2])["data"]


async def test_only_the_code_the_address_received_switches_it_on(
        client, db, business_user, base, receiver, queued):  # noqa: F811
    auth, endpoint, one = await _setup(client, db, business_user, base, receiver.url)
    on = await client.patch(one, headers=auth, json={"enabled": True})
    assert (_code(on) == (409, "webhook_endpoint_unverified")) if base == V1 else on.status_code == 409

    code = (await _tested(client, auth, one, queued, receiver))["verification_code"]
    wrong = await client.post(f"{one}/verify", headers=auth, json={"code": code[::-1]})
    assert (_code(wrong) == (422, "invalid_verification_code")) if base == V1 else wrong.status_code == 422
    assert not (await _row(db, endpoint)).enabled

    # Whoever holds the account but not the address finds the code nowhere.
    [d] = (await client.get(f"{one}/deliveries", headers=auth)).json()["data"]
    shown = [wrong.text, (await client.get(one if base == V1 else base, headers=auth)).text,
             (await client.get(f"{one}/deliveries/{d['id']}", headers=auth)).text]
    await _audit_settled()
    [event] = (await db.execute(select(WebhookEvent).where(WebhookEvent.user_id == business_user.id))).scalars()
    trail = (await db.execute(select(AuditEvent.detail).where(AuditEvent.user_id == business_user.id))).scalars()
    assert code not in " ".join([*shown, json.dumps(event.data), *(t or "" for t in trail)])

    right = await client.post(f"{one}/verify", headers=auth, json={"code": f" {code}\n"})
    assert right.status_code == 200, right.text
    item = right.json()
    assert (item["enabled"], item["disabled_reason"]) == (True, None) and item["verified_at"]
    assert "verification_code" not in await _tested(client, auth, one, queued, receiver)
    await _audit_settled()
    assert (await db.execute(select(AuditEvent.id).where(
        AuditEvent.user_id == business_user.id, AuditEvent.event == "webhook_endpoint_verified"))).scalars().one()


async def test_verifying_again_changes_nothing(client, db, business_user, base, receiver, queued):  # noqa: F811
    auth, endpoint, one = await _setup(client, db, business_user, base, receiver.url)
    code = {"code": wh.verification_code(endpoint)}
    first = (await client.post(f"{one}/verify", headers=auth, json=code)).json()
    off = (await client.patch(one, headers=auth, json={"enabled": False})).json()
    again = await client.post(f"{one}/verify", headers=auth, json=code)
    assert again.status_code == 200 and again.json() == off  # its owner switched it off: it stays off
    assert off["verified_at"] == first["verified_at"]
    refused = await client.post(f"{one}/test", headers=auth)
    assert (_code(refused) == (409, "webhook_endpoint_disabled")) if base == V1 else refused.status_code == 409
    assert (await client.patch(one, headers=auth, json={"enabled": True})).json()["enabled"] is True


async def test_guesses_share_the_test_sends_budget_and_one_code_fits_one_endpoint(
        client, db, business_user, base, receiver, queued):  # noqa: F811
    auth, endpoint, one = await _setup(client, db, business_user, base, receiver.url)
    for _ in range(5):
        guess = {"code": wh.verification_code(str(uuid.uuid4()))}
        assert (await client.post(f"{one}/verify", headers=auth, json=guess)).status_code == 422
    r = await client.post(f"{one}/verify", headers=auth, json={"code": wh.verification_code(endpoint)})
    assert r.status_code == 429 and not (await _row(db, endpoint)).enabled


async def test_only_its_owner_with_the_write_scope_verifies(
        client, db, business_user, starter_user, receiver, queued):  # noqa: F811
    _, endpoint, one = await _setup(client, db, business_user, V1, receiver.url)
    await _set_user(db, starter_user, plan="business")
    code = {"code": wh.verification_code(endpoint)}
    other = await _key(db, starter_user, _RW)
    reader = await _key(db, business_user, ("webhooks:read",))
    assert _code(await client.post(f"{one}/verify", headers=other, json=code)) == (404, "not_found")
    assert _code(await client.post(f"{one}/verify", headers=reader, json=code)) == (403, "insufficient_scope")
    assert not (await _row(db, endpoint)).enabled


async def test_a_leased_ordinary_event_never_goes_to_an_unverified_address(
        client, db, business_user, receiver, queued):  # noqa: F811
    _, endpoint, _ = await _setup(client, db, business_user, V1, receiver.url)
    event = WebhookEvent(user_id=business_user.id, type="run.completed", source_id=str(uuid.uuid4()), data={})
    db.add(event)
    await db.flush()
    token = str(uuid.uuid4())
    d = WebhookDelivery(user_id=business_user.id, event_id=event.id, endpoint_id=endpoint, status="sending",
                        claimed_at=text("now()"), claim_token=token)
    db.add(d)
    await db.commit()
    delivery = str(d.id)
    await asyncio.to_thread(W.send_webhook, delivery, token)
    assert receiver.requests == []
    row = (await db.execute(select(WebhookDelivery.status, WebhookDelivery.last_error).where(
        WebhookDelivery.id == delivery))).one()
    assert tuple(row) == ("cancelled", "endpoint_disabled")


_INSERT = ("INSERT INTO webhook_endpoints (id, user_id, url, event_types, secret{0}) VALUES "
           "(gen_random_uuid(), :u, 'x', '[\"run.completed\"]', 'x'{1}) RETURNING id")


def test_the_database_records_nothing_for_it_and_refuses_to_switch_it_on():
    with sync_engine.connect() as conn, conn.begin() as tx:
        uid = _user(conn)
        conn.execute(text(_INSERT.format("", "")), {"u": uid})
        _set(conn, "jobs", _job(conn, uid, _config(conn, uid)), status="done")
        assert conn.execute(text("SELECT count(*) FROM webhook_events WHERE user_id = :u"), {"u": uid}).scalar() == 0
        with pytest.raises(IntegrityError, match="ck_webhook_endpoints_verified"), conn.begin_nested():
            conn.execute(text("UPDATE webhook_endpoints SET enabled = true WHERE user_id = :u"), {"u": uid})
        tx.rollback()


def test_the_migration_switches_off_what_never_proved_itself():
    mig = _migration("210_webhook_address_proof")
    with sync_engine.connect() as conn, conn.begin() as tx:
        with Operations.context(MigrationContext.configure(conn)):
            mig.downgrade()
            uid = _user(conn)
            endpoint = conn.execute(text(_INSERT.format("", "")), {"u": uid}).scalar_one()
            state = text("SELECT enabled, disabled_reason FROM webhook_endpoints WHERE id = :e")
            assert tuple(conn.execute(state, {"e": endpoint}).one()) == (True, None)
            _set(conn, "jobs", _job(conn, uid, _config(conn, uid)), status="done")
            conn.execute(text("INSERT INTO webhook_deliveries (id, user_id, event_id, endpoint_id) "
                              "SELECT gen_random_uuid(), user_id, id, :e FROM webhook_events WHERE user_id = :u"),
                         {"e": endpoint, "u": uid})
            mig.upgrade()
        assert tuple(conn.execute(state, {"e": endpoint}).one()) == (False, "unverified")
        assert conn.execute(text("SELECT status FROM webhook_deliveries WHERE user_id = :u"),
                            {"u": uid}).scalars().all() == ["cancelled"]
        tx.rollback()
