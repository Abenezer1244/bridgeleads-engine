"""Dashboard management of webhook endpoints (/auth/webhook-endpoints). Real DB + Redis."""
from __future__ import annotations

import asyncio
import re
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import event, select, text, update
from sqlalchemy.engine import Engine

from src.api import webhook_endpoints as we
from src.config import settings
from src.db.models import AuditEvent, User, WebhookDelivery, WebhookEndpoint, WebhookEvent
from src.db.session import sync_engine
from src.utils import webhooks as wh
from src.utils.crypto import encrypt_field
from tests.test_api_keys_routes import _PW, _audit_settled, _session

pytestmark = pytest.mark.asyncio

_URL = "/auth/webhook-endpoints"
_HOOK = "https://hooks.example.com/t0ken/x?key=S3NTINEL"


@pytest.fixture(autouse=True)
def _public_api_on(monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", True)
    monkeypatch.setattr(wh, "check_url", lambda _url: None)  # no DNS; tested on its own


async def _create(client, auth, **body):
    return await client.post(_URL, headers=auth, json={
        "url": _HOOK, "event_types": ["run.completed"], "current_password": _PW, **body})


def _verified(made: dict) -> dict:
    """A created endpoint as it is once its owner verified it, without spending a send."""
    with sync_engine.begin() as conn:
        when = conn.execute(text("UPDATE webhook_endpoints SET verified_at = now(), enabled = true, "
                                 "disabled_reason = NULL WHERE id = :e RETURNING verified_at"),
                            {"e": made["endpoint"]["id"]}).scalar_one()
    shown = {"enabled": True, "disabled_reason": None,
             "verified_at": when.astimezone(UTC).isoformat().replace("+00:00", "Z")}
    return {**made, "endpoint": made["endpoint"] | shown}


async def _new(client, auth, **body) -> dict:
    r = await _create(client, auth, **body)
    assert r.status_code == 201, r.text
    return _verified(r.json())


async def _row(db, endpoint_id) -> WebhookEndpoint | None:
    return (await db.execute(select(WebhookEndpoint).where(WebhookEndpoint.id == endpoint_id)
                             .execution_options(populate_existing=True))).scalar_one_or_none()


async def _set_user(db, user, **cols):
    await db.execute(update(User).where(User.id == user.id).values(**cols))
    await db.commit()


async def _owe(db, user, endpoint_id, status="pending", **cols) -> str:
    """One delivery this endpoint still owes."""
    event = WebhookEvent(user_id=user.id, type="run.completed", source_id=str(uuid.uuid4()), data={},
                         fanned_out_at=datetime.now(UTC))
    db.add(event)
    await db.flush()
    d = WebhookDelivery(user_id=user.id, event_id=event.id, endpoint_id=endpoint_id, status=status, **cols)
    db.add(d)
    await db.commit()
    return d.id


async def _delivery(db, delivery_id):
    return (await db.execute(select(WebhookDelivery).where(WebhookDelivery.id == delivery_id)
                             .execution_options(populate_existing=True))).scalar_one_or_none()


async def test_the_secret_is_shown_once_and_the_url_never(client, db, business_user):
    auth = await _session(client, business_user)
    r = await _create(client, auth, description="  My   CRM ", event_types=["run.failed", "run.completed", "run.failed"])
    assert r.status_code == 201 and r.headers["cache-control"] == "no-store"
    issued = _verified(r.json())
    item, secret = issued["endpoint"], issued["secret"]
    assert (item["url_origin"], item["description"], item["event_types"], item["enabled"]) == (
        "https://hooks.example.com", "My CRM", ["run.completed", "run.failed"], True)
    row = await _row(db, item["id"])
    assert (row.url, row.secret) == (_HOOK, secret) and wh.sign([secret], "m", "1", b"")
    listed = await client.get(_URL, headers=auth)
    assert listed.json() == {"data": [item], "max_endpoints": 5, "webhooks_enabled": True}
    patched = await client.patch(f"{_URL}/{item['id']}", headers=auth, json={"description": None})
    assert patched.json() == {**item, "description": None}
    for answer in (listed, patched):
        assert "whsec_" not in answer.text and "S3NTINEL" not in answer.text and "t0ken" not in answer.text
    assert "S3NTINEL" not in r.text
    await _audit_settled()
    events = (await db.execute(select(AuditEvent).where(AuditEvent.user_id == business_user.id))).scalars().all()
    trail = " ".join(f"{e.event} {e.detail}" for e in events)
    assert "webhook_endpoint_created" in trail and "webhook_endpoint_updated" in trail
    assert "S3NTINEL" not in trail and "whsec_" not in trail and "CRM" not in trail


@pytest.mark.parametrize("body", [
    {"event_types": []}, {"event_types": ["webhook.test"]}, {"event_types": ["run.started"]}, {"url": ""},
    {"url": _HOOK + "x" * 2000}, {"description": "x" * 121}, {"description": "a\x00b"}, {"secret": "mine"},
    {"enabled": False}])
async def test_an_invalid_body_is_refused_without_echoing_it(client, db, business_user, body):
    auth = await _session(client, business_user)
    r = await _create(client, auth, **body)
    assert r.status_code == 422 and "S3NTINEL" not in r.text and _PW not in r.text
    assert await we.list_endpoints(db, business_user.id) == []


@pytest.mark.parametrize("fault", [ValueError("10.0.0.5 S3NTINEL"), OSError("dns S3NTINEL"), "slow"])
async def test_every_bad_url_gets_the_same_answer(client, db, business_user, monkeypatch, fault):
    free = we._url_checks._value

    def check(_url):
        if fault == "slow":
            time.sleep(1)
        else:
            raise fault

    monkeypatch.setattr(we, "_URL_CHECK_S", 0.2)
    monkeypatch.setattr(wh, "check_url", check)
    auth = await _session(client, business_user)
    r = await _create(client, auth)
    assert (r.status_code, r.json()) == (422, {"detail": (
        "Use a public https:// address on port 443, without a user name, password or fragment.")})
    assert await we.list_endpoints(db, business_user.id) == []
    for _ in range(500):  # the slow check outlives its answer: it must not free the next test's slot
        if we._url_checks._value == free:
            break
        await asyncio.sleep(0.01)
    assert we._url_checks._value == free


async def test_a_hung_resolver_cannot_pile_up_lookups(client, business_user, monkeypatch):
    release = threading.Event()
    monkeypatch.setattr(we, "_URL_CHECK_S", 0.1)
    monkeypatch.setattr(we, "_url_checks", threading.BoundedSemaphore(1))
    monkeypatch.setattr(wh, "check_url", lambda _url: release.wait(20))
    auth = await _session(client, business_user)
    assert (await _create(client, auth)).status_code == 422  # gave up waiting; the lookup goes on
    assert (await _create(client, auth)).status_code == 503
    release.set()
    for _ in range(100):
        if we._url_checks._value == 1:
            break
        await asyncio.sleep(0.01)
    assert (await _create(client, auth)).status_code == 201


async def test_no_thread_to_be_had_is_busy_and_gives_its_slot_back(client, business_user, monkeypatch):
    def no_thread(*_a):
        raise RuntimeError("can't start new thread")

    auth, free = await _session(client, business_user), we._url_checks._value
    with monkeypatch.context() as m:
        m.setattr(we, "run_within", no_thread)
        assert (await _create(client, auth)).status_code == 503
    assert we._url_checks._value == free


async def test_only_the_origin_is_shown():
    for url, origin in (("https://[2606:4700:4700::1111]/t0ken", "https://[2606:4700:4700::1111]"),
                        ("https://hooks.example.com:443/t0ken?k=1", "https://hooks.example.com")):
        assert we.url_origin(encrypt_field(url)) == origin


async def test_the_password_a_session_and_the_owner_are_required(client, db, business_user, starter_user):
    auth = await _session(client, business_user)
    assert (await _create(client, auth, current_password="wrong-password")).status_code == 400
    assert (await client.get(_URL)).status_code == 401
    one = f"{_URL}/{(await _new(client, auth))['endpoint']['id']}"
    r = await client.post(f"{one}/rotate-secret", headers=auth, json={"current_password": "wrong-password"})
    assert r.status_code == 400
    await _set_user(db, starter_user, plan="business")
    other = await _session(client, starter_user)
    assert (await client.get(_URL, headers=other)).json()["data"] == []
    assert (await client.patch(one, headers=other, json={"enabled": False})).status_code == 404
    assert (await client.delete(one, headers=other)).status_code == 404
    assert (await client.post(f"{one}/rotate-secret", headers=other,
                              json={"current_password": _PW})).status_code == 404
    assert (await _row(db, one.rsplit("/", 1)[1])).enabled


async def test_five_at_most_even_when_two_arrive_at_once(client, db, business_user):
    auth = await _session(client, business_user)
    first = [await _new(client, auth) for _ in range(we.MAX_ENDPOINTS - 1)]
    await client.patch(f"{_URL}/{first[0]['endpoint']['id']}", headers=auth, json={"enabled": False})
    await _audit_settled()  # those writes would wait on the account too
    with sync_engine.connect() as holder:  # both past every earlier check, then let go together
        holder.execute(text("SELECT 1 FROM users WHERE id = :u FOR UPDATE"), {"u": business_user.id})
        both = asyncio.gather(_create(client, auth), _create(client, auth))
        for _ in range(500):
            with sync_engine.connect() as c:
                waiting = c.execute(text("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                                         "AND wait_event_type = 'Lock'")).scalar()
            if waiting == 2:
                break
            await asyncio.sleep(0.01)
        holder.rollback()
    assert waiting == 2 and sorted(r.status_code for r in await both) == [201, 409]
    assert len(await we.list_endpoints(db, business_user.id)) == we.MAX_ENDPOINTS


async def test_signing_out_everywhere_during_the_lookup_stops_the_create(client, db, business_user, monkeypatch):
    auth = await _session(client, business_user)
    await db.commit()  # this test's own session must not be the idle one
    loop, idle = asyncio.get_running_loop(), []

    def check(_url):
        with sync_engine.connect() as c:  # the slow lookup must not hold a transaction open
            idle.append(c.execute(text("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                                       "AND state LIKE 'idle in transaction%'")).scalar())
        asyncio.run_coroutine_threadsafe(
            _set_user(db, business_user, credential_generation=User.credential_generation + 1), loop).result(5)

    monkeypatch.setattr(wh, "check_url", check)
    assert (await _create(client, auth)).status_code == 401 and idle == [0]
    assert await we.list_endpoints(db, business_user.id) == []


async def test_every_write_touches_only_the_columns_the_app_role_may(client, business_user):
    """199 grants columns, not the table: a default SQLAlchemy adds would be refused in production."""
    auth = await _session(client, business_user)
    seen = []

    def record(_conn, _cur, statement, *_rest):
        if "INTO webhook_endpoints" in statement or "UPDATE webhook_endpoints" in statement:
            seen.append(statement)

    event.listen(Engine, "before_cursor_execute", record)
    try:
        endpoint = (await _create(client, auth)).json()["endpoint"]["id"]
        one = f"{_URL}/{endpoint}"
        assert (await client.post(f"{one}/verify", headers=auth,
                                  json={"code": wh.verification_code(endpoint)})).status_code == 200
        for body in ({"enabled": False}, {"enabled": True}, {"description": "x", "event_types": ["run.failed"]}):
            assert (await client.patch(one, headers=auth, json=body)).status_code == 200
        assert (await client.post(f"{one}/rotate-secret", headers=auth,
                                  json={"current_password": _PW})).status_code == 201
    finally:
        event.remove(Engine, "before_cursor_execute", record)
    inserts = [q for q in seen if q.startswith("INSERT")]
    assert [set(re.findall(r"\w+", q.split("(", 1)[1].split(")", 1)[0])) for q in inserts] == [
        {"id", "user_id", "url", "description", "event_types", "secret"}]
    written = {c for q in seen if q.startswith("UPDATE")
               for c in re.findall(r"(\w+)=", q.split(" SET ", 1)[1].split(" WHERE ", 1)[0])}
    assert written == {"description", "event_types", "enabled", "disabled_reason", "failing_since",
                       "secret", "prev_secret", "prev_secret_expires_at", "verified_at"}


async def test_a_subscription_change_cannot_stay_uncommitted_for_a_minute(client, business_user, monkeypatch):
    auth = await _session(client, business_user)
    limits, read = [], we.get_endpoint

    async def after_the_write(db, *a):
        limits.append((await db.execute(text(
            "SELECT current_setting('statement_timeout'), current_setting('idle_in_transaction_session_timeout')"))).one())
        return await read(db, *a)

    monkeypatch.setattr(we, "get_endpoint", after_the_write)
    one = f"{_URL}/{(await _new(client, auth))['endpoint']['id']}"
    assert (await client.patch(one, headers=auth, json={"event_types": ["run.failed"]})).status_code == 200
    assert limits == [("5s", "5s")] * 2


async def test_rotation_keeps_the_last_two_secrets(client, db, business_user):
    auth = await _session(client, business_user)
    made = await _new(client, auth)
    one = f"{_URL}/{made['endpoint']['id']}/rotate-secret"
    secrets = [made["secret"]]
    for _ in range(2):
        r = await client.post(one, headers=auth, json={"current_password": _PW})
        assert r.status_code == 201 and r.headers["cache-control"] == "no-store"
        secrets.append(r.json()["secret"])
    row = await _row(db, made["endpoint"]["id"])
    assert (row.secret, row.prev_secret) == (secrets[2], secrets[1]) and len(set(secrets)) == 3
    left = row.prev_secret_expires_at - datetime.now(UTC)
    assert timedelta(hours=23, minutes=59) < left <= timedelta(hours=24)
    assert r.json()["endpoint"]["previous_secret_expires_at"] is not None


async def test_switching_off_cancels_everything_owed_and_on_revives_nothing(client, db, business_user):
    auth = await _session(client, business_user)
    a, b = [(await _new(client, auth))["endpoint"]["id"] for _ in range(2)]
    waiting = await _owe(db, business_user, a)
    leased = await _owe(db, business_user, a, "sending", claimed_at=datetime.now(UTC), claim_token=str(uuid.uuid4()))
    done = await _owe(db, business_user, a, "delivered", delivered_at=datetime.now(UTC))
    other = await _owe(db, business_user, b)
    r = await client.patch(f"{_URL}/{a}", headers=auth, json={"enabled": False})
    assert (r.json()["enabled"], r.json()["disabled_reason"]) == (False, "user")
    for d in (waiting, leased):
        row = await _delivery(db, d)
        assert (row.status, row.last_error, row.claim_token) == ("cancelled", "endpoint_disabled", None)
    assert (await _delivery(db, done)).status == "delivered" and (await _delivery(db, other)).status == "pending"
    await db.execute(update(WebhookEndpoint).where(WebhookEndpoint.id == a)
                     .values(disabled_reason="failing", failing_since=datetime.now(UTC) - timedelta(days=4)))
    await db.commit()
    back = (await client.patch(f"{_URL}/{a}", headers=auth, json={"enabled": True})).json()
    assert (back["enabled"], back["disabled_reason"], back["failing_since"]) == (True, None, None)
    assert (await _delivery(db, waiting)).status == "cancelled"


async def test_after_a_downgrade_an_endpoint_can_only_do_less(client, db, business_user, monkeypatch):
    auth = await _session(client, business_user)
    one = f"{_URL}/{(await _new(client, auth, event_types=['run.completed', 'run.failed']))['endpoint']['id']}"
    await _set_user(db, business_user, plan="free")
    looked_up = []
    monkeypatch.setattr(wh, "check_url", looked_up.append)
    assert (await client.get(_URL, headers=auth)).json()["webhooks_enabled"] is False
    # One forbidden change refuses the whole request.
    r = await client.patch(one, headers=auth, json={"description": "new", "event_types": ["batch.failed"]})
    assert r.status_code == 403 and (await _row(db, one.rsplit("/", 1)[1])).description is None
    for body, code in (({"event_types": ["run.failed"]}, 200), ({"event_types": ["run.completed"]}, 403),
                       ({"description": "ok"}, 200), ({"enabled": False}, 200), ({"enabled": True}, 403)):
        assert (await client.patch(one, headers=auth, json=body)).status_code == code, body
    assert (await _create(client, auth)).status_code == 403 and looked_up == []
    assert (await client.post(f"{one}/rotate-secret", headers=auth,
                              json={"current_password": _PW})).status_code == 403
    assert (await client.delete(one, headers=auth)).status_code == 204


@pytest.mark.parametrize("body", [{}, {"url": _HOOK}, {"enabled": None}, {"event_types": None}, {"event_types": []}])
async def test_an_invalid_change_is_refused(client, business_user, body):
    auth = await _session(client, business_user)
    one = f"{_URL}/{(await _new(client, auth))['endpoint']['id']}"
    assert (await client.patch(one, headers=auth, json=body)).status_code == 422


async def test_deleting_takes_its_history_and_only_its_own(client, db, business_user):
    auth = await _session(client, business_user)
    a, b = [(await _new(client, auth))["endpoint"]["id"] for _ in range(2)]
    gone, kept = await _owe(db, business_user, a), await _owe(db, business_user, b)
    assert (await client.delete(f"{_URL}/{a}", headers=auth)).status_code == 204
    assert (await client.delete(f"{_URL}/{a}", headers=auth)).status_code == 404
    assert await _delivery(db, gone) is None and await _delivery(db, kept) is not None


async def test_with_the_public_api_off_nothing_is_added_but_all_can_be_removed(
        client, db, business_user, monkeypatch):
    auth = await _session(client, business_user)
    one = f"{_URL}/{(await _new(client, auth))['endpoint']['id']}"
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", False)
    assert (await _create(client, auth)).status_code == 404
    assert (await client.post(f"{one}/rotate-secret", headers=auth,
                              json={"current_password": _PW})).status_code == 404
    assert (await client.get(_URL, headers=auth)).json()["webhooks_enabled"] is False
    assert (await client.patch(one, headers=auth, json={"enabled": False})).status_code == 200
    assert (await client.patch(one, headers=auth, json={"enabled": True})).status_code == 404
    assert (await client.delete(one, headers=auth)).status_code == 204


async def test_an_account_not_on_the_rollout_list_adds_nothing_but_can_remove(
        client, db, business_user, monkeypatch):
    auth = await _session(client, business_user)
    one = f"{_URL}/{(await _new(client, auth))['endpoint']['id']}"
    monkeypatch.setattr(settings, "PUBLIC_API_ALLOWED_ACCOUNTS", "0b0f1c1e-0000-4000-8000-000000000001")
    r = await _create(client, auth)
    assert r.status_code == 403 and "not enabled for this account" in r.text, r.text
    assert (await client.get(_URL, headers=auth)).json()["webhooks_enabled"] is False
    assert (await client.delete(one, headers=auth)).status_code == 204


async def test_an_unreadable_address_is_listed_and_can_be_deleted(client, db, business_user, monkeypatch):
    auth = await _session(client, business_user)
    bad, good = [(await _new(client, auth))["endpoint"]["id"] for _ in range(2)]
    await db.execute(text("UPDATE webhook_endpoints SET url = 'not-fernet', secret = 'not-fernet' WHERE id = :e"),
                     {"e": bad})
    await db.commit()
    monkeypatch.setattr(settings, "PII_ENCRYPTION_STRICT", True)
    listed = {e["id"]: e["url_origin"] for e in (await client.get(_URL, headers=auth)).json()["data"]}
    assert listed == {bad: None, good: "https://hooks.example.com"}
    assert (await client.delete(f"{_URL}/{bad}", headers=auth)).status_code == 204


async def test_the_legal_gate_leaves_only_looking_and_deleting(client, db, business_user, monkeypatch):
    auth = await _session(client, business_user)
    one = f"{_URL}/{(await _new(client, auth))['endpoint']['id']}"
    monkeypatch.setattr(settings, "LEGAL_REACCEPT_ENFORCED", True)
    assert (await client.patch(one, headers=auth, json={"enabled": True})).status_code == 403
    assert (await _create(client, auth)).status_code == 403
    assert (await client.get(_URL, headers=auth)).status_code == 200
    assert (await client.delete(one, headers=auth)).status_code == 204
