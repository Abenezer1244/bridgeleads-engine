"""/api/v1/webhook-endpoints (P4c-2). Real Postgres and Redis.

The service is the dashboard's (tests/test_webhook_endpoints_routes.py). These cover what
the public API adds: key authority rechecked under its lock, retries that never repeat a
change, and delivery history."""
from __future__ import annotations

import asyncio
import json
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select, text, update

from src.api import webhook_endpoints as we
from src.config import settings
from src.db.models import ApiKey, AuditEvent, User, WebhookEndpoint, WebhookRequest
from src.db.session import sync_engine
from src.utils import webhooks as wh
from tests.test_api_keys_routes import _audit_settled, _session
from tests.test_api_v1_scraper_create import _idem, _key
from tests.test_webhook_endpoints_routes import _HOOK, _owe, _row, _set_user, _verified

pytestmark = pytest.mark.asyncio

_URL = "/api/v1/webhook-endpoints"
_RW = ("webhooks:read", "webhooks:write")


@pytest.fixture(autouse=True)
def _public_api_on(monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", True)
    monkeypatch.setattr(wh, "check_url", lambda _url: None)


async def _create(client, auth, idem=None, **body):
    return await client.post(_URL, headers={**auth, "Idempotency-Key": idem or _idem()},
                             json={"url": _HOOK, "event_types": ["run.completed"], **body})


async def _new(client, auth, **body) -> dict:
    r = await _create(client, auth, **body)
    assert r.status_code == 201, r.text
    return _verified(r.json())


async def _rotate(client, auth, endpoint_id, idem=None):
    return await client.post(f"{_URL}/{endpoint_id}/rotate-secret",
                             headers={**auth, "Idempotency-Key": idem or _idem()})


def _code(r) -> tuple[int, str]:
    return r.status_code, r.json()["error"]["code"]


async def _count(db, user) -> int:
    return len(await we.list_endpoints(db, user.id))


async def test_an_endpoint_from_create_to_delete(client, db, business_user):
    auth = await _key(db, business_user, _RW)
    made = await _new(client, auth, description="CRM")
    item, one = made["endpoint"], f"{_URL}/{made['endpoint']['id']}"
    assert made["secret"].startswith("whsec_") and item["url_origin"] == "https://hooks.example.com"
    listed, read = await client.get(_URL, headers=auth), await client.get(one, headers=auth)
    assert listed.json() == {"data": [item]} and read.json() == item
    off = await client.patch(one, headers=auth, json={"enabled": False})
    assert (off.json()["enabled"], off.json()["disabled_reason"]) == (False, "user")
    for r in (listed, read, off):
        assert "whsec_" not in r.text and "S3NTINEL" not in r.text
    assert (await client.delete(one, headers=auth)).status_code == 204
    assert _code(await client.get(one, headers=auth)) == (404, "not_found")
    await _audit_settled()
    key_id = str((await db.execute(select(ApiKey.id).where(ApiKey.user_id == business_user.id))).scalar_one())
    trail = {e.event: e.detail for e in (await db.execute(select(AuditEvent).where(
        AuditEvent.user_id == business_user.id, AuditEvent.event.like("webhook_%")))).scalars()}
    assert set(trail) == {"webhook_endpoint_created", "webhook_endpoint_updated", "webhook_endpoint_deleted"}
    assert all(f"api_key={key_id}" in d and "S3NTINEL" not in d for d in trail.values())


async def test_reading_and_writing_are_separate_scopes_and_accounts(client, db, business_user, starter_user):
    writer = await _key(db, business_user, ("webhooks:write",))
    reader = await _key(db, business_user, ("webhooks:read",))
    await _set_user(db, starter_user, plan="business")
    other = await _key(db, starter_user, _RW)
    endpoint = (await _new(client, writer))["endpoint"]["id"]
    one, d = f"{_URL}/{endpoint}", await _owe(db, business_user, endpoint)
    for call in (_create(client, reader), _rotate(client, reader, endpoint), client.delete(one, headers=reader),
                 client.patch(one, headers=reader, json={"enabled": False}), client.get(_URL, headers=writer),
                 client.get(f"{one}/deliveries", headers=writer)):
        assert _code(await call) == (403, "insufficient_scope")
    assert (await client.get(_URL, headers=other)).json() == {"data": []}
    for call in (client.get(one, headers=other), client.delete(one, headers=other), _rotate(client, other, endpoint),
                 client.patch(one, headers=other, json={"enabled": False}),
                 client.get(f"{one}/deliveries", headers=other),
                 client.get(f"{one}/deliveries/{d}", headers=other)):
        assert _code(await call) == (404, "not_found")
    assert (await _row(db, endpoint)).enabled


async def test_a_repeated_create_makes_one_endpoint_and_never_repeats_the_secret(client, db, business_user, monkeypatch):
    auth, idem = await _key(db, business_user, _RW), _idem()
    assert _code(await client.post(_URL, headers=auth, json={"url": _HOOK, "event_types": ["run.failed"]}))[0] == 422
    first = await _create(client, auth, idem, event_types=["run.failed", "run.completed"])
    looked_up = []
    monkeypatch.setattr(wh, "check_url", looked_up.append)
    again = await _create(client, auth, idem, event_types=["run.completed", "run.failed"])  # the same set
    assert (first.status_code, again.status_code) == (201, 200) and looked_up == []
    assert again.json() == {"endpoint": first.json()["endpoint"], "secret": None}
    assert _code(await _create(client, auth, idem, url=_HOOK + "2")) == (422, "idempotency_key_reused")
    assert await _count(db, business_user) == 1
    row = (await db.execute(select(WebhookRequest).where(WebhookRequest.user_id == business_user.id))).scalar_one()
    assert len(row.fingerprint) == 64 and row.fingerprint != we.hashlib.sha256(json.dumps(
        {"op": "create", "url": _HOOK, "event_types": ["run.completed", "run.failed"], "description": None},
        sort_keys=True, separators=(",", ":")).encode()).hexdigest()  # keyed, not a bare hash


async def test_a_late_retry_never_restores_a_deleted_endpoint(client, db, business_user):
    auth, idem, turn = await _key(db, business_user, _RW), _idem(), _idem()
    endpoint = (await _create(client, auth, idem)).json()["endpoint"]["id"]
    assert (await _rotate(client, auth, endpoint, turn)).status_code == 201
    assert (await client.delete(f"{_URL}/{endpoint}", headers=auth)).status_code == 204
    assert _code(await _create(client, auth, idem)) == (409, "webhook_endpoint_deleted")
    assert _code(await _rotate(client, auth, endpoint, turn)) == (409, "webhook_endpoint_deleted")
    assert await _count(db, business_user) == 0


async def _until_waiting(holder, count: int) -> None:
    """Until this many sessions wait for the holder's locks, directly or behind one another."""
    pid = holder.execute(text("SELECT pg_backend_pid()")).scalar()
    for _ in range(500):
        with sync_engine.connect() as c:
            waiting = c.execute(text(
                "WITH RECURSIVE held(pid) AS (SELECT CAST(:p AS int) UNION SELECT a.pid FROM pg_stat_activity a "
                "JOIN held ON held.pid = ANY(pg_blocking_pids(a.pid)) WHERE a.wait_event_type = 'Lock') "
                "SELECT count(*) - 1 FROM held"), {"p": pid}).scalar()
        if waiting == count:
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"{waiting} of {count} waiting")


async def _both_waiting(user, *calls):
    """Start the calls while the account is locked; let go once every one waits for it."""
    await _audit_settled()  # those writes would wait on the account too
    with sync_engine.connect() as holder:
        holder.execute(text("SELECT 1 FROM users WHERE id = :u FOR UPDATE"), {"u": user.id})
        running = asyncio.gather(*calls)
        await _until_waiting(holder, len(calls))
        holder.rollback()
    return await running


async def test_two_of_the_same_request_at_once_change_one_thing(client, db, business_user):
    auth, idem, turn = await _key(db, business_user, _RW), _idem(), _idem()
    made = await _both_waiting(business_user, _create(client, auth, idem), _create(client, auth, idem))
    assert sorted(r.status_code for r in made) == [200, 201] and await _count(db, business_user) == 1
    endpoint = made[0].json()["endpoint"]["id"]
    first = next(r.json()["secret"] for r in made if r.status_code == 201)
    turned = await _both_waiting(business_user, *(_rotate(client, auth, endpoint, turn) for _ in range(2)))
    assert sorted(r.status_code for r in turned) == [200, 201]
    row = await _row(db, endpoint)
    # Rotated once: the secret in use before it still signs.
    assert row.prev_secret == first and row.secret in {r.json()["secret"] for r in turned}


async def test_a_retried_rotation_keeps_the_old_secret_signing(client, db, business_user):
    auth, turn = await _key(db, business_user, _RW), _idem()
    made = await _new(client, auth)
    endpoint = made["endpoint"]["id"]
    new = (await _rotate(client, auth, endpoint, turn)).json()["secret"]
    again = await _rotate(client, auth, endpoint, turn)
    assert again.status_code == 200 and again.json()["secret"] is None
    row = await _row(db, endpoint)
    assert (row.secret, row.prev_secret) == (new, made["secret"])
    other = (await _new(client, auth))["endpoint"]["id"]
    assert _code(await _rotate(client, auth, other, turn)) == (422, "idempotency_key_reused")


@pytest.mark.parametrize("change,code", [
    ("UPDATE api_keys SET revoked_at = now() WHERE user_id = :u", (401, "invalid_api_key")),
    ("UPDATE api_keys SET expires_at = now() WHERE user_id = :u", (401, "invalid_api_key")),
    ("UPDATE users SET credential_generation = credential_generation + 1 WHERE id = :u", (401, "invalid_api_key")),
    ("""UPDATE api_keys SET scopes = '["webhooks:read"]' WHERE user_id = :u""", (403, "insufficient_scope")),
    ("UPDATE users SET plan = 'free' WHERE id = :u", (403, "plan_required"))])
async def test_a_key_that_lost_its_authority_during_the_lookup_creates_nothing(
        client, db, business_user, monkeypatch, change, code):
    auth = await _key(db, business_user, _RW)

    def check(_url):
        with sync_engine.begin() as c:
            # A key's scopes and expiry never change (192's guard); time passing can expire it.
            c.execute(text("SET LOCAL session_replication_role = 'replica'"))
            c.execute(text(change), {"u": business_user.id})

    monkeypatch.setattr(wh, "check_url", check)
    assert _code(await _create(client, auth)) == code
    assert await _count(db, business_user) == 0
    assert (await db.execute(select(WebhookRequest))).first() is None


async def test_a_key_that_expires_while_it_waits_for_its_lock_changes_nothing(client, db, business_user):
    auth = await _key(db, business_user, _RW)
    endpoint = (await _new(client, auth))["endpoint"]["id"]
    key_id = str((await db.execute(select(ApiKey.id).where(ApiKey.user_id == business_user.id))).scalar_one())
    await _audit_settled()
    user_id = business_user.id
    with sync_engine.connect() as holder:
        holder.execute(text("SET LOCAL session_replication_role = 'replica'"))
        holder.execute(text("SELECT 1 FROM api_keys WHERE id = :k FOR UPDATE"), {"k": key_id})
        change = asyncio.ensure_future(we.delete_endpoint(db, user_id, endpoint, by=key_id))
        await _until_waiting(holder, 1)
        # Live when the wait began, expired when it ends.
        holder.execute(text("UPDATE api_keys SET expires_at = :t WHERE id = :k"),
                       {"t": datetime.now(UTC), "k": key_id})
        holder.commit()
    with pytest.raises(we.Refused) as refused:
        await change
    assert refused.value.code == "key_revoked" and (await _row(db, endpoint)).enabled  # before any rollback
    await db.rollback()


async def test_a_revocation_waits_for_the_change_it_races(client, db, business_user, monkeypatch):
    """revoke_key() takes no account lock: the key's own lock orders the two."""
    auth = await _key(db, business_user, _RW)
    real, blocked = we.replay, []

    async def slow(db_, user_id, retry):
        found = await real(db_, user_id, retry)
        if db_.in_transaction() and calls.append(1) is None and len(calls) == 2:  # under the locks
            with sync_engine.connect() as c:
                c.execute(text("SET lock_timeout = '200ms'"))
                try:
                    c.execute(text("UPDATE api_keys SET revoked_at = now() WHERE user_id = :u"),
                              {"u": business_user.id})
                except Exception as exc:  # noqa: BLE001 - its class is the assertion
                    blocked.append(exc.orig.pgcode)
        return found

    calls: list[int] = []
    monkeypatch.setattr(we, "replay", slow)
    assert (await _create(client, auth)).status_code == 201 and blocked == ["55P03"]


async def test_the_refusals_are_the_v1_envelope(client, db, business_user, monkeypatch):
    auth = await _key(db, business_user, _RW)
    endpoint = (await _new(client, auth))["endpoint"]["id"]
    for body in ({"event_types": ["webhook.test"]}, {"secret": "x"}, {"current_password": "x"}):
        r = await _create(client, auth, **body)
        assert _code(r) == (422, "invalid_request") and "S3NTINEL" not in r.text
    assert _code(await client.patch(f"{_URL}/{endpoint}", headers=auth, json={"url": _HOOK})) == (
        422, "invalid_request")

    def private(_url):
        raise ValueError("10.0.0.5 S3NTINEL")

    monkeypatch.setattr(wh, "check_url", private)
    r = await _create(client, auth)
    assert _code(r) == (422, "invalid_webhook_url") and "10.0.0.5" not in r.text and "S3NTINEL" not in r.text

    async def busy(_url):
        raise we.Refused("busy", "x")

    monkeypatch.setattr(we, "check_url", busy)
    r = await _create(client, auth)
    assert _code(r) == (503, "service_unavailable") and r.headers["retry-after"] == "5"


async def test_the_endpoint_limit_holds(client, db, business_user):
    auth = await _key(db, business_user, _RW)
    for _ in range(we.MAX_ENDPOINTS):
        await _new(client, auth)
    assert _code(await _create(client, auth)) == (409, "webhook_endpoint_limit")


async def _history(db, user, endpoint) -> list[str]:
    """Five deliveries, two of them created in the same instant; ids newest first."""
    at = datetime.now(UTC) - timedelta(minutes=5)
    ids = [await _owe(db, user, endpoint, created_at=at + timedelta(minutes=m)) for m in (0, 1, 1, 2)]
    ids.append(await _owe(db, user, endpoint, "delivered", created_at=at + timedelta(minutes=3),
                          delivered_at=at, attempts=2, last_status_code=204))
    return [str(r) for r in (await db.execute(text(
        "SELECT id FROM webhook_deliveries WHERE id = ANY(CAST(:i AS uuid[])) ORDER BY created_at DESC, id DESC"),
        {"i": ids})).scalars()]


async def test_history_is_paged_filtered_and_the_same_from_both_sides(client, db, business_user):
    auth = await _key(db, business_user, _RW)
    endpoint, other = [(await _new(client, auth))["endpoint"]["id"] for _ in range(2)]
    expected = await _history(db, business_user, endpoint)
    await _owe(db, business_user, other)
    session = await _session(client, business_user)
    for base, who in ((_URL, auth), ("/auth/webhook-endpoints", session)):
        url, seen, cursor = f"{base}/{endpoint}/deliveries", [], None
        for _ in range(5):
            page = (await client.get(url, headers=who, params={
                "limit": 2, **({"cursor": cursor} if cursor else {})})).json()
            seen += [d["id"] for d in page["data"]]
            cursor = page["next_cursor"]
            assert page["has_more"] is (cursor is not None)
            if cursor is None:
                break
        assert seen == expected, base
        [done] = (await client.get(url, headers=who, params={"status": "delivered"})).json()["data"]
        assert (done["id"], done["attempts"], done["last_status_code"], done["next_attempt_at"]) == (
            expected[0], 2, 204, None)  # the row still holds the last due time
        [waiting] = (await client.get(url, headers=who, params={"status": "pending", "limit": 1})).json()["data"]
        assert waiting["next_attempt_at"] is not None and "claim_token" not in waiting
        assert (await client.get(url, headers=who, params={"cursor": "x"})).status_code == 422
        assert (await client.get(url, headers=who, params={"status": "lost"})).status_code == 422
        assert (await client.get(f"{base}/{uuid.uuid4()}/deliveries", headers=who)).status_code == 404
        assert (await client.get(f"{base}/{other}/deliveries/{expected[0]}", headers=who)).status_code == 404


async def test_a_delivery_shows_the_body_its_requests_carry(client, db, business_user):
    auth = await _key(db, business_user, _RW)
    endpoint = (await _new(client, auth))["endpoint"]["id"]
    d = await _owe(db, business_user, endpoint)
    event = (await db.execute(text(
        "UPDATE webhook_events SET data = :v WHERE id = (SELECT event_id FROM webhook_deliveries WHERE id = :d) "
        "RETURNING id, type, created_at, data"), {"d": d, "v": json.dumps({"run_id": "é", "a": 1})})).one()
    await db.commit()
    got = (await client.get(f"{_URL}/{endpoint}/deliveries/{d}", headers=auth)).json()
    assert got["body"].encode() == wh.event_body(event.type, event.created_at, event.data)
    assert (got["event_id"], got["event_type"]) == (wh.event_public_id(event.id), "run.completed")


async def test_a_downgraded_account_can_change_nothing_with_a_key(client, db, business_user):
    auth = await _key(db, business_user, _RW)
    endpoint = (await _new(client, auth))["endpoint"]["id"]
    await db.execute(update(User).where(User.id == business_user.id).values(plan="free"))
    await db.commit()
    for call in (client.delete(f"{_URL}/{endpoint}", headers=auth), client.get(_URL, headers=auth)):
        assert _code(await call) == (403, "plan_required")
    assert (await db.execute(select(WebhookEndpoint.id).where(
        WebhookEndpoint.user_id == business_user.id))).scalar_one()


async def test_a_downgrade_after_the_key_was_checked_still_refuses(client, db, business_user):
    """The plan is judged again under the locks, for changes that only narrow or remove too."""
    auth = await _key(db, business_user, _RW)
    endpoint = (await _new(client, auth))["endpoint"]["id"]
    key_id = str((await db.execute(select(ApiKey.id).where(ApiKey.user_id == business_user.id))).scalar_one())
    await _set_user(db, business_user, plan="free")
    for change in (we.delete_endpoint(db, business_user.id, endpoint, by=key_id),
                   we.update_endpoint(db, business_user.id, endpoint, {"enabled": False}, by=key_id)):
        with pytest.raises(we.Refused, match="Business or Agency"):
            await change
        await db.rollback()
    assert (await _row(db, endpoint)).enabled
