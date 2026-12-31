"""Dashboard management of scoped API keys (/auth/api-keys). Real DB + Redis."""

from __future__ import annotations

import uuid

import pytest
from httpx import AsyncClient
from sqlalchemy import select, update

from src.api import public_keys as pk
from src.api.auth import generate_api_key
from src.config import settings
from src.db.models import AuditEvent, User

pytestmark = pytest.mark.asyncio

_PW = "TestPass123!"
_URL = "/auth/api-keys"


@pytest.fixture(autouse=True)
def _public_api_on(monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", True)


async def _session(client: AsyncClient, user: User) -> dict[str, str]:
    r = await client.post("/auth/login", json={"email": user.email, "password": _PW})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


async def _audit_settled() -> None:
    """audit_log persists in the background: wait for those writes before reading them."""
    import asyncio

    from src.api.middleware.security import _audit_tasks
    if _audit_tasks:
        await asyncio.gather(*list(_audit_tasks))


async def _create(client, auth, **body):
    body = {"name": "ci", "scopes": ["leads:read"], "current_password": _PW, **body}
    return await client.post(_URL, json=body, headers=auth)


async def test_create_shows_the_token_once_and_list_never_does(client, db, business_user):
    auth = await _session(client, business_user)
    r = await _create(client, auth, name="Zapier", scopes=["runs:read", "leads:read"])
    assert r.status_code == 201, r.text
    assert r.headers["cache-control"] == "no-store"
    body = r.json()
    token, item = body["token"], body["key"]
    assert pk.parse_key_id(token) and item["prefix"] == token[: len(item["prefix"])]
    assert (item["name"], item["scopes"], item["status"]) == (
        "Zapier", ["leads:read", "runs:read"], "active")
    assert (await pk.authenticate(db, token)).key_id == item["id"]

    listed = await client.get(_URL, headers=auth)
    assert listed.status_code == 200 and listed.headers["cache-control"] == "no-store"
    page = listed.json()
    assert page["api_access_enabled"] is True and page["has_more"] is False
    assert [k["id"] for k in page["data"]] == [item["id"]]
    text = listed.text
    secret = token[len(item["prefix"]) + 1:]
    assert len(secret) == 43 and secret not in text and "secret_hash" not in text
    assert set(page["data"][0]) == set(item)


async def test_while_the_public_api_is_off_keys_can_only_be_listed_and_revoked(
        client, db, business_user, monkeypatch):
    auth = await _session(client, business_user)
    key = (await _create(client, auth)).json()["key"]["id"]
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", False)
    for r in (await _create(client, auth),
              await client.post(f"{_URL}/{key}/rotate", json={"current_password": _PW}, headers=auth)):
        assert r.status_code == 404, r.text
    listed = (await client.get(_URL, headers=auth)).json()
    assert listed["api_access_enabled"] is False and [k["id"] for k in listed["data"]] == [key]
    assert (await client.delete(f"{_URL}/{key}", headers=auth)).status_code == 204


async def test_an_account_not_on_the_rollout_list_can_only_list_and_revoke(
        client, db, business_user, monkeypatch):
    auth = await _session(client, business_user)
    key = (await _create(client, auth)).json()["key"]["id"]
    for listed in (str(uuid.uuid4()), f"{uuid.uuid4()}, {uuid.uuid4()}"):
        monkeypatch.setattr(settings, "PUBLIC_API_ALLOWED_ACCOUNTS", listed)
        for r in (await _create(client, auth),
                  await client.post(f"{_URL}/{key}/rotate", json={"current_password": _PW}, headers=auth)):
            assert r.status_code == 403 and "not enabled for this account" in r.text, r.text
        page = (await client.get(_URL, headers=auth)).json()
        assert page["api_access_enabled"] is False and [k["id"] for k in page["data"]] == [key]
    monkeypatch.setattr(settings, "PUBLIC_API_ALLOWED_ACCOUNTS", f"{uuid.uuid4()}, {business_user.id.upper()} ")
    assert (await client.get(_URL, headers=auth)).json()["api_access_enabled"] is True
    assert (await _create(client, auth)).status_code == 201
    monkeypatch.setattr(settings, "PUBLIC_API_ALLOWED_ACCOUNTS", "")
    assert (await client.delete(f"{_URL}/{key}", headers=auth)).status_code == 204


async def test_issuing_needs_the_password_and_a_session(client, db, business_user):
    auth = await _session(client, business_user)
    r = await _create(client, auth, current_password="wrong-password")
    assert r.status_code == 400 and r.headers["cache-control"] == "no-store"
    assert (await pk.list_keys(db, business_user.id))[0] == []

    raw, key_hash = generate_api_key()      # the legacy dashboard key
    await db.execute(update(User).where(User.id == business_user.id).values(api_key_hash=key_hash))
    await db.commit()
    legacy = {"Authorization": f"Bearer {raw}"}
    item = (await _create(client, auth)).json()
    scoped = {"Authorization": f"Bearer {item['token']}"}
    one = f"{_URL}/{item['key']['id']}"
    for creds, code in ((legacy, 403), (scoped, 401)):
        for call in (client.get(_URL, headers=creds), _create(client, creds),
                     client.post(f"{one}/rotate", json={"current_password": _PW}, headers=creds),
                     client.delete(one, headers=creds)):
            r = await call
            assert r.status_code == code, (creds is scoped, r.status_code)
            assert r.headers["cache-control"] == "no-store"
    assert await pk.authenticate(db, item["token"]) is not None, "a refused call changed the key"


async def test_a_rejected_body_never_echoes_the_password(client, business_user):
    auth = await _session(client, business_user)
    sentinel = "Sentinel-Pw-7f3a"
    for body in ({"name": "x", "current_password": sentinel},                  # missing scopes
                 {"name": "x", "scopes": ["leads:read"], "current_password": sentinel,
                  "extra": "field"},
                 {"name": "x" * 65, "scopes": ["leads:read"], "current_password": sentinel}):
        r = await client.post(_URL, json=body, headers=auth)
        assert r.status_code == 422, body
        assert r.headers["cache-control"] == "no-store"
        assert sentinel not in r.text
        assert all(set(e) == {"type", "loc", "msg"} for e in r.json()["detail"])
    r = await client.post("/auth/login", json={"password": sentinel})
    assert r.status_code == 422 and sentinel not in r.text


@pytest.mark.parametrize("body,code", [
    ({"scopes": ["admin"]}, 422),
    ({"scopes": ["leads:read"] * 17}, 422),
    ({"expires_at": "2020-01-01T00:00:00Z"}, 422),
    ({"name": "  "}, 422),
])
async def test_invalid_keys_are_refused(client, db, business_user, body, code):
    auth = await _session(client, business_user)
    assert (await _create(client, auth, **body)).status_code == code
    assert (await pk.list_keys(db, business_user.id))[0] == []


async def test_plan_and_cap(client, db, business_user, starter_user):
    starter = await _session(client, starter_user)
    r = await _create(client, starter)
    assert r.status_code == 403
    listed = (await client.get(_URL, headers=starter)).json()
    assert listed == {"data": [], "has_more": False, "next_cursor": None,
                      "api_access_enabled": False}

    auth = await _session(client, business_user)
    # Fill the cap through the service: ten route calls would hit the per-account
    # re-auth rate limit (429) first, which is right but not what this tests.
    for i in range(pk.MAX_ACTIVE_KEYS):
        await pk.mint_key(db, business_user.id, name=f"k{i}", scopes=["leads:read"],
                          session_generation=0)
    await db.commit()
    assert (await _create(client, auth, name="one-too-many")).status_code == 409


async def test_rotate_replaces_the_key_and_is_on_the_security_feed(client, db, business_user):
    auth = await _session(client, business_user)
    first = (await _create(client, auth, name="prod", scopes=["usage:read"])).json()
    r = await client.post(f"{_URL}/{first['key']['id']}/rotate",
                          json={"current_password": _PW}, headers=auth)
    assert r.status_code == 201 and r.headers["cache-control"] == "no-store"
    second = r.json()
    assert second["key"]["id"] != first["key"]["id"]
    assert (second["key"]["name"], second["key"]["scopes"]) == ("prod", ["usage:read"])
    assert await pk.authenticate(db, first["token"]) is None
    assert await pk.authenticate(db, second["token"]) is not None
    statuses = {k["id"]: k["status"] for k in (await client.get(_URL, headers=auth)).json()["data"]}
    assert statuses == {first["key"]["id"]: "revoked", second["key"]["id"]: "active"}
    again = await client.post(f"{_URL}/{first['key']['id']}/rotate",
                              json={"current_password": _PW}, headers=auth)
    assert again.status_code == 404
    bad_pw = await client.post(f"{_URL}/{second['key']['id']}/rotate",
                               json={"current_password": "nope"}, headers=auth)
    assert bad_pw.status_code == 400

    await _audit_settled()
    feed = {e["event"] for e in (await client.get("/auth/security-events", headers=auth)).json()}
    assert {"api_key_created", "api_key_rotated"} <= feed
    detail = (await db.execute(select(AuditEvent.detail).where(
        AuditEvent.user_id == business_user.id, AuditEvent.event == "api_key_rotated"))).scalar_one()
    assert detail == f"old_id={first['key']['id']} new_id={second['key']['id']}"
    assert first["token"] not in detail and pk.parse_key_id(first["token"]) not in detail


async def test_revoke(client, db, business_user, starter_user):
    auth = await _session(client, business_user)
    item = (await _create(client, auth)).json()
    key_id, token = item["key"]["id"], item["token"]
    # Another account on a plan with API access: it must not reach this key.
    await db.execute(update(User).where(User.id == starter_user.id).values(plan="business"))
    await db.commit()
    other = await _session(client, starter_user)
    assert (await client.delete(f"{_URL}/{key_id}", headers=other)).status_code == 404
    r = await client.post(f"{_URL}/{key_id}/rotate", json={"current_password": _PW}, headers=other)
    assert r.status_code == 404
    assert await pk.authenticate(db, token) is not None
    assert (await client.delete(f"{_URL}/not-a-uuid", headers=auth)).status_code == 422
    assert (await client.delete(f"{_URL}/{uuid.uuid4()}", headers=auth)).status_code == 404
    r = await client.delete(f"{_URL}/{key_id}", headers=auth)
    assert r.status_code == 204 and r.headers["cache-control"] == "no-store"
    assert await pk.authenticate(db, token) is None
    assert (await client.delete(f"{_URL}/{key_id}", headers=auth)).status_code == 404
    await _audit_settled()
    feed = {e["event"] for e in (await client.get("/auth/security-events", headers=auth)).json()}
    assert "api_key_revoked" in feed


async def test_keys_show_superseded_after_signing_out_everywhere(client, business_user):
    auth = await _session(client, business_user)
    item = (await _create(client, auth)).json()["key"]
    assert (await client.post("/auth/logout-all", headers=auth)).status_code == 204
    fresh = await _session(client, business_user)
    [listed] = (await client.get(_URL, headers=fresh)).json()["data"]
    assert (listed["id"], listed["status"]) == (item["id"], "superseded")
    # A superseded key can still be revoked (tidy-up), but not rotated back to life.
    assert (await client.post(f"{_URL}/{item['id']}/rotate", json={"current_password": _PW},
                              headers=fresh)).status_code == 404
    assert (await client.delete(f"{_URL}/{item['id']}", headers=fresh)).status_code == 204


async def test_pages_cover_every_key_once(client, business_user):
    auth = await _session(client, business_user)
    made = {(await _create(client, auth, name=f"k{i}")).json()["key"]["id"] for i in range(5)}
    seen, cursor, pages = [], None, 0
    while True:
        params = {"limit": 2} | ({"cursor": cursor} if cursor else {})
        page = (await client.get(_URL, params=params, headers=auth)).json()
        seen += [k["id"] for k in page["data"]]
        pages += 1
        if not page["has_more"]:
            assert page["next_cursor"] is None
            break
        cursor = page["next_cursor"]
    assert pages == 3 and len(seen) == 5 and set(seen) == made
    first = (await client.get(_URL, params={"limit": 2}, headers=auth)).json()["next_cursor"]
    # Garbage, a valid encoding of the wrong shape, too long, empty, and a real cursor
    # in a non-canonical form (padding this API never sends).
    for bad in ("not-base64!", "Zm9vfGJhcg", "x" * 201, "", first + "="):
        assert (await client.get(_URL, params={"cursor": bad}, headers=auth)).status_code == 422
    assert (await client.get(_URL, params={"limit": 101}, headers=auth)).status_code == 422


async def test_under_the_legal_gate_keys_can_be_seen_and_revoked_not_issued(
        client, db, business_user, monkeypatch):
    auth = await _session(client, business_user)
    item = (await _create(client, auth)).json()["key"]
    monkeypatch.setattr(settings, "LEGAL_REACCEPT_ENFORCED", True)
    r = await _create(client, auth)
    assert (r.status_code, r.json()["detail"]) == (403, "legal_acceptance_required")
    r = await client.post(f"{_URL}/{item['id']}/rotate", json={"current_password": _PW},
                          headers=auth)
    assert r.status_code == 403
    assert (await client.get(_URL, headers=auth)).status_code == 200
    assert (await client.delete(f"{_URL}/{item['id']}", headers=auth)).status_code == 204


async def test_keys_created_in_the_same_instant_page_by_id(client, db, business_user):
    from sqlalchemy import text
    auth = await _session(client, business_user)
    for i in range(3):
        await pk.mint_key(db, business_user.id, name=f"k{i}", scopes=["leads:read"],
                          session_generation=0)
    await db.commit()
    # api_keys_guard freezes created_at; skip triggers for this one setup write.
    await db.execute(text("SET LOCAL session_replication_role = replica"))
    await db.execute(text("UPDATE api_keys SET created_at = '2026-01-01T00:00:00Z' "
                          "WHERE user_id = :u"), {"u": business_user.id})
    await db.commit()
    seen, cursor = [], None
    for _ in range(4):
        params = {"limit": 1} | ({"cursor": cursor} if cursor else {})
        page = (await client.get(_URL, params=params, headers=auth)).json()
        seen += [k["id"] for k in page["data"]]
        cursor = page["next_cursor"]
        if not page["has_more"]:
            break
    assert len(seen) == 3 and len(set(seen)) == 3 and seen == sorted(seen, reverse=True)
