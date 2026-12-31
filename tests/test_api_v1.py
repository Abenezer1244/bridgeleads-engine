"""The /api/v1 skeleton (P2c): switch, envelope, request id, key auth, limits, /me.

Real Postgres and Redis. The probe routes below are added to the v1 app for the length
of a test only: P2c ships /me alone, and a scoped route with a typed parameter and a
route that fails are needed to prove the scope check, the 422 and the 500 contracts.
"""

from __future__ import annotations

import asyncio
import re
import sys
import time
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

import main
import pytest
import pytest_asyncio
import redis.asyncio as aioredis
from fastapi import BackgroundTasks, Depends, HTTPException
from httpx import ASGITransport, AsyncClient
from pydantic import BaseModel, field_validator
from sqlalchemy import event, select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

import src.api.middleware.rate_limit  # noqa: F401  (registers the module)
import src.db.session as db_session
from src.api import public_keys as pk
from src.api.auth import create_secure_token, generate_api_key
from src.api.v1.app import app as v1_app
from src.api.v1.auth import Db, require_api_key
from src.config import settings
from src.db.models import ApiKey, User
from src.db.session import get_db

pytestmark = pytest.mark.asyncio

rl = sys.modules["src.api.middleware.rate_limit"]  # the package re-exports the function
_RID = re.compile(r"[0-9a-f]{12}")


@pytest.fixture
def enabled(monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", True)


@pytest.fixture
def disabled(monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", False)


@contextmanager
def count_sql():
    """Every statement the app's engine runs inside the block."""
    seen: list[str] = []
    engine = db_session.async_engine.sync_engine

    def _on(conn, cursor, statement, *args):
        seen.append(statement)

    event.listen(engine, "before_cursor_execute", _on)
    try:
        yield seen
    finally:
        event.remove(engine, "before_cursor_execute", _on)


class _Body(BaseModel):
    name: str

    @field_validator("name")
    @classmethod
    def _quotes_the_value(cls, v: str) -> str:
        raise ValueError(f"no names like {v}")


@pytest.fixture
def probes():
    """Test-only routes on the v1 app, removed afterwards."""

    async def scoped(n: int, auth=Depends(require_api_key("leads:read"))):
        return {"n": n, "user": auth.user.id}

    async def write(auth=Depends(require_api_key("scrapers:write"))):
        return {"ok": True}

    async def boom():
        raise ValueError("an ordinary bug")

    async def tenant(db: Db, auth=Depends(require_api_key("leads:read"))):
        return {"guc": (await db.execute(text(
            "SELECT current_setting('app.current_user_id', true)"))).scalar_one()}

    async def leaky_5xx():
        raise HTTPException(503, detail="postgres://admin:hunter2@db.internal")

    async def echo(body: _Body):
        return body

    async def late(tasks: BackgroundTasks):
        def fail():
            raise ValueError("late failure")
        tasks.add_task(fail)
        return {"ok": True}

    before, schema = list(v1_app.router.routes), v1_app.openapi_schema
    try:
        v1_app.add_api_route("/_probe/scoped", scoped)
        v1_app.add_api_route("/_probe/write", write)
        v1_app.add_api_route("/_probe/boom", boom)
        v1_app.add_api_route("/_probe/tenant", tenant)
        v1_app.add_api_route("/_probe/leaky", leaky_5xx)
        v1_app.add_api_route("/_probe/echo", echo, methods=["POST"])
        v1_app.add_api_route("/_probe/late", late)
        v1_app.openapi_schema = None
        yield
    finally:
        v1_app.router.routes[:] = before
        v1_app.openapi_schema = schema


async def _key(db, user, scopes=("leads:read",), **kw) -> str:
    _, token = await pk.mint_key(db, user.id, name="ci", scopes=list(scopes),
                                 session_generation=int(user.credential_generation or 0), **kw)
    await db.commit()
    return token


def _bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _err(r, status: int, code: str) -> dict:
    assert r.status_code == status, r.text
    body = r.json()
    assert set(body) == {"error"}, body
    err = body["error"]
    assert err["code"] == code, err
    assert _RID.fullmatch(err["request_id"]) and r.headers["x-request-id"] == err["request_id"]
    assert r.headers["cache-control"] == "no-store"
    return err


# ── the switch ─────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("method,path", [
    ("GET", "/api/v1/me"), ("POST", "/api/v1/me"), ("GET", "/api/v1/me/"),
    ("GET", "/api/v1"), ("GET", "/api/v1/"), ("GET", "/api/v1/nope"), ("DELETE", "/api/v1/x"),
    ("OPTIONS", "/api/v1/me"), ("GET", "/api/v1/%0A"), ("GET", "/api/v1/me%0Ax"),
])
async def test_switched_off_every_path_is_a_404_before_auth(client, db, business_user, disabled,
                                                             method, path):
    token = await _key(db, business_user)
    with count_sql() as sql:
        r = await client.request(method, path, headers={
            **_bearer(token), "Origin": "https://app.bridgeleads.io",
            "Access-Control-Request-Method": "GET", "X-BL-BFF-Secret": "forged"})
    assert sql == [], "a switched-off API ran SQL"
    err = _err(r, 404, "not_found")
    assert err["type"] == "not_found_error"
    assert "access-control-allow-origin" not in r.headers
    last_used = (await db.execute(select(ApiKey.last_used_at).where(
        ApiKey.user_id == business_user.id))).scalar_one()
    assert last_used is None, "a switched-off API authenticated a key"


# ── routing, headers, envelope ────────────────────────────────────────────────

async def test_routing_answers_in_the_envelope_with_no_redirects(client, enabled):
    for path in ("/api/v1", "/api/v1/", "/api/v1/nope", "/api/v1/me/", "/api/v1/%0A",
                 "/api/v1/me%0Ax", "/api/v1/%0D%0Ame"):
        assert _err(await client.get(path), 404, "not_found")["message"] == "Not found."
    err = _err(await client.post("/api/v1/me"), 405, "method_not_allowed")
    assert err["type"] == "invalid_request_error"
    assert (await client.post("/api/v1/me")).headers["allow"] == "GET"


async def test_request_id_is_fresh_and_never_the_clients(client, db, business_user, enabled):
    token = await _key(db, business_user)
    ids = set()
    for _ in range(3):
        r = await client.get("/api/v1/me", headers={**_bearer(token), "X-Request-Id": "evil\nid"})
        assert r.status_code == 200 and r.headers["cache-control"] == "no-store"
        assert _RID.fullmatch(r.headers["x-request-id"])
        ids.add(r.headers["x-request-id"])
    assert len(ids) == 3


async def test_no_cors_on_the_public_api_but_the_dashboard_keeps_it(client, enabled):
    origin = "https://app.bridgeleads.io"
    pre = {"Origin": origin, "Access-Control-Request-Method": "GET"}
    r = await client.options("/api/v1/me", headers=pre)
    assert "access-control-allow-origin" not in r.headers
    _err(r, 405, "method_not_allowed")
    dash = await client.options("/auth/me", headers=pre)
    assert dash.headers["access-control-allow-origin"] == origin


# ── authentication ────────────────────────────────────────────────────────────

async def test_only_a_live_scoped_key_gets_in(client, db, business_user, enabled):
    err = _err(await client.get("/api/v1/me"), 401, "missing_api_key")
    assert err["type"] == "authentication_error"
    assert (await client.get("/api/v1/me")).headers["www-authenticate"] == "Bearer"
    _err(await client.get("/api/v1/me", headers={"Authorization": "Basic abc"}),
         401, "missing_api_key")

    raw, key_hash = generate_api_key()
    await db.execute(update(User).where(User.id == business_user.id).values(api_key_hash=key_hash))
    await db.commit()
    token = await _key(db, business_user)
    wrong_secret = token[:-4] + ("aaaa" if not token.endswith("aaaa") else "bbbb")
    for bad in (create_secure_token(business_user.id), raw, "blk_live_junk", wrong_secret):
        _err(await client.get("/api/v1/me", headers=_bearer(bad)), 401, "invalid_api_key")
    assert (await client.get("/api/v1/me", headers=_bearer(token))).status_code == 200
    # ...and that key never opens a dashboard route.
    assert (await client.get("/auth/me", headers=_bearer(token))).status_code == 401


@pytest.mark.parametrize("how", ["revoked", "expired", "superseded", "inactive", "deleting"])
async def test_dead_keys_and_owners_are_refused(client, db, business_user, enabled, how,
                                                 monkeypatch):
    token = await _key(db, business_user)
    if how == "revoked":
        await db.execute(update(ApiKey).values(revoked_at=datetime.now(UTC)))
    elif how == "expired":
        await db.execute(text("SET LOCAL session_replication_role = replica"))
        await db.execute(update(ApiKey).values(expires_at=datetime.now(UTC) - timedelta(seconds=1)))
    elif how == "superseded":
        await db.execute(update(User).where(User.id == business_user.id)
                         .values(credential_generation=User.credential_generation + 1))
    elif how == "inactive":
        await db.execute(update(User).where(User.id == business_user.id).values(is_active=False))
    else:  # through the real route: deletion_state changes only through its functions
        monkeypatch.setattr(settings, "ACCOUNT_DELETION_ENABLED", True)
        login = await client.post("/auth/login", json={"email": business_user.email,
                                                       "password": "TestPass123!"})
        r = await client.post("/auth/account/delete", headers=_bearer(login.json()["access_token"]),
                              json={"current_password": "TestPass123!",
                                    "confirm_email": business_user.email})
        assert r.status_code == 200, r.text
    await db.commit()
    _err(await client.get("/api/v1/me", headers=_bearer(token)), 401, "invalid_api_key")


async def test_plan_scope_and_legal_refusals_have_stable_codes(client, db, business_user,
                                                               enabled, probes, monkeypatch):
    token = await _key(db, business_user, scopes=("usage:read",))
    err = _err(await client.get("/api/v1/_probe/scoped?n=1", headers=_bearer(token)),
               403, "insufficient_scope")
    assert err["type"] == "permission_error" and "leads:read" in err["message"]
    assert (await client.get("/api/v1/me", headers=_bearer(token))).status_code == 200

    monkeypatch.setattr(settings, "LEGAL_REACCEPT_ENFORCED", True)
    _err(await client.get("/api/v1/me", headers=_bearer(token)), 403, "legal_acceptance_required")
    monkeypatch.setattr(settings, "LEGAL_REACCEPT_ENFORCED", False)

    monkeypatch.setattr(settings, "PUBLIC_API_ALLOWED_ACCOUNTS", "0b0f1c1e-0000-4000-8000-000000000001")
    err = _err(await client.get("/api/v1/me", headers=_bearer(token)), 403, "plan_required")
    assert err["message"] == "The public API is not enabled for this account."
    monkeypatch.setattr(settings, "PUBLIC_API_ALLOWED_ACCOUNTS", business_user.id)
    assert (await client.get("/api/v1/me", headers=_bearer(token))).status_code == 200

    past = datetime.now(UTC) - timedelta(minutes=1)
    for stopped in ({"entitlement_ends_at": past},  # cancelled, and the downgrade not written yet
                    {"entitlement_ends_at": None, "subscription_status": "unpaid"},
                    {"subscription_status": None, "plan": "pro"}):
        await db.execute(update(User).where(User.id == business_user.id).values(**stopped))
        await db.commit()
        _err(await client.get("/api/v1/me", headers=_bearer(token)), 403, "plan_required")


@pytest.mark.parametrize("chunked", [False, True])
async def test_a_body_over_the_cap_is_refused_before_anything_reads_it(client, enabled, chunked):
    async def pieces():
        for _ in range(9):
            yield b"x" * 8192

    body = pieces() if chunked else b"x" * (64 * 1024 + 1)
    _err(await client.post("/api/v1/scrapers", content=body), 400, "bad_request")  # no key: not a 401
    # At the cap it is read, and then refused for what it is.
    assert (await client.post("/api/v1/scrapers", content=b"x" * (64 * 1024))).status_code in (400, 401, 422)


async def test_a_422_names_fields_but_never_echoes_values(client, db, business_user,
                                                          enabled, probes):
    token = await _key(db, business_user)
    r = await client.get("/api/v1/_probe/scoped?n=Sentinel-7f3a", headers=_bearer(token))
    err = _err(r, 422, "invalid_request")
    assert "Sentinel" not in r.text
    assert err["details"] == [{"loc": ["query", "n"], "type": "int_parsing",
                               "message": "Must be an integer."}]
    ok = await client.get("/api/v1/_probe/scoped?n=3", headers=_bearer(token))
    assert ok.json() == {"n": 3, "user": business_user.id}


# ── rate limits ───────────────────────────────────────────────────────────────

async def test_per_ip_budget_refuses_before_any_lookup(client, db, business_user, enabled,
                                                       monkeypatch, redis_client):
    monkeypatch.setitem(rl._ZONES, "api_preauth_ip", (2, 60))
    token = await _key(db, business_user)
    for _ in range(2):
        _err(await client.get("/api/v1/me", headers=_bearer("blk_live_junk")),
             401, "invalid_api_key")
    with count_sql() as sql:
        r = await client.get("/api/v1/me", headers=_bearer(token))
    assert sql == [], "the per-IP refusal came after a database lookup"
    err = _err(r, 429, "rate_limited")
    assert err["type"] == "rate_limit_error" and int(r.headers["retry-after"]) >= 1
    assert (await db.execute(select(ApiKey.last_used_at).where(
        ApiKey.user_id == business_user.id))).scalar_one() is None


async def test_per_key_budgets_are_separate_and_the_account_is_shared(
        client, db, business_user, enabled, monkeypatch, redis_client):
    monkeypatch.setitem(rl._ZONES, "api_key_read", (2, 60))
    first, second = await _key(db, business_user), await _key(db, business_user)
    for _ in range(2):
        assert (await client.get("/api/v1/me", headers=_bearer(first))).status_code == 200
    _err(await client.get("/api/v1/me", headers=_bearer(first)), 429, "rate_limited")
    assert (await client.get("/api/v1/me", headers=_bearer(second))).status_code == 200
    # Admitted requests spent the owner's account budget (the 429 was refused before it).
    assert redis_client.zcard(f"rl:account:{business_user.id}") == 3


async def test_writes_refuse_while_the_limiter_is_down_reads_go_on(
        client, db, business_user, enabled, probes, monkeypatch):
    token = await _key(db, business_user, scopes=("leads:read", "scrapers:write"))
    dead = aioredis.from_url("redis://127.0.0.1:1/0", socket_connect_timeout=0.2)
    monkeypatch.setattr(rl, "_redis_client", dead)
    try:
        r = await client.get("/api/v1/_probe/write", headers=_bearer(token))
        _err(r, 503, "service_unavailable")
        assert r.headers["retry-after"] == "60"
        assert (await client.get("/api/v1/_probe/scoped?n=1",
                                 headers=_bearer(token))).status_code == 200
    finally:
        await dead.aclose()


# ── /me and the tenant ────────────────────────────────────────────────────────

async def test_me_describes_the_key_and_nothing_else(client, db, business_user, enabled):
    token = await _key(db, business_user, scopes=("usage:read", "coverage:read"))
    row = (await db.execute(select(ApiKey).where(ApiKey.user_id == business_user.id))).scalar_one()
    r = await client.get("/api/v1/me", headers=_bearer(token))
    assert r.status_code == 200
    assert r.json() == {
        "key": {"id": str(row.id), "name": "ci", "prefix": f"{pk.TOKEN_PREFIX}{row.key_id}",
                "scopes": ["coverage:read", "usage:read"], "expires_at": None},
        "account": {"plan": "business"},
        "rate_limits": {"key_read_per_minute": 120, "key_write_per_minute": 10,
                        "account_per_minute": 300},
    }
    for leak in (token, token.split("_", 3)[-1], row.secret_hash, business_user.email):
        assert leak not in r.text
    await db.refresh(row)
    assert row.last_used_at is not None


async def test_the_session_stays_bound_to_the_keys_owner(client, db, business_user,
                                                         starter_user, enabled, probes):
    token = await _key(db, business_user)
    r = await client.get("/api/v1/_probe/tenant", headers=_bearer(token))
    assert r.json() == {"guc": business_user.id}  # after the dependency's commit
    assert r.json()["guc"] != starter_user.id


# ── failures ──────────────────────────────────────────────────────────────────

async def test_an_unexpected_error_is_one_generic_500(enabled, probes, caplog):
    # raise_app_exceptions stays on: were the error re-raised into the dashboard app's
    # handlers it would surface here and fail the test.
    async with AsyncClient(transport=ASGITransport(app=main.app), base_url="http://t") as c:
        with caplog.at_level("ERROR"):
            r = await c.get("/api/v1/_probe/boom")
    err = _err(r, 500, "internal_error")
    assert err == {"type": "api_error", "code": "internal_error", "message": "Internal error.",
                   "request_id": err["request_id"]}
    assert "ordinary bug" not in r.text
    lines = [rec for rec in caplog.records if "ordinary bug" in str(rec.exc_info)]
    assert len(lines) == 1 and err["request_id"] in lines[0].getMessage()
    assert not [rec for rec in caplog.records if rec.name == "api.unhandled"]


@pytest_asyncio.fixture
async def unreachable_db(monkeypatch):
    engine = create_async_engine("postgresql+asyncpg://nobody:nobody@127.0.0.1:1/none_test",
                                 poolclass=NullPool, connect_args={"timeout": 2})
    sessions = async_sessionmaker(engine, expire_on_commit=False)

    async def _db():
        async with sessions() as session:
            yield session

    monkeypatch.setitem(v1_app.dependency_overrides, get_db, _db)
    yield
    await engine.dispose()


async def test_database_outage_is_a_503_with_retry_after(enabled, unreachable_db):
    async with AsyncClient(transport=ASGITransport(app=main.app), base_url="http://t") as c:
        r = await c.get("/api/v1/me", headers=_bearer("blk_live_" + "a" * 16 + "_" + "b" * 43))
    err = _err(r, 503, "service_unavailable")
    assert err["type"] == "api_error" and r.headers["retry-after"] == "30"
    assert "127.0.0.1" not in r.text and "asyncpg" not in r.text


async def test_the_dashboard_schema_has_no_public_routes():
    paths = main.app.openapi()["paths"]
    assert not [p for p in paths if p.startswith("/api/v1") or p == "/me"]
    assert set(v1_app.openapi()["paths"]) == {"/me", "/counties", "/record-types", "/usage", "/leads", "/leads/{lead_id}",
        "/scrapers", "/scrapers/{scraper_id}", "/scrapers/{scraper_id}/runs", "/runs",
        "/runs/{run_id}", "/webhook-endpoints", "/webhook-endpoints/{endpoint_id}",
        "/webhook-endpoints/{endpoint_id}/rotate-secret", "/webhook-endpoints/{endpoint_id}/deliveries",
        "/webhook-endpoints/{endpoint_id}/deliveries/{delivery_id}",
        "/webhook-endpoints/{endpoint_id}/test", "/webhook-endpoints/{endpoint_id}/verify",
        "/webhook-endpoints/{endpoint_id}/deliveries/{delivery_id}/retry"}


# ── more contracts (Codex P2c review) ─────────────────────────────────────────

async def test_a_stalled_limiter_never_holds_the_request(client, db, business_user, enabled,
                                                         probes, monkeypatch):
    """A Redis that accepts and never answers: every check gives up at its bound, reads go
    on (fail open / local fallback), writes refuse."""
    async def silent(reader, writer):
        await reader.read()  # never answers; holds the connection until the client leaves
        writer.close()

    server = await asyncio.start_server(silent, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    stalled = aioredis.from_url(f"redis://127.0.0.1:{port}/0")
    monkeypatch.setattr(rl, "_redis_client", stalled)
    token = await _key(db, business_user, scopes=("leads:read", "scrapers:write"))
    try:
        started = time.monotonic()
        async with asyncio.timeout(6):  # a lost bound fails here instead of hanging
            r = await client.get("/api/v1/_probe/scoped?n=1", headers=_bearer(token))
            assert r.status_code == 200, r.text
            r = await client.get("/api/v1/_probe/write", headers=_bearer(token))
        _err(r, 503, "service_unavailable")
        # Two requests, at most three bounded checks each (0.5 s): not a hang.
        assert time.monotonic() - started < 6
    finally:
        await stalled.aclose()
        server.close()


async def test_a_failure_after_the_response_is_reported_once(enabled, probes, caplog):
    async with AsyncClient(transport=ASGITransport(app=main.app), base_url="http://t") as c:
        with caplog.at_level("ERROR"):
            r = await c.get("/api/v1/_probe/late")
    assert r.status_code == 200 and r.json() == {"ok": True}
    reports = [rec for rec in caplog.records if "late failure" in str(rec.exc_info)]
    assert len(reports) == 1 and r.headers["x-request-id"] in reports[0].getMessage()
    assert not [rec for rec in caplog.records if rec.name == "api.unhandled"]


async def test_a_5xx_never_shows_its_detail(client, enabled, probes):
    r = await client.get("/api/v1/_probe/leaky")
    err = _err(r, 503, "service_unavailable")
    assert "hunter2" not in r.text and "postgres" not in r.text
    assert err["message"] == "Service temporarily unavailable. Retry later."


async def test_a_validator_message_never_reaches_the_client(client, enabled, probes):
    r = await client.post("/api/v1/_probe/echo", json={"name": "Sentinel-9c1d"})
    err = _err(r, 422, "invalid_request")
    assert "Sentinel" not in r.text
    assert err["details"] == [{"loc": ["body", "name"], "type": "value_error",
                               "message": "Invalid value."}]


async def test_a_forged_client_assertion_is_refused_in_the_envelope(client, enabled):
    r = await client.get("/api/v1/me", headers={"X-BL-BFF-Secret": "forged"})
    err = _err(r, 401, "unauthorized")
    assert err["message"] == "Invalid client assertion"


async def test_an_unknown_scope_is_refused_when_the_route_is_built():
    with pytest.raises(ValueError, match="unknown public API scope"):
        require_api_key("admin:everything")


async def test_switched_on_with_a_bad_pepper_the_api_refuses_to_boot(monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", True)
    monkeypatch.setattr(settings, "API_KEY_PEPPERS", "not-a-keyring")
    pk.reset_keyring_cache()
    try:
        with pytest.raises(RuntimeError, match="API_KEY_PEPPERS"):
            async with main.lifespan(main.app):
                pass
    finally:
        monkeypatch.undo()
        pk.reset_keyring_cache()


@pytest.mark.parametrize("root_path,path", [
    ("", "/api/v1/me"), ("/gateway", "/gateway/api/v1/me"), ("/gateway", "/api/v1/me"),
])
async def test_the_prefix_is_found_under_any_root_path(db, business_user, enabled,
                                                       root_path, path):
    token = await _key(db, business_user)
    transport = ASGITransport(app=main.app, root_path=root_path)
    async with AsyncClient(transport=transport, base_url="http://t") as c:
        r = await c.get(path, headers=_bearer(token))
    assert r.status_code == 200, r.text
