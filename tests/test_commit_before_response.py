"""A request's database work is committed BEFORE its response is sent.

FastAPI 0.141 ends a dependency declared with the default scope after the response has
gone out, so `get_db`'s teardown commit used to run after the client already had its
2xx: an immediate follow-up request could miss the row (seen under load: POST /scrapers
201, then POST /jobs on it 404), and a commit that failed was a success the client was
told about but that never happened. `Depends(get_db, scope="function")` ends it before
the response. The one exception is download_export, which streams its CSV from a
server-side cursor on its own session and needs that session open while it streams.

Real app, real test Postgres, no mocks: the commit failure is a real deferred constraint
trigger raising at COMMIT.
"""

import asyncio

import pytest
from fastapi.routing import APIRoute
from httpx import ASGITransport, AsyncClient
from main import app
from sqlalchemy import event, select, text
from sqlalchemy.orm import Session

from src.db import ScraperConfig, get_db
from src.db import session as db_session
from src.db.models import AuditEvent

# (path, method) of routes allowed to keep get_db open past the response. Empty, and meant
# to stay so: a response is sent after its session is closed.
_STREAMS_FROM_SESSION: set[tuple[str, str]] = set()


def _api_routes(routes) -> list[APIRoute]:
    """Every APIRoute, through FastAPI 0.141's included-router wrappers."""
    out = []
    for route in routes:
        if isinstance(route, APIRoute):
            out.append(route)
        elif hasattr(route, "original_router"):
            out += _api_routes(route.original_router.routes)
    return out


def _get_db_scopes(dependant, out: set) -> set:
    for dep in dependant.dependencies:
        if dep.call is get_db:
            out.add(dep.scope)
        _get_db_scopes(dep, out)
    return out


def test_every_route_commits_before_its_response():
    checked, late = 0, []
    for route in _api_routes(app.routes):
        scopes = _get_db_scopes(route.dependant, set())
        if not scopes:
            continue
        checked += 1
        # two scopes in one request = two sessions: auth and the handler would not share
        # one transaction
        assert len(scopes) == 1, f"{route.path} resolves get_db in two scopes: {scopes}"
        allowed = {(route.path, m) for m in route.methods} & _STREAMS_FROM_SESSION
        if scopes != {"function"} and not allowed:
            late.append(f"{sorted(route.methods)} {route.path}")
    assert checked > 50  # the walk really reached the app's routes
    assert late == [], f"routes whose commit runs after the response: {late}"


def _order_recorder(log: list):
    async def wrapped(scope, receive, send):
        async def mark(message):
            if message["type"] == "http.response.start":
                log.append(("response", message["status"]))
            await send(message)
        await app(scope, receive, mark)
    return wrapped


def _auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


async def test_a_write_is_committed_before_the_response_starts(db, scraper_config, starter_token):
    log: list = []

    def committed(session):
        log.append(("commit", None))

    event.listen(Session, "after_commit", committed)
    try:
        async with AsyncClient(transport=ASGITransport(app=_order_recorder(log)),
                               base_url="http://test") as c:
            r = await c.patch(f"/scrapers/{scraper_config.id}", headers=_auth(starter_token),
                              json={"updated_at": scraper_config.updated_at.isoformat(), "name": "renamed"})
    finally:
        event.remove(Session, "after_commit", committed)
    assert r.status_code == 200, r.text
    assert ("response", 200) in log
    assert ("commit", None) in log[:log.index(("response", 200))], log


@pytest.fixture
async def update_fails_at_commit(db):
    await db.execute(text(
        "CREATE OR REPLACE FUNCTION pg_temp_fail_at_commit() RETURNS trigger LANGUAGE plpgsql "
        "AS $$ BEGIN RAISE EXCEPTION 'refused at commit (test)'; END $$"))
    await db.execute(text(
        "CREATE CONSTRAINT TRIGGER t_fail_at_commit AFTER UPDATE ON scraper_configs "
        "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION pg_temp_fail_at_commit()"))
    await db.commit()
    try:
        yield
    finally:
        await db.execute(text("DROP TRIGGER IF EXISTS t_fail_at_commit ON scraper_configs"))
        await db.execute(text("DROP FUNCTION IF EXISTS pg_temp_fail_at_commit()"))
        await db.commit()


async def test_a_failed_commit_is_an_error_not_a_success(db, scraper_config, starter_token,
                                                         update_fails_at_commit):
    async with AsyncClient(transport=ASGITransport(app=app, raise_app_exceptions=False),
                           base_url="http://test") as c:
        r = await c.patch(f"/scrapers/{scraper_config.id}", headers=_auth(starter_token),
                          json={"updated_at": scraper_config.updated_at.isoformat(), "name": "lost"})
    assert r.status_code == 500, r.text  # the client is told; before the fix it got a 200
    async with db_session.AsyncSessionLocal() as other:  # an independent read
        name = (await other.execute(
            select(ScraperConfig.name).where(ScraperConfig.id == scraper_config.id))).scalar_one()
    assert name == scraper_config.name  # nothing half-saved


@pytest.fixture
async def account_update_fails_at_commit(db):
    await db.execute(text(
        "CREATE OR REPLACE FUNCTION pg_temp_fail_at_commit() RETURNS trigger LANGUAGE plpgsql "
        "AS $$ BEGIN RAISE EXCEPTION 'refused at commit (test)'; END $$"))
    await db.execute(text(
        "CREATE CONSTRAINT TRIGGER t_fail_at_commit AFTER UPDATE OF api_key_hash ON users "
        "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION pg_temp_fail_at_commit()"))
    await db.commit()
    try:
        yield
    finally:
        await db.execute(text("DROP TRIGGER IF EXISTS t_fail_at_commit ON users"))
        await db.execute(text("DROP FUNCTION IF EXISTS pg_temp_fail_at_commit()"))
        await db.commit()


async def _recorded(db, user_id) -> set[str]:
    from src.api.middleware import security

    await asyncio.gather(*list(security._audit_tasks))
    return set((await db.execute(
        select(AuditEvent.event).where(AuditEvent.user_id == user_id))).scalars())


@pytest.mark.parametrize("method", ["POST", "DELETE"])
async def test_a_key_change_that_failed_is_not_in_the_history(
        db, business_user, business_token, method, account_update_fails_at_commit):
    if method == "DELETE":
        await db.execute(text("ALTER TABLE users DISABLE TRIGGER t_fail_at_commit"))
        await db.execute(text("UPDATE users SET api_key_hash = 'x' WHERE id = :u"),
                         {"u": business_user.id})
        await db.execute(text("ALTER TABLE users ENABLE TRIGGER t_fail_at_commit"))
        await db.commit()
    async with AsyncClient(transport=ASGITransport(app=app, raise_app_exceptions=False),
                           base_url="http://test") as c:
        r = await c.request(method, "/auth/api-key", headers=_auth(business_token),
                            json={"current_password": "TestPass123!"} if method == "POST" else None)
    assert r.status_code == 500, r.text
    assert not await _recorded(db, business_user.id) & {"api_key_created", "api_key_revoked"}


@pytest.mark.parametrize("change", ["edit", "layout", "delete"])
async def test_a_scraper_change_that_failed_is_not_in_the_history(
        db, scraper_config, starter_user, starter_token, update_fails_at_commit, change):
    url, sent = f"/scrapers/{scraper_config.id}", {"updated_at": scraper_config.updated_at.isoformat()}
    async with AsyncClient(transport=ASGITransport(app=app, raise_app_exceptions=False),
                           base_url="http://test") as c:
        if change == "delete":
            r = await c.delete(url, headers=_auth(starter_token))
        elif change == "layout":
            r = await c.put(f"{url}/csv-layout", headers=_auth(starter_token),
                              json={"csv_layout": "legacy_v1"})
        else:
            r = await c.patch(url, headers=_auth(starter_token), json={**sent, "name": "lost"})
    assert r.status_code == 500, r.text
    assert not await _recorded(db, starter_user.id) & {"scraper_updated", "scraper_deleted"}
