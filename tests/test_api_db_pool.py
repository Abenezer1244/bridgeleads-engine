"""D4: the API's database connections per process can be bounded.

``api_pool_args`` (src/db/session.py) is what the production API engine is built
with. Each test builds a real engine from it against the test database, tagged with
its own application_name so the server's own view (pg_stat_activity) can be counted.
"""
import asyncio
import time
import uuid

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

import src.api.readiness as readiness
import src.db.session as db_session
from src.api.middleware.database_unavailable import DatabaseUnavailableMiddleware
from src.config import settings
from src.db.session import api_pool_args

_WAIT_S = 0.5


def _engine(n: int, tag: str):
    return create_async_engine(
        settings.DATABASE_URL, **api_pool_args(n, _WAIT_S),
        connect_args={"statement_cache_size": 0, "server_settings": {"application_name": tag}})


@pytest.fixture
async def capped():
    tag = f"d4_{uuid.uuid4().hex[:10]}"
    engine = _engine(2, tag)
    yield engine, tag
    await engine.dispose()


async def _server_connections(tag: str) -> int:
    probe = create_async_engine(settings.DATABASE_URL, poolclass=NullPool)
    try:
        async with probe.connect() as c:
            return (await c.execute(text(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = :t"), {"t": tag})).scalar_one()
    finally:
        await probe.dispose()


def _app(engine) -> FastAPI:
    app = FastAPI()
    app.add_middleware(DatabaseUnavailableMiddleware)

    @app.get("/q")
    async def q():
        async with engine.connect() as c:
            await c.execute(text("SELECT 1"))
        return {"ok": True}

    return app


def test_zero_keeps_the_unbounded_engine():
    assert api_pool_args(0, 5) == {"poolclass": NullPool}


async def test_past_the_cap_a_request_waits_then_gets_503(capped):
    engine, _ = capped
    client = AsyncClient(transport=ASGITransport(app=_app(engine)), base_url="http://t")
    first, second = await engine.connect(), await engine.connect()
    try:
        for c in (first, second):
            await c.execute(text("SELECT 1"))
        started = time.perf_counter()
        refused = await client.get("/q")
        waited = time.perf_counter() - started
        assert refused.status_code == 503
        assert refused.headers["retry-after"] and refused.headers["cache-control"] == "no-store"
        assert _WAIT_S <= waited < _WAIT_S + 2
        await first.close()
        assert (await client.get("/q")).status_code == 200
    finally:
        await first.close()
        await second.close()
        await client.aclose()


async def test_a_burst_never_opens_more_than_the_cap():
    tag = f"d4_{uuid.uuid4().hex[:10]}"
    # A long enough wait that all 20 get served, two at a time.
    wide = create_async_engine(
        settings.DATABASE_URL, **api_pool_args(2, 10.0),
        connect_args={"statement_cache_size": 0, "server_settings": {"application_name": tag}})
    peak = 0

    async def one():
        nonlocal peak
        async with wide.connect() as c:
            peak = max(peak, wide.pool.checkedout())
            await c.execute(text("SELECT pg_sleep(0.02)"))

    try:
        await asyncio.gather(*(one() for _ in range(20)))
        assert peak <= 2
        assert await _server_connections(tag) <= 2
    finally:
        await wide.dispose()


async def test_a_cancelled_waiter_leaks_no_slot(capped):
    engine, _ = capped
    held = [await engine.connect(), await engine.connect()]
    async def take():
        return await engine.connect()

    try:
        waiter = asyncio.create_task(take())
        await asyncio.sleep(0.1)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
    finally:
        for c in held:
            await c.close()
    assert engine.pool.checkedout() == 0
    again = [await asyncio.wait_for(engine.connect(), 1), await asyncio.wait_for(engine.connect(), 1)]
    for c in again:
        await c.close()


async def test_a_connection_killed_by_the_server_is_replaced(capped):
    engine, tag = capped
    async with engine.connect() as c:
        pid = (await c.execute(text("SELECT pg_backend_pid()"))).scalar_one()
    killer = create_async_engine(settings.DATABASE_URL, poolclass=NullPool)
    try:
        async with killer.connect() as k:
            assert (await k.execute(text("SELECT pg_terminate_backend(:p)"), {"p": pid})).scalar_one()
    finally:
        await killer.dispose()
    async with engine.connect() as c:  # pre_ping notices and reconnects
        assert (await c.execute(text("SELECT 1"))).scalar_one() == 1
    assert await _server_connections(tag) <= 2


async def test_a_full_request_pool_does_not_fail_readiness(capped, monkeypatch):
    engine, _ = capped
    monkeypatch.setattr(db_session, "async_engine", engine)
    monkeypatch.setattr(readiness, "_cached", None)
    held = [await engine.connect(), await engine.connect()]
    try:
        assert (await readiness.database_ready())[0] is True
    finally:
        for c in held:
            await c.close()
