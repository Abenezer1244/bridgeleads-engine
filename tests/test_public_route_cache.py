"""R1b (2026-12-12): /scrapers/sample and the public /scrapers/connectors view read the
database at most once a minute per process; the admin include_all view is never cached."""
import asyncio

import pytest
from fastapi import HTTPException
from sqlalchemy import event

from src.api.routes import scrapers
from src.db import session as dbs


@pytest.fixture
def sql_count():
    seen: list[str] = []

    def count(conn, cursor, statement, *a):
        seen.append(statement)
    engine = dbs.async_engine.sync_engine
    event.listen(engine, "before_cursor_execute", count)
    yield seen
    event.remove(engine, "before_cursor_execute", count)


@pytest.mark.parametrize("path", ["/scrapers/sample", "/scrapers/connectors"])
async def test_a_repeat_is_served_without_the_database(client, sql_count, path):
    first = await client.get(path)
    assert first.status_code == 200
    sql_count.clear()
    for _ in range(5):
        again = await client.get(path)
        assert again.status_code == 200 and again.json() == first.json()
    assert sql_count == []


async def test_simultaneous_callers_share_one_load():
    loads = 0

    async def load():
        nonlocal loads
        loads += 1
        await asyncio.sleep(0.05)
        return "v"
    assert await asyncio.gather(*(scrapers._cached_public("t1", load) for _ in range(20))) \
        == ["v"] * 20
    assert loads == 1


async def test_a_failed_refresh_serves_the_last_good_value(monkeypatch):
    assert await scrapers._cached_public("t2", lambda: _value("old")) == "old"
    scrapers._public_cache["t2"] = (0.0, "old")  # expired

    async def broken():
        raise RuntimeError("database down")
    assert await scrapers._cached_public("t2", broken) == "old"


async def test_with_nothing_cached_a_failure_pauses_retries():
    calls = 0

    async def broken():
        nonlocal calls
        calls += 1
        raise RuntimeError("database down")
    with pytest.raises(RuntimeError):
        await scrapers._cached_public("t3", broken)
    for _ in range(3):
        with pytest.raises(HTTPException) as exc:
            await scrapers._cached_public("t3", broken)
        assert exc.value.status_code == 503 and exc.value.headers["Retry-After"] == "10"
    assert calls == 1


async def test_the_admin_view_is_never_served_from_the_public_cache(client, starter_token):
    assert (await client.get("/scrapers/connectors")).status_code == 200
    resp = await client.get("/scrapers/connectors", params={"include_all": "true"},
                            headers={"Authorization": f"Bearer {starter_token}"})
    assert resp.status_code in (403, 404)  # not an admin: refused, not the cached list


async def _value(v):
    return v


@pytest.mark.parametrize("cached", [False, True])
async def test_the_pause_starts_when_a_slow_load_fails(monkeypatch, cached):
    monkeypatch.setattr(scrapers, "_PUBLIC_RETRY_S", 0.1)
    if cached:
        scrapers._public_cache["t4"] = (0.0, "old")
    calls = 0

    async def slow_failure():
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.2)  # longer than the pause
        raise RuntimeError("database down")

    async def one():
        try:
            return await scrapers._cached_public("t4", slow_failure)
        except (RuntimeError, HTTPException):
            return None
    await asyncio.gather(*(one() for _ in range(5)))
    assert calls == 1
