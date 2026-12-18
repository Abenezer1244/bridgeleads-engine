"""API_DB_LOCK_TIMEOUT_MS: an API statement stops waiting for a lock, and the request
answers a retryable 503 instead of holding its connection for as long as the lock lasts.

Found by the failure test (docs/loadtest/FAILURES.md): with the per-process pool on, one
session holding a table lock made every request on that table wait forever on its pool
slot, and 93 of 123 unrelated reads then failed. Real Postgres throughout: each test
holds a real lock on a table of its own from a separate connection.
"""
import asyncio
import struct
import time
import uuid

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError
from sqlalchemy import make_url, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from src.api.errors import is_database_lock_contention, is_database_unavailable
from src.api.middleware.database_unavailable import DatabaseUnavailableMiddleware
from src.config import settings
from src.config.settings import Settings
from src.db.session import _pg_ms, api_pool_args, install_lock_timeout

_BOUND_MS = 300
# Without the bound, a waiter on a held lock never returns, and cancelling it from the
# client hangs too: this server-side limit makes such a regression fail in 5 s instead.
_GUARD = "SET LOCAL statement_timeout = '5s'"


def _engine(pool: int = 0, bound_ms: int = _BOUND_MS):
    engine = create_async_engine(
        settings.DATABASE_URL, **api_pool_args(pool, 2.0),
        connect_args={"statement_cache_size": 0})
    install_lock_timeout(engine, bound_ms)
    return engine


async def _show(conn) -> str:
    return (await conn.execute(text("SHOW lock_timeout"))).scalar_one()


@pytest.fixture
async def probe_table():
    """A table of this test's own, so holding a lock on it blocks nothing else."""
    name = f"lock_probe_{uuid.uuid4().hex[:10]}"
    admin = create_async_engine(settings.DATABASE_URL, poolclass=NullPool)
    async with admin.begin() as c:
        await c.execute(text(f"CREATE TABLE {name} (id int PRIMARY KEY)"))
        await c.execute(text(f"INSERT INTO {name} VALUES (1)"))
    yield name, admin
    async with admin.begin() as c:
        await c.execute(text(f"DROP TABLE IF EXISTS {name}"))
    await admin.dispose()


def test_postgres_ms_display_is_read_back():
    assert [_pg_ms(v) for v in ("0", "300ms", "2s", "2500ms", "1min", "1h")] == [
        0, 300, 2000, 2500, 60_000, 3_600_000]
    assert _pg_ms("") == -1


async def test_every_new_connection_takes_the_bound():
    engine = _engine()  # NullPool: a new physical connection per checkout
    try:
        for _ in range(2):
            async with engine.connect() as c:
                assert _pg_ms(await _show(c)) == _BOUND_MS
    finally:
        await engine.dispose()


async def test_the_bound_survives_rollback_and_pool_reuse():
    engine = _engine(pool=1)
    try:
        async with engine.connect() as c:
            pid = (await c.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            await c.execute(text("SET LOCAL lock_timeout = '5s'"))
            await c.rollback()
            assert _pg_ms(await _show(c)) == _BOUND_MS
        async with engine.connect() as c:  # the same pooled connection, reused
            assert (await c.execute(text("SELECT pg_backend_pid()"))).scalar_one() == pid
            assert _pg_ms(await _show(c)) == _BOUND_MS
    finally:
        await engine.dispose()


async def test_zero_leaves_the_connection_as_it_was():
    # A non-zero baseline (a startup parameter, as a role or database setting would
    # give) proves 0 touches nothing, rather than resetting to 0.
    baseline = {"statement_cache_size": 0, "server_settings": {"lock_timeout": "7s"}}
    plain = create_async_engine(settings.DATABASE_URL, poolclass=NullPool, connect_args=baseline)
    off = create_async_engine(settings.DATABASE_URL, poolclass=NullPool, connect_args=baseline)
    install_lock_timeout(off, 0)
    try:
        async with plain.connect() as a, off.connect() as b:
            assert _pg_ms(await _show(a)) == _pg_ms(await _show(b)) == 7000
    finally:
        await plain.dispose()
        await off.dispose()


async def _relay_holding_the_setup_query(release_after_s: float):
    """A TCP relay to the test Postgres that passes everything through except the
    lock_timeout setup query, which it holds: a pooler that accepted the connection and
    then stalled. (SQLAlchemy's own connect-time queries run before it and pass.) It lets
    the query through after ``release_after_s``, so a missing timeout makes the test
    fail (the connect succeeds late) instead of hanging it."""
    db = make_url(settings.DATABASE_URL)
    setup_seen = asyncio.Event()

    async def handle(c_reader, c_writer):
        s_reader, s_writer = await asyncio.open_connection(db.host, db.port)

        async def server_to_client():
            while data := await s_reader.read(65536):
                c_writer.write(data)
                await c_writer.drain()

        async def client_to_server():
            head = await c_reader.readexactly(4)  # startup message: length, no type byte
            s_writer.write(head + await c_reader.readexactly(struct.unpack("!I", head)[0] - 4))
            held = False
            while True:
                kind = await c_reader.readexactly(1)
                size = await c_reader.readexactly(4)
                body = await c_reader.readexactly(struct.unpack("!I", size)[0] - 4)
                if kind in (b"P", b"Q") and b"lock_timeout" in body and not held:
                    held = True
                    setup_seen.set()
                    await asyncio.sleep(release_after_s)
                s_writer.write(kind + size + body)
                await s_writer.drain()

        tasks = [asyncio.create_task(server_to_client()), asyncio.create_task(client_to_server())]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            pass
        finally:
            for t in tasks:
                t.cancel()
            for w in (c_writer, s_writer):
                w.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    url = db.set(host="127.0.0.1", port=server.sockets[0].getsockname()[1])
    return server, url.render_as_string(hide_password=False), setup_seen


async def test_a_stalled_setup_query_fails_the_checkout_in_time():
    server, url, setup_seen = await _relay_holding_the_setup_query(release_after_s=6)
    # ssl off so the relay can read message types (the local server allows it).
    engine = create_async_engine(url, poolclass=NullPool,
                                 connect_args={"statement_cache_size": 0, "ssl": False})
    install_lock_timeout(engine, _BOUND_MS, init_timeout_s=0.5)
    try:
        started = time.monotonic()
        with pytest.raises(Exception) as caught:
            async with engine.connect():
                pass
        assert setup_seen.is_set(), "checkout failed before the setup query"
        assert time.monotonic() - started < 3
        # An unanswered connection is an outage (503, Retry-After 30), not a 500.
        assert is_database_unavailable(caught.value)
    finally:
        await engine.dispose()
        server.close()


async def test_a_held_lock_answers_a_fast_503_and_frees_the_pool_slot(probe_table):
    name, admin = probe_table
    engine = _engine(pool=1)  # one slot: a request stuck on the lock would starve /ok
    app = FastAPI()
    app.add_middleware(DatabaseUnavailableMiddleware)

    @app.get("/locked")
    async def locked():
        async with engine.connect() as c:
            await c.execute(text(_GUARD))
            await c.execute(text(f"SELECT id FROM {name}"))
        return {"ok": True}

    @app.get("/ok")
    async def ok():
        async with engine.connect() as c:
            await c.execute(text("SELECT 1"))
        return {"ok": True}

    transport = ASGITransport(app=app, raise_app_exceptions=False)
    try:
        async with admin.connect() as holder, AsyncClient(transport=transport, base_url="http://t") as client:
            await holder.execute(text(f"LOCK TABLE {name} IN ACCESS EXCLUSIVE MODE"))

            started = time.monotonic()
            r = await client.get("/locked")
            elapsed = time.monotonic() - started
            assert r.status_code == 503
            assert r.headers["retry-after"] == "3"
            assert r.headers["cache-control"] == "no-store"
            assert r.json()["detail"] == "Service temporarily unavailable" and r.json()["ref"]
            assert elapsed < 1.5, elapsed

            # The waiter is gone while the lock is still held: only the holder's lock remains.
            waiting = (await holder.execute(text(
                "SELECT count(*) FROM pg_locks WHERE relation = CAST(:t AS regclass) AND NOT granted"),
                {"t": name})).scalar_one()
            assert waiting == 0
            # The single pool slot came back: an unrelated request is served at once.
            assert (await client.get("/ok")).status_code == 200

            await holder.rollback()  # lock released
            assert (await client.get("/locked")).status_code == 200
    finally:
        await engine.dispose()


async def _raise_from(engine, sql: str, setup: str | None = None) -> DBAPIError:
    async with engine.connect() as c:
        if setup:
            await c.execute(text(setup))
        with pytest.raises(DBAPIError) as caught:
            await c.execute(text(sql))
        return caught.value


async def test_a_lock_wait_timeout_is_contention_not_an_outage(probe_table):
    name, admin = probe_table
    engine = _engine()
    try:
        async with admin.connect() as holder:
            await holder.execute(text(f"LOCK TABLE {name} IN ACCESS EXCLUSIVE MODE"))
            exc = await _raise_from(engine, f"SELECT id FROM {name}", setup=_GUARD)
            assert is_database_lock_contention(exc)
            assert not is_database_unavailable(exc)
            await holder.rollback()
    finally:
        await engine.dispose()


class _DriverError(Exception):
    def __init__(self, sqlstate: str):
        super().__init__(sqlstate)
        self.sqlstate = sqlstate


@pytest.mark.parametrize(("sqlstate", "contention"), [("55P03", True), ("57014", False)])
def test_a_wrapper_that_kept_only_the_sqlstate_is_classified(sqlstate, contention):
    wrapped = DBAPIError("SELECT 1", {}, _DriverError(sqlstate))
    assert is_database_lock_contention(wrapped) is contention


async def test_a_slow_query_is_not_lock_contention():
    engine = _engine()
    try:
        exc = await _raise_from(engine, "SELECT pg_sleep(1)", setup="SET statement_timeout = 50")
        assert not is_database_lock_contention(exc)
    finally:
        await engine.dispose()


@pytest.mark.parametrize("value", [-1, 5000, 6000])
def test_the_bound_must_be_off_or_below_the_pool_wait(value):
    with pytest.raises(ValidationError):
        Settings(API_DB_LOCK_TIMEOUT_MS=value, API_DB_CONNECT_WAIT_S=5)


def test_a_bound_below_the_pool_wait_is_accepted():
    assert Settings(API_DB_LOCK_TIMEOUT_MS=2000, API_DB_CONNECT_WAIT_S=5).API_DB_LOCK_TIMEOUT_MS == 2000
    assert Settings(API_DB_LOCK_TIMEOUT_MS=0).API_DB_LOCK_TIMEOUT_MS == 0


@pytest.mark.asyncio
async def test_a_download_waiting_on_the_results_table_is_a_retryable_503(
    client, db, api_lock_timeout
):
    """The CSV query inside the download's broad `except -> 500`: contention there
    reaches the middleware's 503 instead of reading as a server error."""
    from src.db import session as dbs
    from tests.test_audit3_download_and_limits import _bearer, _session_with_a_done_run

    session, _, job_id = await _session_with_a_done_run(client, db)
    headers = _bearer(session["access_token"])
    await api_lock_timeout(_BOUND_MS)

    async with dbs.AsyncSessionLocal() as holder:
        await holder.execute(text("LOCK TABLE results IN ACCESS EXCLUSIVE MODE"))

        async def _release():  # watchdog: an unbounded wait fails on 200, never hangs
            await asyncio.sleep(6)
            await holder.rollback()

        watchdog = asyncio.create_task(_release())
        started = time.monotonic()
        dl = await client.get(f"/jobs/{job_id}/download", headers=headers)
        elapsed = time.monotonic() - started
        watchdog.cancel()
        await holder.rollback()

    assert dl.status_code == 503, dl.text
    assert dl.headers["retry-after"] == "3"
    assert dl.headers["cache-control"] == "no-store"
    assert "ref" in dl.json()
    assert elapsed < 3, elapsed

    ok = await client.get(f"/jobs/{job_id}/download", headers=headers)
    assert ok.status_code == 200 and "S307 OWNER" in ok.text
