"""A stalled Redis must not hang the request path (pre-launch D3).

The server below is a real TCP listener that accepts connections and stops
answering: the outage that erroring-Redis tests never exercise, because a refused
port fails at once. The clients are built by the production factories
(`_get_redis()`), pointed at the listener through settings.REDIS_URL. Each check
runs under an outer watchdog (socket timeouts are per I/O); the elapsed-time
assertion covers one stalled step, so it proves the configured socket timeout,
not a lucky fast failure, ended the wait. The connect timeout is checked on the
pool only: a dropped SYN cannot be staged reliably on a test host.
"""
from __future__ import annotations

import asyncio
import importlib
import time
import uuid

import pytest
import redis.asyncio as aioredis
from fastapi import HTTPException
from httpx import AsyncClient
from redis import exceptions as redis_exceptions
from starlette.requests import Request

from src.config import settings

# `from src.api.middleware import rate_limit` would bind the function, not the module.
rl = importlib.import_module("src.api.middleware.rate_limit")
ah = importlib.import_module("src.api.middleware.auth_hardening")

_T = settings.REDIS_REQUEST_TIMEOUT_S
_WATCHDOG_S = 4 * _T


class _StalledRedis:
    """Answers +PONG to each command until stall() is called, then reads and never replies."""

    def __init__(self) -> None:
        self.stalled = False
        self._server: asyncio.base_events.Server | None = None
        self._writers: list[asyncio.StreamWriter] = []

    async def __aenter__(self) -> _StalledRedis:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        return self

    async def __aexit__(self, *exc) -> None:
        for w in self._writers:
            w.close()
        self._server.close()
        await self._server.wait_closed()

    @property
    def url(self) -> str:
        port = self._server.sockets[0].getsockname()[1]
        return f"redis://127.0.0.1:{port}/0"

    def stall(self) -> None:
        self.stalled = True

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._writers.append(writer)
        while chunk := await reader.read(65536):
            if self.stalled:
                continue
            # One reply per RESP command in the chunk (each starts with "*N\r\n").
            n = chunk.count(b"\r\n*") + (1 if chunk.startswith(b"*") else 0)
            writer.write(b"+PONG\r\n" * n)
            await writer.drain()


def _production_client(monkeypatch, module, url: str) -> aioredis.Redis:
    """The module's own _get_redis(), building a fresh client against `url`."""
    monkeypatch.setattr(settings, "REDIS_URL", url)
    monkeypatch.setattr(module, "_redis_client", None)
    client = module._get_redis()
    kw = client.connection_pool.connection_kwargs
    assert kw["socket_timeout"] == kw["socket_connect_timeout"] == _T
    return client


def _request() -> Request:
    return Request({"type": "http", "headers": [], "client": ("203.0.113.7", 1)})


async def _timed(coro) -> tuple[float, BaseException | None]:
    start = time.monotonic()
    try:
        async with asyncio.timeout(_WATCHDOG_S):
            await coro
    except (HTTPException, redis_exceptions.RedisError) as exc:
        return time.monotonic() - start, exc
    return time.monotonic() - start, None


def test_the_request_timeout_outlasts_every_row_lock_deadline():
    # A socket timeout that fires first is swallowed as a Redis error inside a locked
    # call (MFA guard, once_per) that must answer the deadline's 503 instead.
    login = importlib.import_module("src.api.routes.auth_helpers.login")
    assert _T > ah.LOCKED_REDIS_DEADLINE_S
    assert _T > ah.BruteForceProtection._REDIS_DEADLINE_S
    assert _T > login._LOCKED_REDIS_DEADLINE_S
    kwargs = settings.redis_request_kwargs()
    assert kwargs["socket_timeout"] == kwargs["socket_connect_timeout"] == _T


@pytest.mark.parametrize("warm", [False, True], ids=["cold", "warm"])
async def test_the_limiter_fails_open_when_redis_stalls(monkeypatch, warm):
    async with _StalledRedis() as srv:
        client = _production_client(monkeypatch, rl, srv.url)
        if warm:
            await client.ping()  # an established connection that then goes quiet
        srv.stall()
        try:
            elapsed, exc = await _timed(rl.rate_limit(_request(), zone="general", identifier="u1"))
        finally:
            await client.aclose()
    assert exc is None  # `general` fails open, as on any Redis error
    assert _T - 0.2 <= elapsed < _T + 1.5


async def test_a_hard_fail_zone_answers_503_when_redis_stalls(monkeypatch):
    async with _StalledRedis() as srv:
        client = _production_client(monkeypatch, rl, srv.url)
        await client.ping()
        srv.stall()
        try:
            elapsed, exc = await _timed(rl.rate_limit(_request(), zone="privacy_ip"))
        finally:
            await client.aclose()
    assert isinstance(exc, HTTPException) and exc.status_code == 503
    assert elapsed < _T + 1.5


async def test_the_token_blacklist_raises_a_redis_error_when_redis_stalls(monkeypatch):
    async with _StalledRedis() as srv:
        client = _production_client(monkeypatch, ah, srv.url)
        await client.ping()
        srv.stall()
        try:
            elapsed, exc = await _timed(ah.TokenBlacklist.is_blacklisted("jti-x"))
        finally:
            await client.aclose()
    assert isinstance(exc, redis_exceptions.TimeoutError)
    assert _T - 0.2 <= elapsed < _T + 1.5


async def test_an_authenticated_request_answers_503_when_redis_stalls(client: AsyncClient, monkeypatch):
    reg = await client.post("/auth/register", json={
        "first_name": "Stall", "last_name": "Test",
        "email": f"stall_{uuid.uuid4().hex[:8]}@test.bridgeleads.io",
        "password": "Correct-Horse-Battery-9",
    })
    assert reg.status_code == 201, reg.text
    auth = {"Authorization": f"Bearer {reg.json()['access_token']}"}
    # The limiter keeps its working client; only the revocation read stalls.
    async with _StalledRedis() as srv:
        stalled = _production_client(monkeypatch, ah, srv.url)
        srv.stall()
        try:
            start = time.monotonic()
            async with asyncio.timeout(_WATCHDOG_S):
                resp = await client.get("/auth/me", headers=auth)
            elapsed = time.monotonic() - start
        finally:
            await stalled.aclose()
    assert resp.status_code == 503, resp.text
    assert elapsed < _T + 1.5
    body = resp.json()
    # unchanged sentence + Retry-After for the frontend, plus the ref logged with the cause
    assert body["detail"].startswith("Authentication service temporarily unavailable")
    assert len(body["ref"]) == 12
    assert resp.headers["retry-after"] == "30"


@pytest.mark.parametrize("option", ["socket_timeout", "socket_connect_timeout", "Socket_Timeout"])
def test_redis_url_may_not_override_the_socket_timeouts(option):
    # redis-py and Celery's result backend let URL query options win over keywords.
    from pydantic import ValidationError

    from src.config.settings import Settings
    with pytest.raises(ValidationError, match="must not set socket_timeout"):
        Settings(REDIS_URL=f"redis://127.0.0.1:6379/0?{option}=1")
