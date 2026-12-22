"""The request-path Redis breaker (src/utils/redis_breaker.py), on real sockets.

No mocks: a refused port, a server that accepts and never answers, and a local relay
to the suite's real Redis that is switched from silent to forwarding.
"""

from __future__ import annotations

import asyncio
import socket
import time
from urllib.parse import urlparse

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import RedisError

from src.config import settings
from src.utils import redis_breaker
from src.utils.redis_breaker import request_client


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class _Relay:
    """Accepts connections; while `forward` is off it answers nothing (a stalled Redis).
    Once on, every connection, including ones held so far, is relayed to the real Redis."""

    def __init__(self) -> None:
        real = urlparse(settings.REDIS_URL)
        self.target = (real.hostname, real.port or 6379)
        self.forward = False
        self.port = 0
        self._server = None
        self._tasks: set = set()

    async def __aenter__(self) -> _Relay:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc) -> None:
        self._server.close()
        for t in self._tasks:
            t.cancel()

    async def _handle(self, reader, writer) -> None:
        self._tasks.add(asyncio.current_task())
        while not self.forward:  # hold the socket open, answer nothing
            await asyncio.sleep(0.02)
        up_r, up_w = await asyncio.open_connection(*self.target)

        async def pipe(r, w):
            try:
                while data := await r.read(65536):
                    w.write(data)
                    await w.drain()
            finally:
                w.close()

        await asyncio.gather(pipe(reader, up_w), pipe(up_r, writer), return_exceptions=True)


def _url(port: int) -> str:
    real = urlparse(settings.REDIS_URL)
    auth = f":{real.password}@" if real.password else ""
    return f"redis://{auth}127.0.0.1:{port}{real.path}"  # the test database, not /0


@pytest.fixture(autouse=True)
def _short_window(monkeypatch):
    monkeypatch.setattr(settings, "REDIS_BREAKER_OPEN_S", 1.0)


async def test_after_a_refused_connect_the_next_calls_fail_without_connecting():
    port = _free_port()  # nothing listens here
    client = request_client(_url(port), socket_timeout=1, socket_connect_timeout=1)
    try:
        with pytest.raises(RedisError) as first:  # refused, or (Windows) a connect timeout
            await client.ping()
        assert "circuit open" not in str(first.value)
        assert redis_breaker.is_open("127.0.0.1", port)
        t0 = time.perf_counter()
        for _ in range(20):
            with pytest.raises(RedisConnectionError, match="circuit open"):
                await client.ping()
        assert time.perf_counter() - t0 < 0.5  # no connect attempted
    finally:
        await client.aclose()


async def test_a_burst_against_a_silent_redis_connects_at_most_four_times():
    async with _Relay() as relay:  # silent: accepts, never answers
        client = request_client(_url(relay.port), socket_timeout=1, socket_connect_timeout=1,
                                max_connections=50)
        try:
            results = await asyncio.gather(*(client.ping() for _ in range(10)),
                                           return_exceptions=True)
        finally:
            await client.aclose()
    assert all(isinstance(r, RedisError) for r in results)
    real_attempts = [r for r in results if "circuit open" not in str(r)]
    assert len(real_attempts) <= 4  # the rest waited, saw the breaker open, failed fast
    assert len(results) - len(real_attempts) >= 6


async def test_after_the_window_one_probe_closes_the_breaker():
    async with _Relay() as relay:
        client = request_client(_url(relay.port), socket_timeout=1, socket_connect_timeout=1)
        try:
            with pytest.raises(RedisError):
                await client.ping()  # silent relay: the connect times out, the breaker opens
            with pytest.raises(RedisConnectionError, match="circuit open"):
                await client.ping()
            relay.forward = True  # Redis is back
            with pytest.raises(RedisConnectionError, match="circuit open"):
                await client.ping()  # still inside the window
            await asyncio.sleep(1.1)
            assert await client.ping() is True  # the probe gets through and closes it
            assert not redis_breaker.is_open("127.0.0.1", relay.port)
            assert await client.ping() is True
        finally:
            await client.aclose()


async def test_a_cancelled_probe_does_not_jam_the_breaker():
    # Codex P1: a probe cancelled mid-connect (a request deadline) must clear its probe mark,
    # else every later connect is refused as "circuit open" until the process restarts.
    async with _Relay() as relay:  # silent
        client = request_client(_url(relay.port), socket_timeout=3, socket_connect_timeout=3)
        quick = request_client(_url(relay.port), socket_timeout=0.3, socket_connect_timeout=0.3)
        try:
            with pytest.raises(RedisError):
                await quick.ping()  # trips it
            await asyncio.sleep(1.1)  # window over: the next connect is the probe
            probe = asyncio.create_task(client.ping())
            await asyncio.sleep(0.1)  # the probe's handshake is held by the relay
            probe.cancel()
            with pytest.raises(asyncio.CancelledError):
                await probe
            relay.forward = True
            assert await client.ping() is True  # a new probe gets through and closes it
            assert not redis_breaker.is_open("127.0.0.1", relay.port)
        finally:
            await client.aclose()
            await quick.aclose()


async def test_a_connect_that_started_before_a_trip_cannot_close_it():
    # Codex P2: an older attempt's late success must not undo a newer trip (generation guard).
    async with _Relay() as relay:  # silent
        old = request_client(_url(relay.port), socket_timeout=3, socket_connect_timeout=3)
        quick = request_client(_url(relay.port), socket_timeout=0.3, socket_connect_timeout=0.3)
        try:
            slow = asyncio.create_task(old.ping())  # admitted while closed, handshake held
            await asyncio.sleep(0.05)
            with pytest.raises(RedisError):
                await quick.ping()  # times out: trips the breaker after `slow` began
            assert redis_breaker.is_open("127.0.0.1", relay.port)
            relay.forward = True  # the held handshake now completes
            assert await slow is True
            assert redis_breaker.is_open("127.0.0.1", relay.port)  # the newer trip stands
        finally:
            await old.aclose()
            await quick.aclose()


async def test_the_production_clients_carry_the_breaker():
    import importlib

    from src.api.middleware import auth_hardening

    # `from src.api.middleware import rate_limit` would bind the function, not the module
    rl = importlib.import_module("src.api.middleware.rate_limit")
    for module in (rl, auth_hardening):
        cls = module._get_redis().connection_pool.connection_class
        assert issubclass(cls, redis_breaker._BreakerMixin), module.__name__
