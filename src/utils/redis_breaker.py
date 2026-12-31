"""A per-process circuit breaker for the API's request-path Redis clients.

Failure test 2026-12-13: with the Redis host gone, every request's Redis calls tried
to reconnect, and each reconnect spent ~4 s in getaddrinfo on asyncio's default thread
pool. That pool also resolves the database host and runs other blocking work, so a
Redis outage stalled DB-backed routes too: /ready (DB only) reported degraded, signups
took 3 s and logins timed out.

The breaker sits in the connection's connect(): after a failed connect to a host, new
connects to it fail at once (redis ConnectionError, which every call site already
handles: auth answers 503, the limiter uses its fallback) for REDIS_BREAKER_OPEN_S.
Then one connect is let through as a probe; it closes the breaker or re-opens it. At
most _MAX_CONNECTING connects per host run at once, so the burst of requests that
arrive before the first failure cannot fill the thread pool either.

Invariants (Codex review): admission is decided only once a connect slot is held, so a
caller cancelled while queued changes nothing; every exit path (error, cancellation)
clears the probe mark and releases the slot; and each transition carries the breaker's
generation, so an attempt that started before a newer trip or close cannot undo it.
A wrong password (AuthenticationError) does not trip it: the server is reachable.

Commands on already-open connections are untouched, and so is every caller's own
fail-open or fail-closed choice. Breaker state is per host and per process; the slot
limit is per event loop (one in the API).
"""

from __future__ import annotations

import asyncio
import time
import weakref

import redis.asyncio as aioredis
from redis.exceptions import AuthenticationError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from src.config import settings

_MAX_CONNECTING = 4


class _HostState:
    def __init__(self) -> None:
        self.open_until = 0.0  # monotonic; connects fail fast before this
        self.tripped = False  # opened since the last successful connect
        self.probing = False  # a half-open probe holds a slot
        self.generation = 0  # bumped on every trip and close
        self.sems: weakref.WeakKeyDictionary = weakref.WeakKeyDictionary()  # per event loop

    def sem(self) -> asyncio.Semaphore:
        loop = asyncio.get_running_loop()
        s = self.sems.get(loop)
        if s is None:
            s = self.sems[loop] = asyncio.Semaphore(_MAX_CONNECTING)
        return s


_hosts: dict[tuple[str, int], _HostState] = {}


def _state(host: str, port: int) -> _HostState:
    return _hosts.setdefault((host, port), _HostState())


def is_open(host: str, port: int) -> bool:
    st = _state(host, port)
    return st.tripped and (time.monotonic() < st.open_until or st.probing)


def _refuse() -> RedisConnectionError:
    return RedisConnectionError("Redis unavailable (circuit open)")


class _BreakerMixin:
    async def connect(self):  # type: ignore[override]
        if self.is_connected:
            return
        st = _state(self.host, self.port)
        if st.tripped and (time.monotonic() < st.open_until or st.probing):
            raise _refuse()  # fail fast without even queueing
        sem = st.sem()
        try:
            async with asyncio.timeout(settings.REDIS_REQUEST_TIMEOUT_S):
                await sem.acquire()
        except TimeoutError:
            raise RedisConnectionError("Redis connect queue full") from None
        probe = False
        try:
            # admission, decided while holding the slot (the state may have moved while queued)
            if st.tripped and (time.monotonic() < st.open_until or st.probing):
                raise _refuse()
            if st.tripped:  # the window ran out: this connect is the one probe
                st.probing = probe = True
            gen = st.generation
            try:
                await super().connect()
            except (RedisConnectionError, RedisTimeoutError) as exc:
                if not isinstance(exc, AuthenticationError) and st.generation == gen:
                    st.generation += 1
                    st.tripped = True
                    st.open_until = time.monotonic() + settings.REDIS_BREAKER_OPEN_S
                raise
            if st.tripped and st.generation == gen:
                st.generation += 1
                st.tripped = False
                st.open_until = 0.0
        finally:
            if probe:
                st.probing = False
            sem.release()


def request_client(url: str, **kwargs) -> aioredis.Redis:
    """aioredis.from_url(url, **kwargs), with the breaker on its connections. The pool
    picks the connection class from the URL (rediss -> SSL); the breaker wraps that."""
    pool = aioredis.ConnectionPool.from_url(url, **kwargs)
    base = pool.connection_class
    pool.connection_class = type(f"Breaker{base.__name__}", (_BreakerMixin, base), {})
    client = aioredis.Redis(connection_pool=pool)
    client.auto_close_connection_pool = True  # as from_url does: the client owns its pool
    return client
