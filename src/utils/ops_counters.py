"""Request counters for ops alerts (Phase 5).

The API counts its own responses so a beat task (src/workers/ops_metrics.py) can alert on
5xx, 429 and signup-failure rates: Better Stack holds no BridgeLeads logs and Sentry is
optional, so these signals have to come from inside the app.

- Hot path: ``OpsCounterMiddleware`` adds 1 to in-memory counters for the current UTC
  epoch minute. No I/O, never raises into the request. Health probes and preflights are
  not counted, so they cannot dilute a ratio. At most ``_KEEP_MINUTES`` minutes are
  buffered, even if the flusher is dead.
- Flush: a background task (started in main.py's lifespan) moves the counters to Redis
  every ``_FLUSH_EVERY_S`` as one Lua call per batch. The script checks every key's type
  before it writes anything, claims the batch id with SET NX (a batch resent after a lost
  reply is never counted twice) and stamps this process's freshness only once the counts
  are in. A failed flush keeps the batch, dropped once its newest minute is older than
  ``_KEEP_MINUTES``. Drops are remembered until a flush succeeds and written
  to that minute (field ``lost``), so the checker knows its history has a hole.
- Freshness: ``FRESH_KEY`` is a hash, one field per API process (host:pid) holding its
  last successful flush. An idle process re-stamps every ``_IDLE_STAMP_S``. A clean
  shutdown removes its field, so the checker can tell a process that stopped flushing
  from one that was deployed away.

Counter fields: total, 5xx, 503, 429, signup (POST /auth/register), signup_5xx,
signup_busy (register refused "auth-busy", which the website retries) and lost (batches or
minutes this process had to drop).
Public API (/api/v1), also in the totals above: v1, v1_5xx, v1_401, v1_429, v1_slow,
v1_query_timeout, and per operation (a route's function name, never a path)
v1:<operation>:n / :ms / :4xx / :5xx.
Customer webhooks, added by the worker (``add``): see src/workers/webhooks.py.
"""
from __future__ import annotations

import asyncio
import contextlib
import contextvars
import os
import socket
import time
import uuid
from collections import defaultdict

import redis as sync_redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from src.config import settings
from src.utils.logger import setup_logger

_logger = setup_logger("api.ops_counters")

MINUTE_KEY = "ops:m:{}"  # + UTC epoch minute
FRESH_KEY = "ops:m:fresh"  # hash: process id -> epoch seconds of its last successful flush
_BATCH_KEY = "ops:m:batch:{}"
_TTL_S = 7200
_FLUSH_EVERY_S = 15.0
_IDLE_STAMP_S = 60.0
_KEEP_MINUTES = 65  # the hour the checker looks back over, plus its 2-minute lag and a margin
_SKIP_PATHS = frozenset({"/health", "/ready"})
_SIGNUP_PATH = "/auth/register"
_WORKER_TIMEOUT_S = 0.5  # per socket step: counting must not hold up a webhook
_WORKER_PAUSE_S = 60.0  # after a failure, count nothing for this long
SLOW_MS = 2000  # a public API request this long counts as slow
PROCESS_ID = f"{socket.gethostname()}:{os.getpid()}"

_buf: dict[int, dict[str, int]] = {}
_pending: list[tuple[str, dict[int, dict[str, int]]]] = []  # (batch id, minutes) not yet acked
_last_stamp = 0.0
_worker_client: sync_redis.Redis | None = None
_worker_paused_until = 0.0
_lost = 0  # batches or minutes dropped and not yet reported to Redis
# Per request, set by the middleware before the app runs: a mutable dict, so a mark made
# deeper in the request (even from a task that copied the context) is seen on the way out.
_marks: contextvars.ContextVar[dict | None] = contextvars.ContextVar("ops_marks", default=None)

# KEYS[1] batch id, KEYS[2] fresh hash, KEYS[3..] minute hashes.
# ARGV: ttl, now, process id, then per minute hash: field count, field, value ...
_APPLY = """
local a = 4
for k = 3, #KEYS do
  local t = redis.call('TYPE', KEYS[k])['ok']
  if t ~= 'hash' and t ~= 'none' then return redis.error_reply('ops counters: ' .. KEYS[k] .. ' is ' .. t) end
  local n = tonumber(ARGV[a]); a = a + 1
  for _ = 1, n do  -- every HINCRBY below must succeed: a field that is not a small integer fails now
    local cur = redis.call('HGET', KEYS[k], ARGV[a])
    -- canonical decimal only, as HINCRBY parses it: no leading zero, no '-0', at most 16 characters
    if cur and not (cur == '0' or (string.match(cur, '^%-?[1-9]%d*$') and #cur <= 16)) then
      return redis.error_reply('ops counters: ' .. KEYS[k] .. ' ' .. ARGV[a] .. ' is not a counter')
    end
    a = a + 2
  end
end
local t = redis.call('TYPE', KEYS[2])['ok']
if t ~= 'hash' and t ~= 'none' then return redis.error_reply('ops counters: fresh key is ' .. t) end
local applied = 0
if redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[1]) then
  a = 4
  for k = 3, #KEYS do
    local n = tonumber(ARGV[a]); a = a + 1
    for _ = 1, n do
      redis.call('HINCRBY', KEYS[k], ARGV[a], ARGV[a + 1]); a = a + 2
    end
    redis.call('EXPIRE', KEYS[k], ARGV[1])
  end
  applied = 1
end
redis.call('HSET', KEYS[2], ARGV[3], ARGV[2])
redis.call('EXPIRE', KEYS[2], ARGV[1])
return applied
"""


def _minute() -> int:
    return int(time.time() // 60)


def mark_signup_busy() -> None:
    """Called where an auth-busy refusal is raised: counted only if this request is a
    register (verify-email shares the slot pool). Never raises."""
    marks = _marks.get()
    if marks is not None:
        marks["busy"] = True


def mark(**values) -> None:
    """Notes about this request for its counters. Never raises."""
    marks = _marks.get()
    if marks is not None:
        marks.update(values)


def add(fields: dict[str, int]) -> None:
    """Add to the current minute from a worker. Best effort: a count that cannot be stored is
    dropped, never retried (it may have been applied), and never fails the caller. After a
    failure nothing is counted for a minute, so a stalled Redis costs one short wait."""
    global _worker_client, _worker_paused_until
    fields = {f: int(v) for f, v in fields.items() if v}
    if not fields or time.monotonic() < _worker_paused_until:
        return
    try:
        if _worker_client is None:
            _worker_client = sync_redis.from_url(
                settings.REDIS_URL, **settings.redis_kwargs(), socket_timeout=_WORKER_TIMEOUT_S,
                socket_connect_timeout=_WORKER_TIMEOUT_S, retry=Retry(NoBackoff(), 0))
        key = MINUTE_KEY.format(_minute())
        pipe = _worker_client.pipeline(transaction=True)
        for f, v in fields.items():
            pipe.hincrby(key, f, v)
        pipe.expire(key, _TTL_S)
        pipe.execute()
    except (sync_redis.RedisError, OSError, ValueError) as exc:  # ValueError: a bad URL
        _worker_paused_until = time.monotonic() + _WORKER_PAUSE_S
        _logger.warning("ops counters: %s not counted: %s", ", ".join(fields), type(exc).__name__)


def _record(path: str, method: str, status: int, marks: dict) -> None:
    global _lost
    m = _minute()
    c = _buf.get(m)
    if c is None:
        while len(_buf) >= _KEEP_MINUTES:  # flusher dead: never grow without bound
            del _buf[min(_buf)]
            _lost += 1
        c = _buf[m] = defaultdict(int)
    c["total"] += 1
    if status >= 500:
        c["5xx"] += 1
    if status == 503:
        c["503"] += 1
    elif status == 429:
        c["429"] += 1
    if method == "POST" and path == _SIGNUP_PATH:
        c["signup"] += 1
        if marks.get("busy"):
            c["signup_busy"] += 1
        elif status >= 500:
            c["signup_5xx"] += 1
    op = marks.get("v1_op")
    if op is not None:
        ms = marks["v1_ms"]
        c["v1"] += 1
        c[f"v1:{op}:n"] += 1
        c[f"v1:{op}:ms"] += ms
        if ms >= SLOW_MS:
            c["v1_slow"] += 1
        if marks.get("query_timeout"):
            c["v1_query_timeout"] += 1
        if status in (401, 429):
            c[f"v1_{status}"] += 1
        if status >= 500:
            c["v1_5xx"] += 1
        if status >= 400:
            c[f"v1:{op}:{'5xx' if status >= 500 else '4xx'}"] += 1


class OpsCounterMiddleware:
    """Pure ASGI. Added last in main.py, so it is the outermost user middleware: it sees the
    503s other middleware answer, and an exception on its way to the catch-all handler
    (which answers 500) is counted as a 500. A request whose client left before any
    response started is not counted."""

    def __init__(self, app) -> None:
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        if (scope["type"] != "http" or scope.get("method") == "OPTIONS"
                or scope.get("path") in _SKIP_PATHS):
            await self.app(scope, receive, send)
            return
        status = None
        marks: dict = {}
        token = _marks.set(marks)

        async def _send(message) -> None:
            nonlocal status
            if message["type"] == "http.response.start" and status is None:
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, _send)
        except Exception:
            if status is None:
                status = 500
            raise
        finally:
            _marks.reset(token)
            if status is not None:
                try:
                    _record(scope.get("path", ""), scope.get("method", ""), status, marks)
                except Exception:  # noqa: BLE001, S110 - counting must never fail a request
                    pass


def _take() -> None:
    """Move the counters into a new pending batch (no await: atomic on the event loop)."""
    global _buf, _lost
    taken, _buf = _buf, {}
    if taken:
        _pending.append((uuid.uuid4().hex, {m: dict(f) for m, f in taken.items()}))
    floor = _minute() - _KEEP_MINUTES
    stale = [b for b in _pending if max(b[1]) < floor]
    for b in stale:
        _pending.remove(b)
    if stale:
        _lost += len(stale)
        _logger.warning("ops counters: dropped %d unflushed batch(es) older than %d min",
                        len(stale), _KEEP_MINUTES)


async def flush_once(client) -> None:
    """One flush: every pending batch, oldest first; stops at the first failure (kept)."""
    global _last_stamp, _lost
    _take()
    now = time.time()
    batches = list(_pending)
    lost = _lost
    if lost:  # stamped now, not when it was dropped: the checker only looks back an hour. A lost
        # reply can count it twice, which is harmless: any value means "incomplete"
        batches.append((uuid.uuid4().hex, {_minute(): {"lost": lost}}))
    if not batches:
        if now - _last_stamp < _IDLE_STAMP_S:
            return
        batches = [(uuid.uuid4().hex, {})]  # idle: only the freshness stamp
    for batch_id, minutes in batches:
        keys = [_BATCH_KEY.format(batch_id), FRESH_KEY]
        args: list = [_TTL_S, str(int(now)), PROCESS_ID]
        for m in sorted(minutes):
            keys.append(MINUTE_KEY.format(m))
            fields = minutes[m]
            args.append(len(fields))
            for f, v in fields.items():
                args += [f, v]
        async with asyncio.timeout(settings.REDIS_REQUEST_TIMEOUT_S):
            await client.eval(_APPLY, len(keys), *keys, *args)
        if _pending and _pending[0][0] == batch_id:
            _pending.pop(0)
        _last_stamp = now
    _lost -= lost


async def run_flusher() -> None:
    """Flush forever; cancelled at shutdown, which makes one last bounded flush and removes
    this process's freshness field (a deploy is not an outage)."""
    from src.utils.redis_breaker import request_client

    client = request_client(settings.REDIS_URL, max_connections=2, **settings.redis_request_kwargs())
    failing = False
    try:
        while True:
            await asyncio.sleep(_FLUSH_EVERY_S)
            try:
                await flush_once(client)
                if failing:
                    _logger.info("ops counters: flush recovered")
                failing = False
            except Exception as exc:  # noqa: BLE001 - kept for the next try
                if not failing:  # one line per outage, not one per 15 s
                    _logger.warning("ops counters: flush failed, will retry: %s",
                                    type(exc).__name__)
                failing = True
    finally:
        with contextlib.suppress(Exception):
            async with asyncio.timeout(settings.REDIS_REQUEST_TIMEOUT_S):
                await flush_once(client)
        with contextlib.suppress(Exception):  # even if that flush failed: a deploy is not an outage
            async with asyncio.timeout(settings.REDIS_REQUEST_TIMEOUT_S):
                await client.hdel(FRESH_KEY, PROCESS_ID)
        with contextlib.suppress(Exception):
            async with asyncio.timeout(settings.REDIS_REQUEST_TIMEOUT_S):
                await client.aclose()
