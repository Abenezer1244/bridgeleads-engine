"""Redis sliding window rate limiter.

Usage:
    from src.api.middleware.rate_limit import rate_limit

    @router.post("/auth/login")
    async def login(request: Request, ...):
        await rate_limit(request, zone="auth")
"""

import asyncio
import ipaddress
import logging
import math
import secrets
import time
import uuid

import redis.asyncio as aioredis
import redis.exceptions as redis_exceptions
from fastapi import HTTPException, Request, status

from src.config import settings
from src.utils.redis_breaker import request_client

_logger = logging.getLogger("security.rate_limit")

# Zone config: (max_requests, window_seconds)
_ZONES: dict[str, tuple[int, int]] = {
    "auth": (10, 60),       # 10 req/min per IP
    "jobs": (5, 60),        # 5 job creations/min per user
    # Every POST /jobs request, idempotent replays included (migration 181): a
    # replay starts nothing so it does not spend `jobs`, but it still reads the
    # database, so the request itself is bounded per user.
    "job_requests": (30, 60),
    "general": (60, 60),    # 60 req/min per IP
    # C5 (full-SaaS review): webhook endpoints were unthrottled.
    # Legitimate Stripe delivers ~1-2 events/sec to a busy account
    # with retries; Tracerfy webhooks fire once per batch completion
    # (minutes apart). 120 req/min per source IP is ample headroom
    # for both while still blocking attackers who spray invalid
    # signatures to burn CPU on HMAC verification.
    "webhook": (120, 60),
    # Endpoints that make an OUTBOUND Stripe API call per request
    # (/billing/subscription, /checkout, /portal). Tighter than `general` and
    # fail-CLOSED (see _FALLBACK_ZONES): each call spends the operator's Stripe
    # quota and can spam Customer/Checkout objects, so a stolen JWT looping these
    # — even during a Redis outage — must stay throttled. 10/min per user is ample
    # for legitimate upgrade/manage flows (Codex security cross-check).
    "stripe": (10, 60),
    # Audit #3 S3-09 and audit #4 S4-03. One bucket per user for every route that
    # rebuilds a full lead CSV (decrypting PII) from the DB: /jobs/{id}/download,
    # /batches/{id}/download, /batches/{id}/runs/{run}/download,
    # /segments/intersection/export and /segments/union/export. /jobs/{id}/export-url
    # builds nothing but spends from the same bucket, and the in-app flow then
    # fetches its URL from /download, which spends again: that flow costs 2, so 10
    # in-app job exports a minute. A direct or emailed /download (bearer or download
    # token) costs 1 per call, as does each call to the other routes.
    "export": (20, 60),
    # Job cancel and the scraper write routes (create, edit, csv-layout, delete).
    # Own zone so a burst of edits cannot starve the user's reads in `general`.
    "writes": (30, 60),
    # Webhook test sends and manual retries, per account: the dashboard and every API key
    # spend from the same bucket. Refuses (503) while Redis is down, like api_key_write.
    "webhook_sends": (5, 60),
    # POST /jobs/{id}/contact-lookups/quote (contact lookup 1b-1c). Each call walks up
    # to 20,000 of a tab's leads and writes one Redis key. Its own bucket, so quoting
    # never spends the customer's CSV download budget (`export`) and downloads never
    # block a quote. 10/min per user is ample for a dialog that re-quotes on open.
    "lookup_quote": (10, 60),
    # GET /jobs/{id}/contact-lookups and GET /jobs/{id}/contact-lookups/{action_id}, the
    # two reads the results page polls (~4 a minute per open page). Their own bucket, so
    # the polling never spends the results list's `general` budget and a busy results
    # table never starves the progress panel. Fails OPEN like `general`: a read buys
    # nothing (not in _FALLBACK_ZONES).
    "lookup_read": (60, 60),
    # GET /jobs/completed-count, per user. The dashboard polls it every 5 s (12 a
    # minute per open tab); 120 leaves room for ten tabs. Its own bucket so the poll
    # never spends `general`. Fails OPEN like `general`: a read buys nothing.
    "dashboard_read": (120, 60),
    # POST/DELETE /auth/avatar, keyed per user. Each upload decodes and re-encodes
    # an image (CPU), so it fails CLOSED (_FALLBACK_ZONES). 20/hour covers a user
    # trying a few photos; nobody changes their photo every few seconds.
    "avatar": (20, 3600),
    # POST /privacy/requests (Phase 6 P8): every valid submission sends an email to an
    # address nobody has proven they own, so the form must not become a mail cannon.
    # Per IP, per /24 (or /48), per address, per address domain, and one global daily
    # budget. They REFUSE (503) while Redis is down (_HARD_FAIL_ZONES): a per-process
    # fallback would multiply the global budget by the number of API processes.
    # Confirm shares the per-IP bucket.
    "privacy_ip": (10, 3600),
    "privacy_net": (30, 3600),
    "privacy_address": (3, 86400),
    "privacy_domain": (100, 86400),
    "privacy_budget": (500, 86400),
    # Every authenticated request, per user (JWT and API key alike), on top of the route's
    # own zone: one account (or one stolen token) cannot flood the uncovered reads, each of
    # which opens a database connection. A user with several tabs polls ~30-120/min.
    # While Redis is down each API process enforces its share of the ceiling
    # (_SHARED_FALLBACK_ZONES, settings.API_PROCESS_COUNT), so reads keep working.
    "account": (300, 60),
    # POST /auth/logout, per verified token subject; it decodes its own tokens.
    "account_logout": (20, 60),
    # POST /auth/logout-all, per session family: only that session spends it, so neither a
    # flood from the same account nor another (stolen) session can block signing out
    # everywhere. API-key callers spend `account` instead.
    "account_logout_all": (10, 60),
    # GET /jobs/{id}/logs, per user: how often live log streams may be started (the
    # lease store separately caps how many stay open at once, 5).
    "sse_start": (15, 60),
    # The public API (/api/v1, src/api/v1/auth.py). Per client IP before the key lookup
    # (bounds lookup floods), then per key. Reads fail open like `general`; writes refuse
    # (503) while Redis is down (_HARD_FAIL_ZONES): a per-process count would multiply
    # the limit by the number of API processes. Every key request also spends `account`.
    "api_preauth_ip": (600, 60),
    "api_key_read": (120, 60),
    "api_key_write": (10, 60),
}
for _zone, (_limit, _window) in _ZONES.items():
    if _limit <= 0 or _window <= 0:
        raise RuntimeError(f"rate limit zone {_zone!r} needs a positive limit and window")



def zone_limit(zone: str) -> tuple[int, int]:
    """(max_requests, window_seconds) of a configured zone; KeyError for an unknown one
    (rate_limit() itself would silently fall back to `general`)."""
    return _ZONES[zone]


_redis_client: aioredis.Redis | None = None


def _get_redis() -> aioredis.Redis:
    global _redis_client
    if _redis_client is None:
        _redis_client = request_client(settings.REDIS_URL, **settings.redis_request_kwargs())
    return _redis_client


_TRUSTED_PROXY_NETWORKS = (
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("::1/128"),
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
)


def _is_trusted_proxy(ip_str: str) -> bool:
    """Check if an IP belongs to a known proxy / private network."""
    try:
        addr = ipaddress.ip_address(ip_str)
    except ValueError:
        return False
    return any(addr in net for net in _TRUSTED_PROXY_NETWORKS)


# Number of trusted reverse-proxy hops in front of the app. Each trusted proxy
# APPENDS the address it received from to the RIGHT of X-Forwarded-For, so the
# real client is the Nth entry from the end. Railway/Fly = 1. (I1)
_TRUSTED_PROXY_HOPS = max(1, settings.TRUSTED_PROXY_HOPS)

BFF_SECRET_HEADER = "X-BL-BFF-Secret"
BFF_CLIENT_IP_HEADER = "X-BL-Client-IP"
# Below this a secret is guessable; such an entry is never trusted.
_BFF_SECRET_MIN_LEN = 32


def _bff_secrets() -> list[str]:
    # Comma-separated so a rotation can accept "new,old" for one deploy window.
    return [
        s.strip()
        for s in settings.BFF_SHARED_SECRET.split(",")
        if len(s.strip()) >= _BFF_SECRET_MIN_LEN
    ]


def _canonical_ip(value: str) -> str | None:
    """One IP address in canonical form, or None.

    A scoped IPv6 address (``fe80::1%eth0``) names a local interface, never a
    remote client, so it is refused; an IPv4-mapped IPv6 address becomes its
    IPv4 form so one client always gets one rate-limit key.
    """
    try:
        addr = ipaddress.ip_address(value.strip())
    except ValueError:
        return None
    if isinstance(addr, ipaddress.IPv6Address):
        if addr.scope_id:
            return None
        if addr.ipv4_mapped is not None:
            return str(addr.ipv4_mapped)
    return str(addr)


def _asserted_client_ip(request: Request, presented: str) -> str:
    """The canonical client IP from a BFF assertion, or 401."""
    # Exactly one secret and one IP header: a repeated header is ambiguous, and
    # Starlette's .get() would silently pick the first copy.
    trusted = len(request.headers.getlist(BFF_SECRET_HEADER)) == 1 and any(
        secrets.compare_digest(presented.encode(), s.encode()) for s in _bff_secrets()
    )
    ips = request.headers.getlist(BFF_CLIENT_IP_HEADER)
    if trusted and len(ips) == 1:
        ip = _canonical_ip(ips[0])
        if ip is not None:
            return ip
    _logger.warning("Rejected BFF client-IP assertion (trusted_secret=%s)", trusted)
    raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid client assertion")


# K1: Cloudflare sits in front of the API. A Cloudflare Transform Rule SETS
# X-BL-Edge-Secret on every request for the API hostname (overwriting anything a
# client sent), so a matching value proves the request came through our zone and
# its CF-Connecting-IP is the real client. Without it the header is client input.
EDGE_SECRET_HEADER = "X-BL-Edge-Secret"
EDGE_CLIENT_IP_HEADER = "CF-Connecting-IP"
_EDGE_WARN_INTERVAL_S = 60.0
_edge_last_warn = 0.0


def _edge_secrets() -> list[str]:
    # Same rules as the BFF secret: "new,old" during a rotation, short entries ignored.
    return [
        s.strip()
        for s in settings.EDGE_SHARED_SECRET.split(",")
        if len(s.strip()) >= _BFF_SECRET_MIN_LEN
    ]


def edge_secret_accepted(presented: list[str]) -> bool:
    """Whether these X-BL-Edge-Secret values are exactly one, and one of ours."""
    return len(presented) == 1 and any(
        secrets.compare_digest(presented[0].encode(), s.encode()) for s in _edge_secrets()
    )


def _warn_edge(reason: str) -> None:
    # Bounded: a direct-to-origin flood must not flood the log. Never logs values.
    global _edge_last_warn
    now = time.monotonic()
    if now - _edge_last_warn >= _EDGE_WARN_INTERVAL_S:
        _edge_last_warn = now
        _logger.warning("Cloudflare edge client IP not used: %s", reason)


def _edge_client_ip(request: Request) -> str | None:
    """The client IP Cloudflare vouches for, or None to fall back.

    Ignoring (not 401) a wrong or missing secret keeps today's behaviour for a
    direct-to-origin caller or a half-done rotation; it can never pick the key.
    Exactly one secret header and one IP header: a repeated or comma-joined
    value is ambiguous and refused.
    """
    presented = request.headers.getlist(EDGE_SECRET_HEADER)
    if not presented:
        return None
    if not edge_secret_accepted(presented):
        _warn_edge("edge secret presented but not accepted")
        return None
    values = request.headers.getlist(EDGE_CLIENT_IP_HEADER)
    ip = _canonical_ip(values[0]) if len(values) == 1 else None
    if ip is None:
        _warn_edge("valid edge secret but missing or malformed CF-Connecting-IP")
    return ip


def require_valid_bff_assertion(request: Request) -> None:
    """App-wide dependency (main.py): reject a presented-but-invalid BFF
    assertion BEFORE any endpoint runs, and cache the asserted IP.

    Without this, the first client_ip() call could come from audit_log() after
    a mutation had committed, failing the request and dropping its audit event.
    """
    presented = request.headers.get(BFF_SECRET_HEADER)
    if presented is not None:
        request.state.bff_client_ip = _asserted_client_ip(request, presented)


def client_ip(request: Request) -> str:
    """Extract the client IP, trusting forwarded headers only from known proxies.

    I1: each trusted proxy APPENDS the address it received from to the RIGHT of
    X-Forwarded-For. With one proxy in front (Railway/Fly) the real client is
    the LAST entry; everything to its left was written by the client and is
    forgeable. The previous code took the LEFTMOST entry, so an attacker could
    send `X-Forwarded-For: <random>` on each request to mint unlimited distinct
    rate-limit keys and bypass the limit entirely — defeating /auth/login
    brute-force protection and webhook signature-spray throttling. We now take
    the Nth-from-last entry (N = trusted hops).

    Note: vendor headers like Fly-Client-IP / CF-Connecting-IP are NOT trusted
    here. They are only authentic when the app actually sits behind that
    specific vendor's edge; on Railway (the deploy target) an attacker can set
    them and the proxy passes them through, which would reintroduce the bypass.
    The only non-forgeable value behind a known proxy is the hop the proxy
    itself appended to X-Forwarded-For. CF-Connecting-IP is trusted ONLY with
    the edge secret Cloudflare sets (_edge_client_ip, K1); the BFF assertion
    still wins, because the web app's server calls the API through Cloudflare.

    BFF assertion: the web app's server-side auth route (bridgeleads-web
    /api/session/login) calls the API from Vercel, so the peer is Vercel, not
    the user. It sends the user's IP in X-BL-Client-IP together with a shared
    secret in X-BL-BFF-Secret. A matching secret makes that IP authoritative;
    a PRESENTED but invalid assertion is rejected (401) rather than ignored, so
    a misconfigured BFF fails loudly instead of collapsing every user into one
    shared rate-limit bucket. require_valid_bff_assertion() validates it before
    any endpoint runs; this reuses that result.
    """
    presented = request.headers.get(BFF_SECRET_HEADER)
    if presented is not None:
        cached = getattr(request.state, "bff_client_ip", None)
        return cached if cached is not None else _asserted_client_ip(request, presented)

    edge_ip = _edge_client_ip(request)
    if edge_ip is not None:
        return edge_ip

    direct_ip = request.client.host if request.client else "unknown"

    if _is_trusted_proxy(direct_ip):
        # Repeated X-Forwarded-For headers are one list in order (RFC 9110 5.3);
        # the trusted proxy's own entry is the LAST, so join before counting.
        forwarded = ",".join(request.headers.getlist("X-Forwarded-For"))
        parts = [p.strip() for p in forwarded.split(",") if p.strip()]
        if parts:
            hop = _canonical_ip(parts[-min(len(parts), _TRUSTED_PROXY_HOPS)])
            if hop is not None:
                return hop

    return direct_ip


# I2: per-process fallback limiter for security-critical zones so a Redis
# outage cannot fully disable throttling there. Coarse (per-worker, not shared)
# but enough to stop a single worker from accepting unlimited auth/webhook
# attempts during an incident. Other zones still fail fully open (availability
# over abuse-resistance is the right trade for non-security paths).
# `export` and `writes` join them (audit #3 consult with Codex): an outage must not
# open unlimited CSV rebuilds or scraper churn either; nor unlimited tab scans
# (`lookup_quote`).
_FALLBACK_ZONES = frozenset(
    {"auth", "webhook", "stripe", "export", "writes", "lookup_quote", "avatar", "job_requests",
     "api_preauth_ip"}
)
# Zones that refuse outright while Redis is down: their limit is global (one shared send
# budget), which a per-process fallback cannot enforce (Codex review of Phase 6 P8).
_HARD_FAIL_ZONES = frozenset(
    {"privacy_ip", "privacy_net", "privacy_address", "privacy_domain", "privacy_budget", "webhook_sends",
     # Live log streams start only on a confirmed admission (Codex R1 review 2): a terminal
     # replay takes no stream lease, so nothing else bounds it during an outage.
     "sse_start",
     "api_key_write"}
)
# Per-account ceilings (R1a): while Redis cannot answer, each process enforces its share, so
# reads still proceed (the recorded Q1/AO4 decisions: a stalled limiter must not turn reads
# into 503s). Degraded mode, owner decision 2026-12-12: the local counts do not see Redis's,
# so in the minute Redis fails or recovers (or with one replica on each) an account can
# reach up to about twice its ceiling; a process restarted during the outage starts a fresh
# count, so a restart in that same minute can add one more share (owner accepted, same day).
# The share is the ceiling / settings.API_PROCESS_COUNT, read per request, at least 1. During
# a deploy overlap old and new processes both run, so the sum can briefly reach twice it.
_SHARED_FALLBACK_ZONES = frozenset({"account", "account_logout", "account_logout_all"})
# Insertion-ordered (dict preserves order), so the oldest keys are the cheapest
# to find when we need to reclaim space.
_fallback_hits: dict[str, list[float]] = {}
_FALLBACK_MAX_KEYS = 10_000
# While the map is full of live buckets: when the soonest of them expires. Until then a new
# key is refused without another full scan (one scan per expiry, not one per newcomer).
_fallback_full_until = 0.0


def _fallback_allow(key: str, max_requests: int, window_seconds: int, now: float) -> float | None:
    """Per-process limiter used only while Redis is unavailable.

    Memory is bounded by EXPIRY-ONLY eviction, never by clearing. The previous
    `_fallback_hits.clear()` at the bound was a bypass: during a Redis outage
    this is the ONLY limiter for the auth/webhook/stripe zones, so an attacker
    could mint 10k throwaway keys and wipe every real counter — including the
    brute-force ladder on an account they were attacking. Reclaiming space must
    never discard an ACTIVE counter.

    If every slot is genuinely live, admission fails CLOSED (deny the new key)
    rather than evicting someone else's. During an outage a new client seeing a
    429 is the correct trade against silently disarming the limiter for all
    existing ones. (Codex.)

    Returns None when admitted, else the seconds until a request would be. Like the Redis
    limiter, only admitted requests are counted.
    """
    global _fallback_full_until
    cutoff = now - window_seconds
    if key not in _fallback_hits and len(_fallback_hits) >= _FALLBACK_MAX_KEYS \
            and now < _fallback_full_until:
        return _fallback_full_until - now  # a retry hint: live traffic can extend it
    bucket = _fallback_hits.setdefault(key, [])
    bucket[:] = [t for t in bucket if t > cutoff]

    if len(_fallback_hits) > _FALLBACK_MAX_KEYS:
        soonest = float("inf")
        # Drop only EXPIRED buckets, oldest-first. A bucket's stale timestamps
        # are normally pruned only when ITS OWN key is next seen, so a candidate
        # must be re-filtered here before deciding it is empty — otherwise
        # nothing is ever reclaimable and one historical flood denies every new
        # caller forever. (Caught by
        # test_expired_buckets_are_reclaimed_so_normal_traffic_is_not_denied.)
        #
        # Each bucket is judged by its own zone's window (the key starts with the zone):
        # `avatar` counts over an hour, the others over a minute.
        for k in list(_fallback_hits):
            if len(_fallback_hits) <= _FALLBACK_MAX_KEYS:
                break
            if k == key:
                continue
            other = _fallback_hits[k]
            other_window = _ZONES.get(k.split(":", 1)[0], _ZONES["general"])[1]
            if other and other[-1] > now - other_window:
                soonest = min(soonest, other[-1] + other_window)
                continue  # still live, leave it alone
            del _fallback_hits[k]
        if len(_fallback_hits) > _FALLBACK_MAX_KEYS:
            # Still full of live counters → refuse the newcomer instead of
            # evicting an active one. Do not leave an empty bucket behind.
            if not bucket:
                _fallback_hits.pop(key, None)
            _fallback_full_until = soonest
            return soonest - now

    if len(bucket) >= max_requests:
        return bucket[len(bucket) - max_requests] + window_seconds - now
    bucket.append(now)
    return None


async def rate_limit(
    request: Request, zone: str = "general", identifier: str | None = None,
    bound: float | None = None,
) -> None:
    """Raises HTTP 429 if the caller exceeds the zone's rate limit.

    Args:
        request: The incoming FastAPI request.
        zone: A key of _ZONES ('auth', 'jobs', 'general', 'webhook', 'stripe',
            'export', 'writes', 'lookup_quote', 'lookup_read'). An unknown zone falls back to
            'general'.
        identifier: Custom key (e.g. user_id). Falls back to client IP.
        bound: Seconds to wait for Redis; no answer in time is handled as an outage.
    """
    max_requests, window_seconds = _ZONES.get(zone, _ZONES["general"])
    key_id = identifier or client_ip(request)
    redis_key = f"rl:{zone}:{key_id}"

    global _redis_down
    now = time.time()
    r = _get_redis()
    try:
        # Every authenticated request runs the per-account check. After a lost connection it
        # skips this client for a few seconds, so an outage does not cost every request a
        # connection timeout there. Only the account checks use the pause: a route's own
        # check (a purchase's, AO4) always asks Redis, so it still sees a stall. A stall past
        # `bound` or a command error (ResponseError) fails only this check.
        paused_zone = zone in _SHARED_FALLBACK_ZONES
        if paused_zone and _redis_down[0] is r and _monotonic() < _redis_down[1]:
            raise redis_exceptions.ConnectionError("rate limiter Redis recently failed")
        try:
            admitted, wait = await asyncio.wait_for(r.eval(
                _SLIDING_WINDOW_LUA, 1, redis_key, now, window_seconds, max_requests,
                uuid.uuid4().hex,
            ), bound)
        except TimeoutError as exc:
            # A stall, not a lost connection: no pause, so a caller with its own outer bound
            # (the purchase routes, AO4) still sees the stall and refuses rather than buys.
            raise redis_exceptions.TimeoutError("rate limiter Redis did not answer") from exc
        except (redis_exceptions.ConnectionError, redis_exceptions.TimeoutError):
            if paused_zone:
                _redis_down = (r, _monotonic() + _REDIS_SKIP_AFTER_ERROR_S)
            raise
    except redis_exceptions.RedisError as exc:
        # Rate limiting is best-effort defense — if the limiter itself
        # cannot run (Upstash quota throttle, network blip, connection
        # pool exhaustion, ...) we MUST fail open. Failing closed turns
        # every request into a 500 and takes the entire API down for
        # the duration of the Redis incident, which is exactly what we
        # observed when Upstash rate-limited the project's own DB and
        # /auth/login started returning Internal Server Error to users.
        # The log + audit trail here is enough for ops to notice and
        # investigate without taking real users offline.
        policy = ("refusing (503)" if zone in _HARD_FAIL_ZONES
                  else "local fallback" if zone in _FALLBACK_ZONES | _SHARED_FALLBACK_ZONES
                  else "fail-open")
        _logger.warning(
            "rate_limit %s: Redis error while checking zone=%s key=%s: %s",
            policy, zone, redis_key, exc,
        )
        if zone in _HARD_FAIL_ZONES:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Temporarily unavailable. Please try again later.",
                headers={"Retry-After": "60"},
            )
        # I2: for security-critical zones, fall back to a per-process limiter
        # instead of fully failing open — a Redis incident must not hand an
        # attacker an unthrottled /auth/login or webhook-spray window.
        now = _monotonic()  # after the wait, and never backwards: buckets stay in order
        if zone in _SHARED_FALLBACK_ZONES:
            max_requests = max(1, max_requests // settings.API_PROCESS_COUNT)
        if zone in _FALLBACK_ZONES or zone in _SHARED_FALLBACK_ZONES:
            wait = _fallback_allow(f"{zone}:{key_id}", max_requests, window_seconds, now)
            if wait is not None:
                raise _too_many(wait)
        return

    if not admitted:
        raise _too_many(float(wait))


def _too_many(wait_seconds: float) -> HTTPException:
    """429 with the seconds until a request would be admitted again."""
    return HTTPException(
        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
        detail="Too many requests. Please slow down.",
        headers={"Retry-After": str(max(1, math.ceil(wait_seconds)))},
    )


_REDIS_SKIP_AFTER_ERROR_S = 5.0
_monotonic = time.monotonic  # bound at import: tests replace this module's `time`
# The client that last lost its connection, and until when it is skipped; a replaced client
# (a reconnect, a test) starts trusted.
_redis_down: tuple[object, float] = (None, 0.0)

# Admitted-only sliding window, atomic (Codex 2026-12-12). A refused request is not counted,
# so a client retrying in a loop never locks itself out with its own refusals, and the answer
# says when the oldest admitted request leaves the window. Scores are the API host's clock in
# seconds, as before (no TIME in a writing script: src/api/sse_leases.py), so replicas on the
# old code still read the same sets during a deploy; a set the old code overfilled frees a
# slot only when its (count - limit)th entry expires.
_SLIDING_WINDOW_LUA = """
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
local n = redis.call('ZCARD', KEYS[1])
if n >= limit then
  local oldest = redis.call('ZRANGE', KEYS[1], n - limit, n - limit, 'WITHSCORES')
  return {0, tostring(tonumber(oldest[2]) + window - now)}
end
redis.call('ZADD', KEYS[1], now, ARGV[4])
redis.call('EXPIRE', KEYS[1], window)
return {1, '0'}
"""


async def once_per(key: str, ttl_seconds: int) -> bool:
    """Idempotency gate: True the FIRST time `key` is seen within `ttl_seconds`,
    False on every repeat until the key expires.

    Backed by Redis ``SET key 1 NX EX ttl`` (atomic test-and-set). Use to throttle
    a side effect that must fire at most once per window per subject — e.g. one
    duplicate-signup email per email-address per day, regardless of how many times
    the address is submitted (an email-bomb guard that, unlike per-IP limiting,
    an attacker cannot evade by rotating IPs).

    Fails CLOSED (returns False) if Redis is unavailable: the gated side effect is
    non-critical, so skipping it during an outage is strictly safer than letting it
    fire unthrottled. This is the opposite of rate_limit()'s fail-OPEN posture,
    which protects availability of the request path; here we protect the subject
    from spam.
    """
    redis_key = f"once:{key}"
    try:
        # nx=True -> only set if absent; returns True when set, None when it existed.
        was_set = await _get_redis().set(redis_key, "1", nx=True, ex=ttl_seconds)
    except redis_exceptions.RedisError as exc:
        _logger.warning("once_per fail-closed: Redis error for key=%s: %s", redis_key, exc)
        return False
    return bool(was_set)


async def release_once(key: str) -> None:
    """Release a gate previously claimed by once_per(), so the NEXT call for the
    same key can fire again immediately.

    Use when the side effect that once_per() gated could not actually be started
    (e.g. the task enqueue raised right after the gate was claimed) — otherwise a
    single transient failure would suppress the side effect for the whole TTL.
    Best-effort: a failed delete just means the gate expires on its own TTL.
    """
    try:
        await _get_redis().delete(f"once:{key}")
    except redis_exceptions.RedisError as exc:
        _logger.warning("release_once: Redis error for key=once:%s: %s", key, exc)
