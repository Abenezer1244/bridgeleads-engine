"""Auth hardening: token blacklist + brute-force protection (Redis-backed)."""

import asyncio
import logging
import secrets
import time
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import redis.asyncio as aioredis
import redis.exceptions as redis_exceptions
from fastapi import HTTPException, status

from src.config import settings
from src.utils.crypto import blind_index
from src.utils.logger import email_fingerprint
from src.utils.redis_breaker import request_client

_logger = logging.getLogger("security.auth_hardening")


# ─── Sub-second revocation (cutoff and token issue time in epoch milliseconds) ─
# JWT `iat` is whole seconds, so comparing it with the revoke cutoff rejected a
# login made in the same second as a logout-all. Session tokens also carry
# `iat_ms`; the cutoff is kept at millisecond precision.
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _epoch_ms(dt: datetime) -> int:
    return (dt - _EPOCH) // timedelta(milliseconds=1)


def token_issued_ms(payload: dict) -> int:
    """When a token was issued, in epoch ms. Legacy tokens (no iat_ms) count as
    the START of their `iat` second, so a legacy token in the revoke second stays
    revoked, as before. A present-but-malformed iat_ms raises ValueError."""
    iat = payload.get("iat")
    if isinstance(iat, bool) or not isinstance(iat, int):
        raise ValueError("token has no integer iat")
    if "iat_ms" not in payload:
        return iat * 1000
    iat_ms = payload["iat_ms"]
    if isinstance(iat_ms, bool) or not isinstance(iat_ms, int) or iat_ms // 1000 != iat:
        raise ValueError("token iat_ms is malformed")
    return iat_ms


_redis_client: aioredis.Redis | None = None


def _get_redis() -> aioredis.Redis:
    global _redis_client
    if _redis_client is None:
        _redis_client = request_client(settings.REDIS_URL, **settings.redis_request_kwargs())
    return _redis_client


# ─── Token blacklist ──────────────────────────────────────────────────────────


def revocation_unavailable_503() -> HTTPException:
    """Build the 503 response used everywhere a revocation check failed.

    Centralised so every TokenBlacklist call site that catches
    ``redis.exceptions.RedisError`` surfaces an identical, parsable
    response — the frontend can match on this status + Retry-After
    header to render a banner instead of a hard logout. Called inside the
    caller's ``except``: the reference id is logged with that Redis error.
    """
    from src.api.errors import RefHTTPException

    ref = uuid.uuid4().hex[:12]
    _logger.warning("auth revocation store unavailable ref=%s", ref, exc_info=True)
    return RefHTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Authentication service temporarily unavailable. Please try again shortly.",
        ref=ref,
        headers={"Retry-After": "30"},
    )


# Redis calls made while the request holds a users row lock get this deadline: a
# stalled Redis must not hold the row, and with it every logout-all, password
# change and recovery queued behind it for that account (Codex).
LOCKED_REDIS_DEADLINE_S = 2


async def under_user_lock(awaitable):
    """Await a Redis call made under a users row lock, bounded by the deadline. A
    timeout answers the retryable 503; the request's transaction is rolled back by
    its session, so nothing staged (a spent second factor) commits."""
    try:
        async with asyncio.timeout(LOCKED_REDIS_DEADLINE_S):
            return await awaitable
    except TimeoutError:
        raise revocation_unavailable_503() from None


async def revoke_in_transaction(db, user_id: str, *, expected_generation: int | None = None):
    """Sign out every session of `user_id` and clear its API key IN THE CALLER'S
    transaction: one UPDATE moves the cutoff forward (never back), bumps the
    credential generation and clears api_key_hash, so no commit can leave one
    without the others (Codex). With `expected_generation`, it writes only if the
    generation is still that one and returns None otherwise (nothing written).
    The caller commits.

    Takes the users row lock first (FOR NO KEY UPDATE, the lock every other
    lifecycle path takes) and samples the cutoff after it, so a token minted while
    this waited still falls at or before the cutoff (Codex). Nothing is published
    to Redis: the cutoff is read from the committed row (cutoff_revokes),
    so a failed commit can never leave a cutoff that did not happen."""
    from sqlalchemy import func, select, update

    from src.db.models import User

    await db.execute(
        select(User.id).where(User.id == user_id).with_for_update(key_share=True)
    )
    now = datetime.now(UTC)
    where = [User.id == user_id]
    if expected_generation is not None:
        where.append(User.credential_generation == expected_generation)
    return (await db.execute(
        update(User).where(*where).values(
            revoked_at=func.greatest(func.coalesce(User.revoked_at, now), now),
            credential_generation=User.credential_generation + 1,
            api_key_hash=None,  # API-key auth never consults revoked_at
        ).returning(User.revoked_at).execution_options(synchronize_session=False)
    )).scalar_one_or_none()


_RELEASE_CLAIM_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""


class TokenBlacklist:
    """Redis-backed JWT blacklist.

    When a user logs out, the token's jti is added to Redis with a TTL
    matching the token's remaining lifetime.
    """

    _KEY_PREFIX = "bl:jti:"

    @staticmethod
    async def add(jti: str, expires_in_seconds: int) -> None:
        """Blacklist a single JWT by its jti.

        Raises if Redis is unavailable — caller (logout flow) should
        return a 503 rather than silently fail to revoke a token.
        """
        r = _get_redis()
        key = f"{TokenBlacklist._KEY_PREFIX}{jti}"
        await r.setex(key, expires_in_seconds, "1")

    @staticmethod
    async def consume_once(jti: str, expires_in_seconds: int) -> str | None:
        """Atomically claim a jti exactly once (single-use token rotation).

        Uses Redis ``SET key c:<epoch>:<nonce> NX EX ttl``: returns this
        call's claim if THIS call set the key (the token had not been used or
        blacklisted yet), None if the key already existed — a replay, OR a
        second refresh racing the same token concurrently. This closes the check-then-add TOCTOU that
        a separate ``is_blacklisted()`` + ``add()`` leaves open (both racers
        pass the check before either writes). Shares the jti key space with
        ``add``/``is_blacklisted`` so a consumed refresh jti is also seen as
        blacklisted. Raises on Redis error so the caller fails CLOSED (503):
        we must not mint a rotated token when we cannot prove the old one
        was not already consumed.

        Returns this call's claim (truthy), which ``release_claim`` takes to undo
        exactly this claim, or None when the jti was already taken.
        """
        r = _get_redis()
        key = f"{TokenBlacklist._KEY_PREFIX}{jti}"
        # redis-py returns True when the key was set, None when NX failed. The
        # value records WHEN it was consumed, so a later replay can tell a race
        # (recent) from reuse (old) without trusting the replayer (A-5).
        # The nonce makes the claim this request's own, for release_claim.
        claim = f"c:{int(time.time())}:{secrets.token_hex(8)}"
        result = await r.set(key, claim, nx=True, ex=expires_in_seconds)
        return claim if result is not None else None

    @staticmethod
    async def release_claim(jti: str, claim: str) -> bool:
        """Undo `claim` on `jti` if it is still the stored value: a rotation that
        failed before minting anything, so the client's retry is not refused as a
        replay. A logout's marker, or another request's claim, is left alone."""
        r = _get_redis()
        return bool(await r.eval(
            _RELEASE_CLAIM_LUA, 1, f"{TokenBlacklist._KEY_PREFIX}{jti}", claim
        ))

    @staticmethod
    async def claim_snapshot(jti: str) -> tuple[bool, int | None]:
        """(whether the jti is taken at all, when it was consumed) from ONE read,
        so a claim released and retaken between two reads cannot be misjudged.

        The time is None for a jti blacklisted by logout ("1") and one consumed
        before timestamps were recorded; neither may be read as proof of reuse.
        """
        r = _get_redis()
        raw = await r.get(f"{TokenBlacklist._KEY_PREFIX}{jti}")
        if isinstance(raw, bytes):
            raw = raw.decode()
        if isinstance(raw, str) and raw.startswith("c:"):
            stamp = raw[2:].split(":", 1)[0]  # "c:<epoch>" or "c:<epoch>:<nonce>"
            if stamp.isdigit():
                return True, int(stamp)
        return raw is not None, None

    @staticmethod
    async def consumed_at(jti: str) -> int | None:
        """When this jti was consumed, or None if unknown (see claim_snapshot)."""
        return (await TokenBlacklist.claim_snapshot(jti))[1]

    # ─── Session families (A-1 / A-5) ─────────────────────────────────────────
    # Every login mints a family id carried through every rotation of its
    # access/refresh pair. Revoking the family ends that one session everywhere
    # it was copied, without touching the user's other sessions. Held for the
    # longest refresh lifetime plus clock-skew margin, so no token of the
    # family can outlive its revocation.
    _FAMILY_PREFIX = "bl:fam_revoked:"
    FAMILY_REVOCATION_TTL = 7 * 24 * 3600 + 3600

    @staticmethod
    async def revoke_family(fam: str) -> None:
        """Raises on Redis error: the caller must not report a revocation it did not make."""
        r = _get_redis()
        await r.setex(
            f"{TokenBlacklist._FAMILY_PREFIX}{fam}", TokenBlacklist.FAMILY_REVOCATION_TTL, "1"
        )

    @staticmethod
    async def is_family_revoked(fam: str | None) -> bool:
        """Fails CLOSED like is_blacklisted: a Redis error propagates (503)."""
        if not fam:
            return False
        r = _get_redis()
        return bool(await r.exists(f"{TokenBlacklist._FAMILY_PREFIX}{fam}"))

    # ─── Replay grace window (single-use rotation, concurrent clients) ────────
    # Single-use rotation is correct but brittle for a browser: one page load
    # fires many parallel requests, and when several 401 at once the client can
    # present the SAME refresh token twice before the first rotation's cookie has
    # propagated. The loser then gets "already used" and the session dies even
    # though the user did nothing wrong — verified against production, where two
    # concurrent /auth/refresh calls reliably return 200 and 401.
    #
    # So for a SHORT window after a successful rotation we remember what that jti
    # was exchanged for, and hand the same pair back to a replay instead of
    # failing. This is the standard approach (Auth0, Okta) and it does not make
    # rotation a no-op: outside the window a replay still 401s, so a token
    # surfacing later — the actual theft signal — is still caught. The trade-off
    # is bounded and deliberate: a token replayed INSIDE the window receives the
    # same pair the legitimate client already holds, gaining nothing it could not
    # have had by racing the original request.
    _REPLAY_PREFIX = "bl:refresh_replay:"
    REPLAY_GRACE_SECONDS = 30

    @staticmethod
    async def remember_rotation(jti: str, payload: str) -> None:
        """Cache what `jti` was exchanged for, for REPLAY_GRACE_SECONDS."""
        r = _get_redis()
        await r.set(
            f"{TokenBlacklist._REPLAY_PREFIX}{jti}",
            payload,
            ex=TokenBlacklist.REPLAY_GRACE_SECONDS,
        )

    @staticmethod
    async def recall_rotation(jti: str) -> str | None:
        """Return what `jti` was exchanged for, if still inside the window."""
        r = _get_redis()
        return await r.get(f"{TokenBlacklist._REPLAY_PREFIX}{jti}")

    @staticmethod
    async def is_blacklisted(jti: str) -> bool:
        """Return True if this jti has been blacklisted.

        Fails CLOSED on Redis errors. Revocation is a SECURITY BOUNDARY:
        if we cannot verify whether a token has been revoked, we MUST
        NOT serve the request — silently accepting revoked tokens
        during a Redis outage would re-authorize logged-out users and
        any tokens an attacker has stolen since the last revocation.
        The caller (JWT decoder in src/api/auth.py) catches the
        RedisError and surfaces it as 503 so the client distinguishes
        an infrastructure outage from an authentication failure.

        Trade-off vs. the rate-limit / brute-force counters (which
        DO fail open): rate-limiting and lockout counters are
        best-effort defense in depth — losing them temporarily
        weakens the system's resistance to abuse but does not
        unauthorize anyone. Revocation is the opposite: it is the
        primary mechanism that separates "logged in" from "logged
        out", so it must hold even when our infra is unhealthy.
        """
        r = _get_redis()
        key = f"{TokenBlacklist._KEY_PREFIX}{jti}"
        return await r.exists(key) == 1


def cutoff_revokes(revoked_at: datetime | None, issued_at: int, payload: dict | None = None) -> bool:
    """True if a credential issued at `issued_at` (or the payload's iat/iat_ms) falls at
    or before the account's sign-out-everywhere cutoff `revoked_at`.

    Only credentials without a generation (`cg`) are judged this way: access and
    refresh tokens issued before migration 183, and legacy password-reset links.
    Download, export and email-change links without one are refused outright. Pass the COMMITTED users.revoked_at the caller already read
    with its user row: there is no cache in front of it, so a cutoff written in a
    transaction that failed never counts (Codex). Pure; no I/O.

    ``issued <= cutoff`` (not ``<``): a token in the same millisecond as the
    logout-all is ambiguous and is refused; a legacy token without iat_ms counts as
    the start of its second. A malformed issue time is never trusted."""
    try:
        issued_ms = (token_issued_ms(payload) if payload is not None
                     else int(issued_at) * 1000)
    except ValueError:
        return True
    return revoked_at is not None and issued_ms <= _epoch_ms(revoked_at)


# ─── Brute-force protection ───────────────────────────────────────────────────

_LOCKOUT_THRESHOLDS = [
    (5,  1 * 60),    # 5 failures  → 1 min lockout
    (10, 5 * 60),    # 10 failures → 5 min lockout
    (20, 30 * 60),   # 20 failures → 30 min lockout
    (50, 24 * 3600), # 50 failures → 24 hr lockout
]


# Lua: atomically (1) increment the failure counter, (2) refresh its sliding
# TTL, (3) compute the progressive lock duration from the NEW count, and (4)
# write a SEPARATE lock key whose TTL only ever moves UP (monotonic). Doing all
# four in one script is what makes the lockout correct:
#   * The counter and the lock are now DISTINCT keys. The old code derived the
#     lockout straight from the counter, so a count stuck at 5 (the counter only
#     expires via its key TTL, it never decays below a threshold) kept check()
#     returning a lockout for the WHOLE counter TTL — 5 fat-fingered passwords
#     locked an IP for ~24h instead of the documented 1 min, and the progressive
#     1/5/30-min tiers were pure fiction (only the Retry-After header changed).
#   * Monotonic SET (only when the new duration exceeds the lock's remaining
#     TTL) closes the race Codex flagged: a slow low-count request can no longer
#     overwrite — and shorten — a lock a high-count request already set.
#   * INCR+EXPIRE+SET in one script means a crash/interleave can't leave the
#     counter bumped with no lock, nor a lock written from a stale count.
#   KEYS[1] = counter key       KEYS[2] = lock key
#   ARGV[1] = counter TTL (s)   ARGV[2] = lock cap (s, 0 = uncapped)
#   ARGV[3..] = threshold, duration pairs (ascending)
# Returns the new counter value.
# Lua: atomically (1) refuse if either lock key exists (returns {1, pttl}),
# (2) drop expired leases and refuse if the IP or email already has its maximum
# attempts in flight ({2, 0}), else (3) add this attempt's lease to both ({0, 0}).
# KEYS: lock ip, lock email, inflight ip, inflight email.
# ARGV: lease ms, attempt id, max per ip, max per email.
# Lease times come from the Redis clock, so API hosts' clock skew can't reap a
# live lease early. Four keys in one script: fine on a single-shard Redis
# (local, Upstash); a Redis Cluster would need one hash tag over all bf: keys.
_RESERVE_ATTEMPT_LUA = """
for i = 1, 2 do
  local ttl = redis.call('PTTL', KEYS[i])
  if ttl >= 0 then return {1, ttl} end
end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now)
redis.call('ZREMRANGEBYSCORE', KEYS[4], '-inf', now)
if redis.call('ZCARD', KEYS[3]) >= tonumber(ARGV[3]) or redis.call('ZCARD', KEYS[4]) >= tonumber(ARGV[4]) then
  return {2, 0}
end
local expires = now + tonumber(ARGV[1])
redis.call('ZADD', KEYS[3], expires, ARGV[2])
redis.call('ZADD', KEYS[4], expires, ARGV[2])
redis.call('PEXPIRE', KEYS[3], ARGV[1])
redis.call('PEXPIRE', KEYS[4], ARGV[1])
return {0, 0}
"""

# Owner-only release of one attempt's lease from both sets (KEYS: inflight ip,
# inflight email; ARGV: attempt id). Never touches another attempt's member.
_RELEASE_ATTEMPT_LUA = """
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
return 0
"""


_RECORD_FAILURE_LUA = """
local count = redis.call('INCR', KEYS[1])
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[1]))
local cap = tonumber(ARGV[2])
local duration = 0
local i = 3
while i < #ARGV do
    if count >= tonumber(ARGV[i]) then
        duration = tonumber(ARGV[i + 1])
    end
    i = i + 2
end
if cap > 0 and duration > cap then
    duration = cap
end
if duration > 0 then
    local remaining = redis.call('TTL', KEYS[2])
    if remaining < 0 then
        remaining = 0
    end
    if duration > remaining then
        redis.call('SET', KEYS[2], '1', 'EX', duration)
    end
end
return count
"""


# The IP path: the same, and one hash per IP says which account each failure was for. Both
# keys are written and expire together, so what an account's sign-in may forgive never
# outlives, or falls short of, what is in the count.
_RECORD_IP_FAILURE_LUA = """
redis.call('HINCRBY', KEYS[3], table.remove(ARGV), 1)
redis.call('EXPIRE', KEYS[3], tonumber(ARGV[1]))
""" + _RECORD_FAILURE_LUA

# KEYS: IP counter, IP lock, that hash. ARGV: the first threshold, the account.
_FORGIVE_IP_LUA = """
local mine = tonumber(redis.call('HGET', KEYS[3], ARGV[2]) or '0')
redis.call('HDEL', KEYS[3], ARGV[2])
local left = tonumber(redis.call('GET', KEYS[1]) or '0') - mine
if left <= 0 then
    redis.call('DEL', KEYS[1])
elseif mine > 0 then
    redis.call('DECRBY', KEYS[1], mine)
end
if left < tonumber(ARGV[1]) then
    redis.call('DEL', KEYS[2])
end
"""


class BruteForceProtection:
    """Per-IP and per-email progressive lockout.

    Tracks failure counts independently for the client IP and the target
    email so that distributed attacks (many IPs, one email) are also caught.

    The failure COUNTER and the LOCK are deliberately separate keys (see
    _RECORD_FAILURE_LUA): record_failure() increments the counter and, when a
    threshold is crossed, arms a short-lived lock; check() consults ONLY the
    lock. That is what makes the progressive ladder real — the lowest tier now
    releases after 1 min instead of persisting for the counter's whole TTL.
    """

    _KEY_PREFIX = "bf:"
    # Lock keys live under a distinct prefix so they never collide with the
    # counter keys (bf:ip:… / bf:email:…) that drive escalation.
    _LOCK_PREFIX = "bf:lock:"

    # A6: the per-email counter exists to catch distributed attacks (many
    # IPs, one email). But an unauthenticated attacker who knows a victim's
    # email can spray bad passwords from throwaway IPs to drive that email
    # counter to the 24h tier and deny the real user login at will — a
    # cheap, repeatable account-lockout DoS. Cap email-driven lockout at a
    # short ceiling: it still slows distributed guessing, but cannot be
    # weaponised into a long denial of service. The per-IP counter keeps
    # the FULL escalation (incl. 24h) against the actual source of an
    # attack, where a long lockout is the desired outcome.
    _EMAIL_LOCKOUT_CAP_SECONDS = 15 * 60

    # Counter memory windows (sliding — refreshed on each failure). The IP
    # counter remembers for 24h so a persistent single source escalates to the
    # 24h tier; the email counter is kept short (Codex: a long email memory lets
    # a low-traffic attacker hold a victim near-permanently locked).
    _IP_COUNTER_TTL = 24 * 3600
    _EMAIL_COUNTER_TTL = _EMAIL_LOCKOUT_CAP_SECONDS

    @staticmethod
    def _lockout_duration(failures: int, *, is_email: bool = False) -> int:
        """Return lockout seconds for a given failure count (0 = not locked out).

        Pure mirror of the ladder the Lua script applies — used by the tests to
        assert expected durations. The production lock is computed INSIDE
        _RECORD_FAILURE_LUA so the compute+set is atomic; this stays the single
        readable definition of the ladder.
        """
        duration = 0
        for threshold, seconds in _LOCKOUT_THRESHOLDS:
            if failures >= threshold:
                duration = seconds
        if is_email:
            duration = min(duration, BruteForceProtection._EMAIL_LOCKOUT_CAP_SECONDS)
        return duration

    @staticmethod
    def _flat_thresholds() -> list[int]:
        """Flatten _LOCKOUT_THRESHOLDS into [th, sec, th, sec, …] for the Lua ARGV."""
        flat: list[int] = []
        for threshold, seconds in _LOCKOUT_THRESHOLDS:
            flat.extend((threshold, seconds))
        return flat

    @staticmethod
    async def check(ip: str, email: str) -> None:
        """Raise HTTP 429 if either the IP or email is currently locked out.

        Reads ONLY the lock keys (not the counters), so the lockout lasts
        exactly the duration record_failure() armed — not the counter's TTL.
        Retry-After is the lock's real remaining TTL.

        Fails OPEN on Redis errors. Brute-force lockout is best-effort
        defense layered on top of the password hash check; if Redis is
        unavailable we cannot tell whether the caller is locked out, but
        failing CLOSED would 500 every login attempt for the duration
        of the Redis incident — taking real users offline. Failing open
        re-exposes the attack surface for the outage window only, which
        is preferable to a full auth outage.
        """
        r = _get_redis()
        # H3: key on a FULL-LENGTH keyed HMAC of the email (blind_index, 64 hex),
        # never the plaintext — no enumerable address in a Redis key, and no
        # cross-account collision (the 12-char email_fingerprint is for LOGS only).
        # blind_index normalizes (casefold), so the bucket is case-insensitive. The
        # same key is used by record_failure/clear so the three stay consistent.
        ekey = blind_index(email)
        try:
            for key_suffix in [f"ip:{ip}", f"email:{ekey}"]:
                lock_key = f"{BruteForceProtection._LOCK_PREFIX}{key_suffix}"
                ttl = await r.ttl(lock_key)
                # A live lock key returns ttl >= 0 (we always SET … EX). Redis TTL
                # floors to whole seconds, so a key with under 1s left reports 0 —
                # treat ttl >= 0 (key still exists) as locked, NOT just ttl > 0, so
                # the final sub-second of a lock can't leak one early guess (Codex
                # P3). -2 (no key) and the never-written -1 are "not locked".
                if ttl is not None and ttl >= 0:
                    raise HTTPException(
                        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                        detail="Too many failed login attempts. Try again later.",
                        headers={"Retry-After": str(ttl if ttl > 0 else 1)},
                    )
        except redis_exceptions.RedisError as exc:
            _logger.warning(
                "BruteForceProtection.check fail-open: Redis error for ip=%s email_fp=%s: %s",
                ip, email_fingerprint(email), exc,
            )
            return

    # In-flight attempt leases (sorted sets: member = attempt id, score = lease
    # expiry ms). check() then record_failure() is check-then-act: without a
    # lease, a batch of guesses sent at once all pass check() before the first
    # failure is recorded (Codex 2026-12-10). One attempt per email and a few per
    # IP may be between the two; each owns and removes only its own lease.
    _INFLIGHT_PREFIX = "bf:inflight:"
    _MAX_INFLIGHT_PER_EMAIL = 1
    _MAX_INFLIGHT_PER_IP = 5
    _LEASE_MS = 30_000  # far above an admitted attempt (hash slots bound the wait)
    _REDIS_DEADLINE_S = 2

    @staticmethod
    @asynccontextmanager
    async def attempt(ip: str, email: str):
        """check() and reserve an in-flight lease in one atomic step; hold it until
        the attempt's failure or success is recorded (the body), then drop it.

        429 when locked (Retry-After = the lock's TTL) or when this email / IP
        already has an attempt in flight (Retry-After 1). Fails OPEN on Redis
        errors, as check() does: the per-process hash slots still bound the work.
        """
        r = _get_redis()
        ekey = blind_index(email)
        bf = BruteForceProtection
        keys = [
            f"{bf._LOCK_PREFIX}ip:{ip}", f"{bf._LOCK_PREFIX}email:{ekey}",
            f"{bf._INFLIGHT_PREFIX}ip:{ip}", f"{bf._INFLIGHT_PREFIX}email:{ekey}",
        ]
        attempt_id = secrets.token_hex(8)

        async def bounded(coro):
            # shielded calls outlive the request, so each gets its own deadline
            async with asyncio.timeout(bf._REDIS_DEADLINE_S):
                return await coro

        async def release() -> None:
            try:
                await bounded(r.eval(_RELEASE_ATTEMPT_LUA, 2, keys[2], keys[3], attempt_id))
            except (redis_exceptions.RedisError, TimeoutError) as exc:
                # the lease expires on its own after _LEASE_MS
                _logger.warning("BruteForceProtection lease release failed: %s", exc)

        # Shielded: Redis may commit the reservation before a cancelled request
        # sees the reply. On cancellation, release this attempt's (possible) lease
        # once the reservation settles, instead of stranding it for _LEASE_MS.
        reserve = asyncio.ensure_future(bounded(r.eval(
            _RESERVE_ATTEMPT_LUA, 4, *keys,
            bf._LEASE_MS, attempt_id, bf._MAX_INFLIGHT_PER_IP, bf._MAX_INFLIGHT_PER_EMAIL,
        )))
        try:
            state, lock_ms = await asyncio.shield(reserve)
            state, lock_ms = int(state), int(lock_ms)
        except asyncio.CancelledError:
            def _after_reserve(f: asyncio.Future) -> None:
                if not f.cancelled():
                    f.exception()  # retrieved, so an error is not reported as unhandled
                asyncio.ensure_future(release())

            reserve.add_done_callback(_after_reserve)
            raise
        except (redis_exceptions.RedisError, TimeoutError) as exc:
            _logger.warning(
                "BruteForceProtection.attempt fail-open: Redis error for ip=%s email_fp=%s: %s",
                ip, email_fingerprint(email), exc,
            )
            await asyncio.shield(release())  # the script may have run before the error
            state = -1
        if state == 1:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="Too many failed login attempts. Try again later.",
                headers={"Retry-After": str(max(1, -(-lock_ms // 1000)))},
            )
        if state == 2:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="A sign-in for this account is already in progress. Try again in a moment.",
                headers={"Retry-After": "1"},
            )
        try:
            yield
        finally:
            if state == 0:
                await asyncio.shield(release())

    _NOTIFY_THRESHOLD = 10  # Send email after this many failures

    @staticmethod
    async def record_failure(ip: str, email: str) -> None:
        """Increment the IP and email failure counters and arm the lock.

        Both the increment and the (monotonic) lock write happen atomically
        inside _RECORD_FAILURE_LUA — see that script for why counter and lock
        are separate keys. The IP path escalates fully (uncapped, 24h memory);
        the email path caps the lock at _EMAIL_LOCKOUT_CAP_SECONDS to stay a
        speed bump rather than a weaponisable account-lockout DoS.

        Sends a one-time lockout notification email when the email-based
        counter crosses the notification threshold. Best-effort: any
        Redis error is logged and swallowed so the outer login handler
        can still return its normal 401 response instead of 500-ing.
        """
        r = _get_redis()
        ekey = blind_index(email)  # H3: full-length keyed HMAC, never plaintext email
        thresholds = BruteForceProtection._flat_thresholds()
        email_failures = 0
        try:
            # IP: full escalation, 24h counter memory, uncapped lock (cap arg 0).
            await r.eval(
                _RECORD_IP_FAILURE_LUA,
                3,
                f"{BruteForceProtection._KEY_PREFIX}ip:{ip}",
                f"{BruteForceProtection._LOCK_PREFIX}ip:{ip}",
                f"{BruteForceProtection._KEY_PREFIX}by:{ip}",
                BruteForceProtection._IP_COUNTER_TTL,
                0,
                *thresholds,
                ekey,
            )
            # Email: capped lock + short counter memory (anti-DoS).
            email_failures = int(
                await r.eval(
                    _RECORD_FAILURE_LUA,
                    2,
                    f"{BruteForceProtection._KEY_PREFIX}email:{ekey}",
                    f"{BruteForceProtection._LOCK_PREFIX}email:{ekey}",
                    BruteForceProtection._EMAIL_COUNTER_TTL,
                    BruteForceProtection._EMAIL_LOCKOUT_CAP_SECONDS,
                    *thresholds,
                )
            )
        except redis_exceptions.RedisError as exc:
            _logger.warning(
                "BruteForceProtection.record_failure skipped (Redis error) ip=%s email_fp=%s: %s",
                ip, email_fingerprint(email), exc,
            )
            return

        # Send lockout notification once when threshold is first crossed.
        # Reachable from a single IP now: check() only blocks while the short
        # lock is live, so once it expires record_failure() runs again and the
        # email counter keeps climbing toward _NOTIFY_THRESHOLD.
        if email_failures == BruteForceProtection._NOTIFY_THRESHOLD:
            dedup_key = f"{BruteForceProtection._KEY_PREFIX}notified:{ekey}"
            try:
                already_sent = await r.get(dedup_key)
                if not already_sent:
                    await r.setex(dedup_key, 24 * 3600, "1")
                else:
                    return
            except redis_exceptions.RedisError as exc:
                _logger.warning(
                    "Lockout notification dedup check failed (Redis error) email_fp=%s: %s",
                    email_fingerprint(email), exc,
                )
                return
            try:
                from src.api.task_publish import publish
                from src.utils.crypto import seal_task_args
                from src.workers.delivery import deliver_lockout_notification
                sealed = seal_task_args(
                    {"email": email, "failure_count": email_failures, "ip": ip}
                )
                await publish(lambda: deliver_lockout_notification.delay(sealed=sealed))
            except Exception as notify_exc:
                    # L10 (full-SaaS review): never let notification
                    # failure affect auth flow — but DO log it. The
                    # previous `except Exception: pass` swallowed
                    # legitimate coding errors (typo in function
                    # name, import error) as well as the intended
                    # transient email failures, making regressions
                    # invisible until the notification simply
                    # stopped firing in production.
                    import logging
                    logging.getLogger("auth.lockout").warning(
                        "Lockout notification failed for email_fp=%s: %s",
                        email_fingerprint(email),
                        f"{type(notify_exc).__name__}: {notify_exc}"[:200],
                    )

    @staticmethod
    async def clear(ip: str, email: str) -> None:
        """Forgive this account's failures on successful login, and only this account's.

        The IP keeps what it failed on OTHER accounts: signing in to one's own must not
        wipe the count of guesses at everyone else's.

        Must delete the lock keys too (Codex): otherwise a user who failed,
        got locked, then succeeded on the next allowed attempt would stay
        locked for the remainder of the armed lock TTL despite a valid login.
        The IP's lock goes once what is left no longer earns one.

        Best-effort — if Redis is unavailable the stale keys just decay via
        their own TTLs. Failing the login because the keys could not be cleared
        would be a worse user experience.
        """
        r = _get_redis()
        ekey = blind_index(email)  # H3: must match check()/record_failure()
        try:
            await r.delete(
                f"{BruteForceProtection._KEY_PREFIX}email:{ekey}",
                f"{BruteForceProtection._LOCK_PREFIX}email:{ekey}",
            )
            await r.eval(
                _FORGIVE_IP_LUA,
                3,
                f"{BruteForceProtection._KEY_PREFIX}ip:{ip}",
                f"{BruteForceProtection._LOCK_PREFIX}ip:{ip}",
                f"{BruteForceProtection._KEY_PREFIX}by:{ip}",
                _LOCKOUT_THRESHOLDS[0][0],
                ekey,
            )
        except redis_exceptions.RedisError as exc:
            _logger.warning(
                "BruteForceProtection.clear skipped (Redis error) ip=%s email_fp=%s: %s",
                ip, email_fingerprint(email), exc,
            )


class MfaFailureGuard:
    """Per-account lockout for second-factor guesses (audit 2026-09-25, A-3).

    The minute-bucket rate limit alone let an attacker who already holds the
    password guess ~14,000 TOTP codes a day with three valid at any moment,
    about a 4% daily success rate, and never be locked out. Five failures
    within an hour now lock verification for the account for 15 minutes, and
    a locked account is refused even for a correct code. A success clears it.

    Keyed by user id, never IP: IP keys are not load-bearing in production
    (F-01). Fails OPEN on Redis errors, like BruteForceProtection above: it is
    defence in depth, and the per-user rate limit still applies.
    """

    _FAIL_PREFIX = "mfa_fail:"
    _LOCK_PREFIX = "mfa_lock:"
    MAX_FAILURES = 5
    FAILURE_WINDOW_SECONDS = 3600
    LOCK_SECONDS = 900

    @staticmethod
    async def ensure_not_locked(user_id: str) -> None:
        try:
            ttl = await _get_redis().ttl(f"{MfaFailureGuard._LOCK_PREFIX}{user_id}")
        except redis_exceptions.RedisError as exc:
            _logger.warning("MfaFailureGuard.ensure_not_locked fail-open (Redis error): %s", exc)
            return
        if ttl and ttl > 0:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="Too many incorrect codes. Try again later.",
                headers={"Retry-After": str(ttl)},
            )

    # One atomic step: count the failure, keep the window sliding, and lock at
    # the threshold. Separate calls could leave a counter with no expiry after a
    # partial failure, locking an account on failures spread over days (Codex).
    _RECORD_FAILURE_LUA = """
    local n = redis.call('INCR', KEYS[1])
    if n == 1 then
        -- A fixed window from the FIRST failure: failures an hour apart must
        -- not accumulate into a lock over several hours (Codex).
        redis.call('EXPIRE', KEYS[1], tonumber(ARGV[1]))
    end
    if n >= tonumber(ARGV[2]) then
        redis.call('SETEX', KEYS[2], tonumber(ARGV[3]), '1')
        redis.call('DEL', KEYS[1])
    end
    return n
    """

    @staticmethod
    async def record_failure(user_id: str) -> None:
        try:
            await _get_redis().eval(
                MfaFailureGuard._RECORD_FAILURE_LUA,
                2,
                f"{MfaFailureGuard._FAIL_PREFIX}{user_id}",
                f"{MfaFailureGuard._LOCK_PREFIX}{user_id}",
                MfaFailureGuard.FAILURE_WINDOW_SECONDS,
                MfaFailureGuard.MAX_FAILURES,
                MfaFailureGuard.LOCK_SECONDS,
            )
        except redis_exceptions.RedisError as exc:
            _logger.warning("MfaFailureGuard.record_failure skipped (Redis error): %s", exc)

    @staticmethod
    async def clear(user_id: str) -> None:
        """After a verified factor. Drops the lock too: a concurrent wrong guess
        may have created one after this request passed ensure_not_locked, and a
        user who just proved the factor must not be left locked out (Codex)."""
        try:
            await _get_redis().delete(
                f"{MfaFailureGuard._FAIL_PREFIX}{user_id}",
                f"{MfaFailureGuard._LOCK_PREFIX}{user_id}",
            )
        except redis_exceptions.RedisError as exc:
            _logger.warning("MfaFailureGuard.clear skipped (Redis error): %s", exc)
