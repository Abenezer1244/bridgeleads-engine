"""Rate limiting R1a (2026-12-12): the limiter counts only admitted requests and answers
with an exact Retry-After; every authenticated request spends a per-user `account` budget
after the Redis revocation checks and before any SQL, and sign-out keeps its own budget.

Real Redis and the real auth dependency (no CurrentUser override)."""
import asyncio
import importlib
import time
import uuid

import pytest
from fastapi import HTTPException
from sqlalchemy import event
from starlette.requests import Request

from src.api.auth import create_secure_token

rl = importlib.import_module("src.api.middleware.rate_limit")
from src.db import session as dbs


def _request(path: str = "/x") -> Request:
    return Request({"type": "http", "method": "GET", "path": path, "headers": [],
                    "client": ("203.0.113.7", 1234)})


@pytest.fixture
def tiny_zone(monkeypatch):
    def make(limit: int, window: int) -> str:
        monkeypatch.setitem(rl._ZONES, "t_tiny", (limit, window))
        return "t_tiny"
    return make


async def test_refused_requests_are_not_counted(tiny_zone, redis_client):
    zone, who = tiny_zone(3, 60), uuid.uuid4().hex
    for _ in range(3):
        await rl.rate_limit(_request(), zone=zone, identifier=who)
    for _ in range(20):
        with pytest.raises(HTTPException) as exc:
            await rl.rate_limit(_request(), zone=zone, identifier=who)
        assert exc.value.status_code == 429
        assert 1 <= int(exc.value.headers["Retry-After"]) <= 60
    assert redis_client.zcard(f"rl:{zone}:{who}") == 3


async def test_retry_after_is_when_a_slot_frees(tiny_zone):
    zone, who = tiny_zone(2, 2), uuid.uuid4().hex
    await rl.rate_limit(_request(), zone=zone, identifier=who)
    await rl.rate_limit(_request(), zone=zone, identifier=who)
    with pytest.raises(HTTPException) as exc:
        await rl.rate_limit(_request(), zone=zone, identifier=who)
    wait = int(exc.value.headers["Retry-After"])
    assert 1 <= wait <= 2
    await asyncio.sleep(wait + 0.1)
    await rl.rate_limit(_request(), zone=zone, identifier=who)  # admitted again


async def test_a_set_the_old_code_overfilled_frees_at_the_right_entry(tiny_zone, redis_client):
    """Old replicas added refused hits too: 5 entries for a limit of 2."""
    zone, who = tiny_zone(2, 60), uuid.uuid4().hex
    key, now = f"rl:{zone}:{who}", time.time()
    redis_client.zadd(key, {f"old-{i}": now - 50 + i for i in range(5)})  # ages 50..46 s
    with pytest.raises(HTTPException) as exc:
        await rl.rate_limit(_request(), zone=zone, identifier=who)
    # A slot frees when entry 3 (index 5-2) leaves: 60 - 47 = 13 s from now.
    assert 12 <= int(exc.value.headers["Retry-After"]) <= 14


async def test_simultaneous_requests_admit_exactly_the_limit(tiny_zone):
    zone, who = tiny_zone(5, 60), uuid.uuid4().hex

    async def one() -> bool:
        try:
            await rl.rate_limit(_request(), zone=zone, identifier=who)
            return True
        except HTTPException:
            return False
    assert sum(await asyncio.gather(*(one() for _ in range(30)))) == 5


def test_fallback_counts_only_admitted_and_says_when():
    rl._fallback_hits.clear()
    now = 1_000.0
    for i in range(3):
        assert rl._fallback_allow("auth:x", 3, 60, now + i) is None
    for _ in range(10):
        assert rl._fallback_allow("auth:x", 3, 60, now + 10) == pytest.approx(50.0)
    assert len(rl._fallback_hits["auth:x"]) == 3
    assert rl._fallback_allow("auth:x", 3, 60, now + 60.5) is None
    rl._fallback_hits.clear()


# ── the per-user account budget, through the real auth dependency ──────────────

@pytest.fixture
def small_account(monkeypatch):
    monkeypatch.setitem(rl._ZONES, "account", (3, 60))
    monkeypatch.setitem(rl._ZONES, "account_logout", (2, 60))
    monkeypatch.setitem(rl._ZONES, "account_logout_all", (2, 60))


@pytest.fixture
def sql_count():
    seen: list[str] = []

    def count(conn, cursor, statement, *a):
        seen.append(statement)
    engine = dbs.async_engine.sync_engine
    event.listen(engine, "before_cursor_execute", count)
    yield seen
    event.remove(engine, "before_cursor_execute", count)


async def test_one_user_is_capped_across_routes_before_any_sql(
        client, starter_token, small_account, sql_count):
    h = {"Authorization": f"Bearer {starter_token}"}
    for path in ("/auth/me", "/jobs", "/scrapers"):
        assert (await client.get(path, headers=h)).status_code == 200
    sql_count.clear()
    resp = await client.get("/notifications", headers=h)
    assert resp.status_code == 429
    assert 1 <= int(resp.headers["retry-after"]) <= 60
    assert sql_count == [], "the refused request reached the database"


async def test_another_user_is_not_affected(client, starter_token, business_token, small_account):
    for _ in range(3):
        await client.get("/auth/me", headers={"Authorization": f"Bearer {starter_token}"})
    resp = await client.get("/auth/me", headers={"Authorization": f"Bearer {business_token}"})
    assert resp.status_code == 200


async def test_an_invalid_token_is_401_not_charged(client, small_account, redis_client):
    for _ in range(5):
        resp = await client.get("/auth/me", headers={"Authorization": "Bearer not-a-jwt"})
        assert resp.status_code == 401
    assert not redis_client.keys("rl:account:*")


async def test_a_blacklisted_token_is_401_not_charged(client, starter_user, small_account,
                                                     redis_client):
    from src.api.auth import decode_secure_token
    from src.api.middleware.auth_hardening import TokenBlacklist
    token = create_secure_token(starter_user.id)
    await TokenBlacklist.add(decode_secure_token(token)["jti"], 3600)
    resp = await client.get("/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert resp.status_code == 401
    assert not redis_client.keys("rl:account:*")


async def test_api_key_and_session_share_the_owner_budget(client, business_user, business_token,
                                                         db, small_account):
    from src.api.auth import generate_api_key
    raw, key_hash = generate_api_key()
    business_user.api_key_hash = key_hash
    db.add(business_user)
    await db.commit()
    for _ in range(2):
        assert (await client.get("/auth/me", headers={"Authorization": f"Bearer {raw}"})).status_code == 200
    assert (await client.get("/auth/me", headers={"Authorization": f"Bearer {business_token}"})).status_code == 200
    assert (await client.get("/auth/me", headers={"Authorization": f"Bearer {raw}"})).status_code == 429


async def test_an_oversized_api_key_is_refused_without_sql(client, sql_count):
    resp = await client.get("/auth/me", headers={"Authorization": "Bearer bl_" + "a" * 500})
    assert resp.status_code == 401
    assert sql_count == []


async def test_a_failed_redis_is_skipped_for_a_while(monkeypatch):
    """Several checks per request must not each wait on a dead Redis."""
    import redis.asyncio as aioredis
    broken = aioredis.from_url("redis://127.0.0.1:1/0")
    calls = 0
    real_eval = broken.eval

    async def counted_eval(*a, **kw):
        nonlocal calls
        calls += 1
        return await real_eval(*a, **kw)
    monkeypatch.setattr(broken, "eval", counted_eval)
    monkeypatch.setattr(rl, "_redis_client", broken)
    monkeypatch.setattr(rl, "_fallback_hits", {})
    for _ in range(10):  # each account check after the first skips Redis
        await rl.rate_limit(_request(), zone="account", identifier=uuid.uuid4().hex)
    assert calls == 1
    await rl.rate_limit(_request(), zone="writes", identifier=uuid.uuid4().hex)
    assert calls == 2  # a route's own check still asks Redis
    monkeypatch.setattr(rl, "_redis_down", (None, 0.0))
    await rl.rate_limit(_request(), zone="account", identifier=uuid.uuid4().hex)
    assert calls == 3  # tried again once the pause is over


def _redis_down(monkeypatch):
    """Redis refusing connections at once: a dead port can take the whole 0.5 s bound
    to fail on some hosts, long enough for the 60 s window to start freeing hits."""
    import redis.exceptions as rexc

    class _Down:
        async def eval(self, *a, **k):
            raise rexc.ConnectionError("Connection refused")
    monkeypatch.setattr(rl, "_redis_client", _Down())
    monkeypatch.setattr(rl, "_redis_down", (None, 0.0))


async def _admitted_until_refused(zone: str, identifier: str, cap: int) -> int:
    """Requests one process admits before its first 429 (which must say when to retry)."""
    for n in range(cap + 1):
        try:
            await rl.rate_limit(_request(), zone=zone, identifier=identifier, bound=0.5)
        except HTTPException as exc:
            assert exc.status_code == 429 and int(exc.headers["Retry-After"]) >= 1
            return n
    raise AssertionError(f"{zone}: more than {cap} admitted")


# The real ceilings (account 300, account_logout 20, account_logout_all 10 per minute),
# shared out per process. Literal values, not the implementation's arithmetic.
@pytest.mark.parametrize(("processes", "shares"), [
    (1, {"account": 300, "account_logout": 20, "account_logout_all": 10}),
    (2, {"account": 150, "account_logout": 10, "account_logout_all": 5}),
    (4, {"account": 75, "account_logout": 5, "account_logout_all": 2}),
])
async def test_without_redis_each_process_enforces_its_share_of_the_ceiling(
        monkeypatch, processes, shares):
    _redis_down(monkeypatch)
    monkeypatch.setattr(rl.settings, "API_PROCESS_COUNT", processes)
    for zone, share in shares.items():
        total = 0
        for _ in range(processes):  # each process keeps its own local counts
            monkeypatch.setattr(rl, "_fallback_hits", {})
            got = await _admitted_until_refused(zone, f"u-{zone}", 300)
            assert got == share
            total += got
        assert total == share * processes


async def test_the_share_is_never_below_one_request(monkeypatch):
    _redis_down(monkeypatch)
    monkeypatch.setattr(rl.settings, "API_PROCESS_COUNT", 20)
    monkeypatch.setattr(rl, "_fallback_hits", {})
    assert await _admitted_until_refused("account_logout_all", "u", 10) == 1


async def test_a_process_restarted_during_an_outage_gets_exactly_one_fresh_share(monkeypatch):
    _redis_down(monkeypatch)
    monkeypatch.setattr(rl.settings, "API_PROCESS_COUNT", 2)
    monkeypatch.setattr(rl, "_fallback_hits", {})
    assert await _admitted_until_refused("account_logout", "u", 20) == 10
    monkeypatch.setattr(rl, "_fallback_hits", {})  # the restart: local counts start over
    assert await _admitted_until_refused("account_logout", "u", 20) == 10
    assert await _admitted_until_refused("account_logout", "u", 20) == 0


async def test_other_fallback_zones_keep_their_whole_limit(monkeypatch):
    # Negative control: only the shared per-account zones are divided.
    _redis_down(monkeypatch)
    monkeypatch.setattr(rl.settings, "API_PROCESS_COUNT", 4)
    monkeypatch.setattr(rl, "_fallback_hits", {})
    assert rl._ZONES["auth"] == (10, 60)
    assert await _admitted_until_refused("auth", "203.0.113.7", 10) == 10


async def test_with_redis_the_whole_ceiling_applies_whatever_the_process_count(
        monkeypatch, tiny_zone):
    monkeypatch.setattr(rl.settings, "API_PROCESS_COUNT", 4)
    monkeypatch.setitem(rl._ZONES, "account_logout", (6, 60))
    assert await _admitted_until_refused("account_logout", uuid.uuid4().hex, 6) == 6


@pytest.mark.parametrize(("value", "expected"), [(1, 1), (2, 2), (4, 4), ("4", 4), (2.0, 2)])
def test_process_count_accepts_positive_whole_numbers(value, expected):
    from src.config.settings import Settings
    assert Settings(API_PROCESS_COUNT=value).API_PROCESS_COUNT == expected


@pytest.mark.parametrize("value", [0, -1, "two", 1.5])
def test_process_count_refuses_anything_else(value):
    from pydantic import ValidationError

    from src.config.settings import Settings
    with pytest.raises(ValidationError):
        Settings(API_PROCESS_COUNT=value)


def test_process_count_defaults_to_two(monkeypatch):
    from src.config.settings import Settings
    monkeypatch.delenv("API_PROCESS_COUNT", raising=False)
    assert Settings(_env_file=None).API_PROCESS_COUNT == 2  # no local .env can override it


async def test_a_command_error_does_not_pause_the_limiter(monkeypatch):
    import redis.exceptions as rexc
    real = rl._get_redis()
    monkeypatch.setattr(rl, "_redis_down", (None, 0.0))

    class _Refusing:
        async def eval(self, *a, **k):
            raise rexc.ResponseError("NOSCRIPT")
    monkeypatch.setattr(rl, "_redis_client", _Refusing())
    await rl.rate_limit(_request(), zone="general", identifier="u")  # fails open, this check only
    monkeypatch.setattr(rl, "_redis_client", real)
    assert rl._redis_down == (None, 0.0)


async def test_a_stalled_limiter_holds_a_request_half_a_second_at_most(
        client, starter_token, monkeypatch):
    """A limiter Redis that accepts and never answers (no socket timeout on this client)."""
    import socket

    import redis.asyncio as aioredis
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(8)
    try:
        stalled = aioredis.from_url(f"redis://127.0.0.1:{srv.getsockname()[1]}/0")
        monkeypatch.setattr(rl, "_redis_client", stalled)
        started = time.monotonic()
        resp = await asyncio.wait_for(  # a regression fails here instead of hanging the run
            client.get("/auth/me", headers={"Authorization": f"Bearer {starter_token}"}), 5)
        assert resp.status_code == 200  # this process's share admits it
        assert time.monotonic() - started < 1.5
    finally:
        srv.close()


# ── sign-out, revoked tokens and download links (Codex R1a review) ────────────

_PW = "SecurePass1!"


async def _register(client) -> dict:
    email = f"rl_{uuid.uuid4().hex[:8]}@test.bridgeleads.io"
    resp = await client.post("/auth/register", json={
        "first_name": "Rate", "last_name": "Limit", "password": _PW, "email": email,
    })
    assert resp.status_code == 201, resp.text
    return {**resp.json(), "email": email}


async def test_signing_out_everywhere_works_after_the_ceiling(client, small_account):
    session = await _register(client)
    h = {"Authorization": f"Bearer {session['access_token']}"}
    for _ in range(3):
        assert (await client.get("/auth/me", headers=h)).status_code == 200
    assert (await client.get("/auth/me", headers=h)).status_code == 429
    assert (await client.post("/auth/logout-all", headers=h)).status_code == 204


async def test_only_logout_all_spends_the_sessions_recovery_budget(client, small_account,
                                                                    redis_client):
    session = await _register(client)
    h = {"Authorization": f"Bearer {session['access_token']}"}
    await client.post("/auth/sessions/revoke-others", headers=h)
    await client.get("/auth/me", headers=h)
    assert not redis_client.keys("rl:account_logout_all:*")


async def test_logout_is_limited_per_session_before_the_database(client, small_account,
                                                                 sql_count):
    session = await _register(client)
    other = (await client.post("/auth/login", json={
        "email": session["email"], "password": _PW})).json()
    body = {"refresh_token": session["refresh_token"]}
    for _ in range(2):
        assert (await client.post("/auth/logout", json=body)).status_code == 204
    sql_count.clear()
    resp = await client.post("/auth/logout", json=body)
    assert resp.status_code == 429
    assert sql_count == []
    # Another session of the same account still signs out.
    assert (await client.post("/auth/logout", json={"refresh_token": other["refresh_token"]})
            ).status_code == 204


async def test_a_revoked_session_whose_marker_was_evicted_is_refused_early_after_once(
        client, small_account, redis_client, sql_count):
    from src.api.auth import decode_secure_token
    from src.api.middleware.auth_hardening import TokenBlacklist
    session = await _register(client)
    token = session["access_token"]
    payload = decode_secure_token(token)
    assert (await client.post("/auth/logout", headers={"Authorization": f"Bearer {token}"})
            ).status_code == 204
    assert redis_client.delete(f"{TokenBlacklist._FAMILY_PREFIX}{payload['fam']}",
                               f"{TokenBlacklist._KEY_PREFIX}{payload['jti']}") == 2  # evicted
    h = {"Authorization": f"Bearer {token}"}
    assert (await client.get("/auth/me", headers=h)).status_code == 401  # the database refuses
    assert redis_client.zcard(f"rl:account:{payload['sub']}") == 1
    sql_count.clear()
    for _ in range(5):
        assert (await client.get("/auth/me", headers=h)).status_code == 401
    assert sql_count == [], "the restored marker should refuse before the database"
    assert redis_client.zcard(f"rl:account:{payload['sub']}") == 1


async def test_a_download_link_spends_the_owner_budget_before_the_database(
        client, starter_user, small_account, sql_count):
    from src.api.download_tokens import mint_download_token
    job_id = str(uuid.uuid4())
    link = mint_download_token(starter_user.id, job_id, cg=starter_user.credential_generation)
    h = {"Authorization": f"Bearer {create_secure_token(starter_user.id)}"}
    for _ in range(3):
        await client.get("/auth/me", headers=h)
    sql_count.clear()
    resp = await client.get(f"/jobs/{job_id}/download", params={"token": link})
    assert resp.status_code == 429
    assert sql_count == []


async def test_the_live_log_stream_start_is_limited_before_the_ownership_read(
        client, starter_token, monkeypatch, sql_count):
    monkeypatch.setitem(rl._ZONES, "sse_start", (1, 60))
    h = {"Authorization": f"Bearer {starter_token}"}
    job_id = str(uuid.uuid4())
    assert (await client.get(f"/jobs/{job_id}/logs", headers=h)).status_code == 404
    sql_count.clear()
    resp = await client.get(f"/jobs/{job_id}/logs", headers=h)
    assert resp.status_code == 429
    assert all("jobs" not in q for q in sql_count)


def test_a_full_fallback_map_refuses_newcomers_until_the_soonest_bucket_expires(monkeypatch):
    monkeypatch.setattr(rl, "_FALLBACK_MAX_KEYS", 3)
    monkeypatch.setattr(rl, "_fallback_hits", {})
    monkeypatch.setattr(rl, "_fallback_full_until", 0.0)
    for i in range(3):
        assert rl._fallback_allow(f"auth:live-{i}", 5, 60, 1_000.0 + i) is None
    looked_up = []

    class _CountingZones(dict):
        def get(self, key, default=None):
            looked_up.append(key)
            return super().get(key, default)
    monkeypatch.setattr(rl, "_ZONES", _CountingZones(rl._ZONES))
    assert rl._fallback_allow("auth:new", 5, 60, 1_010.0) == pytest.approx(50.0)  # 1000 + 60
    scanned = len(looked_up)
    assert rl._fallback_allow("auth:other", 5, 60, 1_020.0) == pytest.approx(40.0)
    assert len(looked_up) == scanned, "a full map was scanned again before anything expired"
    assert rl._fallback_full_until == pytest.approx(1_060.0)
    assert rl._fallback_allow("auth:new", 5, 60, 1_061.0) is None  # the first one expired


async def test_without_redis_a_log_stream_start_is_refused_before_any_query(
        client, starter_token, monkeypatch, sql_count):
    import redis.asyncio as aioredis
    h = {"Authorization": f"Bearer {starter_token}"}
    assert (await client.get("/auth/me", headers=h)).status_code == 200  # auth path warmed
    monkeypatch.setattr(rl, "_redis_client", aioredis.from_url("redis://127.0.0.1:1/0"))
    sql_count.clear()
    resp = await client.get(f"/jobs/{uuid.uuid4()}/logs", headers=h)
    assert resp.status_code == 503 and resp.headers["retry-after"]
    assert all("jobs" not in q for q in sql_count)


@pytest.mark.parametrize("who", ["api_key", "familyless"])
async def test_logout_all_from_a_key_or_a_familyless_token_spends_the_account_budget(
        client, business_user, db, small_account, redis_client, who):
    if who == "api_key":
        from src.api.auth import generate_api_key
        raw, key_hash = generate_api_key()
        business_user.api_key_hash = key_hash
        db.add(business_user)
        await db.commit()
        token = raw
    else:
        token = create_secure_token(business_user.id)
    await client.post("/auth/logout-all", headers={"Authorization": f"Bearer {token}"})
    assert not redis_client.keys("rl:account_logout_all:*")
    assert redis_client.zcard(f"rl:account:{business_user.id}") == 1


async def test_a_revoked_download_link_is_refused_early_after_once(
        client, starter_user, db, small_account, redis_client, sql_count):
    from src.api.download_tokens import mint_download_token
    job_id = str(uuid.uuid4())
    link = mint_download_token(starter_user.id, job_id, cg=starter_user.credential_generation)
    starter_user.credential_generation += 1  # signed out everywhere since the link was sent
    db.add(starter_user)
    await db.commit()
    assert (await client.get(f"/jobs/{job_id}/download", params={"token": link})
            ).status_code == 401
    sql_count.clear()
    for _ in range(3):
        assert (await client.get(f"/jobs/{job_id}/download", params={"token": link})
                ).status_code == 401
    assert sql_count == []
    assert redis_client.zcard(f"rl:account:{starter_user.id}") == 1


async def test_a_browser_refused_by_the_budget_is_told_when_to_retry(
        client, starter_user, small_account):
    from src.api.download_tokens import mint_download_token
    job_id = str(uuid.uuid4())
    link = mint_download_token(starter_user.id, job_id, cg=starter_user.credential_generation)
    h = {"Authorization": f"Bearer {create_secure_token(starter_user.id)}"}
    for _ in range(3):
        await client.get("/auth/me", headers=h)
    resp = await client.get(f"/jobs/{job_id}/download", params={"token": link},
                            headers={"Accept": "text/html"})
    assert resp.status_code == 429 and resp.headers["content-type"].startswith("text/html")
    assert 1 <= int(resp.headers["retry-after"]) <= 60
    assert resp.headers["cache-control"] == "no-store"
