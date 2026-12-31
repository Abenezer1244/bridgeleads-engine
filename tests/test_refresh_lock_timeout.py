"""A refresh whose database step times out on a lock must not spend the token.

The refresh token is claimed in Redis before its session row is stamped. With the
API's lock_timeout on, that stamp can give up on a held row: the request answers a
retryable 503, and the retry must rotate normally instead of being refused as a
replay (which, past the grace window, burns the whole session). Real Postgres and
Redis throughout; the lock is held from a separate connection.
"""
import asyncio
import time
import uuid

import pytest
from sqlalchemy import text

from src.api.auth import decode_refresh_token
from src.api.middleware.auth_hardening import TokenBlacklist
from src.api.routes.auth_helpers import login
from src.db import session as dbs

_PW = "SecurePass1!"


async def _registered(client) -> dict:
    reg = await client.post("/auth/register", json={
        "first_name": "Rf", "last_name": "Lock",
        "email": f"rlt_{uuid.uuid4().hex[:8]}@test.bridgeleads.io", "password": _PW,
    })
    assert reg.status_code == 201, reg.text
    return reg.json()


def _release_later(holder, seconds: float = 8.0) -> asyncio.Task:
    """Watchdog: an unbounded wait gets the row back and fails on its status."""
    async def _release():
        await asyncio.sleep(seconds)
        await holder.rollback()
    return asyncio.create_task(_release())


async def _claimed(redis_client, refresh_token: str) -> None:
    """Until the winner holds its claim, so the loser surely loses the race."""
    key = f"bl:jti:{decode_refresh_token(refresh_token)['jti']}"
    for _ in range(200):
        if redis_client.exists(key):
            return
        await asyncio.sleep(0.01)
    raise AssertionError("the winner never claimed the token")


async def _refresh(client, token: str):
    return await client.post("/auth/refresh", json={"refresh_token": token})


@pytest.mark.asyncio
async def test_a_refresh_blocked_on_its_session_row_is_retryable_and_the_retry_rotates(
    client, db, api_lock_timeout
):
    tokens = await _registered(client)
    fam = decode_refresh_token(tokens["refresh_token"])["fam"]
    await api_lock_timeout(500)

    async with dbs.AsyncSessionLocal() as holder:
        await holder.execute(
            text("SELECT id FROM user_sessions WHERE id = :f FOR UPDATE"), {"f": fam}
        )
        watchdog = _release_later(holder)
        blocked = await _refresh(client, tokens["refresh_token"])
        watchdog.cancel()
        await holder.rollback()

    assert blocked.status_code == 503, blocked.text
    assert blocked.headers["retry-after"] == "3"

    retry = await _refresh(client, tokens["refresh_token"])
    assert retry.status_code == 200, retry.text
    assert retry.json()["refresh_token"] != tokens["refresh_token"]


@pytest.mark.asyncio
async def test_a_parallel_refresh_while_the_winner_waits_is_told_to_retry_not_401(
    client, db, api_lock_timeout, redis_client
):
    """The loser polls 1.5 s for the winner's pair; a winner still waiting on the
    database has published nothing yet, and may still release its claim."""
    tokens = await _registered(client)
    fam = decode_refresh_token(tokens["refresh_token"])["fam"]
    await api_lock_timeout(3000)

    async with dbs.AsyncSessionLocal() as holder:
        await holder.execute(
            text("SELECT id FROM user_sessions WHERE id = :f FOR UPDATE"), {"f": fam}
        )
        watchdog = _release_later(holder)
        winner = asyncio.create_task(_refresh(client, tokens["refresh_token"]))
        await _claimed(redis_client, tokens["refresh_token"])
        loser = await _refresh(client, tokens["refresh_token"])
        first = await winner
        watchdog.cancel()
        await holder.rollback()

    assert loser.status_code == 503, loser.text
    assert loser.headers["retry-after"] == "3"
    assert first.status_code == 503, first.text

    retry = await _refresh(client, tokens["refresh_token"])
    assert retry.status_code == 200, retry.text


@pytest.mark.asyncio
async def test_a_parallel_refresh_whose_winner_already_gave_up_is_told_to_retry(
    client, db, api_lock_timeout, redis_client, monkeypatch
):
    """The winner times out and releases its claim while the loser is still polling:
    the loser finds neither a pair nor a claim, and the token is usable again."""
    # Only the released-claim path may answer 503 here: with the young-claim path
    # on, a winner slowed past the loser's poll would pass this test the other way.
    monkeypatch.setattr(login, "_ROTATION_IN_FLIGHT_SECONDS", -1)
    # And the loser must really have lost its claim, not taken the token itself after
    # the winner let go (it would then meet the held row and 503 the same way).
    claims: list = []
    real_consume = TokenBlacklist.consume_once

    async def _recorded(jti, ttl):
        claims.append(await real_consume(jti, ttl))
        return claims[-1]

    monkeypatch.setattr(TokenBlacklist, "consume_once", staticmethod(_recorded))
    tokens = await _registered(client)
    fam = decode_refresh_token(tokens["refresh_token"])["fam"]
    await api_lock_timeout(300)  # well inside the loser's 1.5 s poll

    async with dbs.AsyncSessionLocal() as holder:
        await holder.execute(
            text("SELECT id FROM user_sessions WHERE id = :f FOR UPDATE"), {"f": fam}
        )
        watchdog = _release_later(holder)
        winner = asyncio.create_task(_refresh(client, tokens["refresh_token"]))
        await _claimed(redis_client, tokens["refresh_token"])
        loser = await _refresh(client, tokens["refresh_token"])
        first = await winner
        watchdog.cancel()
        await holder.rollback()

    assert first.status_code == 503, first.text
    assert loser.status_code == 503, loser.text
    assert loser.headers["retry-after"] == "3"
    retry = await _refresh(client, tokens["refresh_token"])
    assert retry.status_code == 200, retry.text
    assert [bool(c) for c in claims] == [True, False, True], "winner, loser, retry"


@pytest.mark.asyncio
async def test_a_released_claim_is_only_this_requests_own(redis_client):
    """A logout's blacklist marker, or another request's claim, survives a release."""
    logged_out = f"jti_{uuid.uuid4().hex}"
    await TokenBlacklist.add(logged_out, 60)
    assert await TokenBlacklist.release_claim(logged_out, "c:1:deadbeef") is False
    assert redis_client.get(f"bl:jti:{logged_out}") == "1"

    jti = f"jti_{uuid.uuid4().hex}"
    claim = await TokenBlacklist.consume_once(jti, 60)
    assert claim and await TokenBlacklist.consume_once(jti, 60) is None
    assert await TokenBlacklist.consumed_at(jti) == int(claim.split(":")[1])
    # One read tells the three cases apart: claimed, logged out, free.
    assert await TokenBlacklist.claim_snapshot(jti) == (True, int(claim.split(":")[1]))
    assert await TokenBlacklist.claim_snapshot(logged_out) == (True, None)
    assert await TokenBlacklist.claim_snapshot(f"jti_{uuid.uuid4().hex}") == (False, None)
    assert await TokenBlacklist.release_claim(jti, claim + "x") is False
    assert await TokenBlacklist.release_claim(jti, claim) is True
    assert await TokenBlacklist.consume_once(jti, 60)


@pytest.mark.asyncio
async def test_a_spent_token_is_still_refused_once_rotation_succeeded(
    client, db, redis_client
):
    """Positive control: the release is only for failures. A rotated token replayed
    after the in-flight window is refused as before."""
    tokens = await _registered(client)
    assert (await _refresh(client, tokens["refresh_token"])).status_code == 200
    jti = decode_refresh_token(tokens["refresh_token"])["jti"]
    # Age the claim past the in-flight window; drop the grace-window pair.
    age = login._ROTATION_IN_FLIGHT_SECONDS + 1
    redis_client.set(f"bl:jti:{jti}", f"c:{int(time.time()) - age}:00", ex=600)
    redis_client.delete(f"bl:refresh_replay:{jti}")

    replay = await _refresh(client, tokens["refresh_token"])
    assert replay.status_code == 401, replay.text
