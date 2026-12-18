"""Sub-second logout-all cutoff: a login right after "sign out everywhere" works,
without letting anything issued before the cutoff survive. Real DB + Redis."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

import src.db.session as _db_session
from src.api.auth import decode_secure_token
from src.api.middleware.auth_hardening import _epoch_ms, cutoff_revokes, revoke_in_transaction
from src.db.models import User


async def revoked(user_id: str, issued_at: int, payload: dict) -> bool:
    """What every caller does: judge against the committed cutoff on the user row."""
    async with _db_session.AsyncSessionLocal() as s:
        cutoff = (await s.execute(select(User.revoked_at).where(User.id == user_id))).scalar_one()
    return cutoff_revokes(cutoff, issued_at, payload)


async def _sign_out_everywhere(user_id: str):
    """What logout-all commits; returns the stored cutoff."""
    async with _db_session.AsyncSessionLocal() as s:
        cutoff = await revoke_in_transaction(s, user_id)
        await s.commit()
    return cutoff


def _token(iat_ms: int, legacy: bool = False) -> dict:
    payload = {"iat": iat_ms // 1000}
    if not legacy:
        payload["iat_ms"] = iat_ms
    return payload


@pytest.mark.asyncio
async def test_cutoff_is_millisecond_precise(starter_user: User) -> None:
    cutoff = await _sign_out_everywhere(starter_user.id)
    c = _epoch_ms(cutoff)
    assert await revoked(starter_user.id, 0, _token(c)), "a token at the cutoff must die"
    assert await revoked(starter_user.id, 0, _token(c - 1)), "a token before the cutoff must die"
    assert not await revoked(starter_user.id, 0, _token(c + 1)), "a token 1 ms later must live"
    # Legacy tokens (no iat_ms) stay conservative: the whole revoke second is dead.
    assert await revoked(starter_user.id, 0, _token(c + 1, legacy=True))
    # Malformed issue times are never trusted.
    for bad in ({"iat": c // 1000, "iat_ms": True}, {"iat": c // 1000, "iat_ms": "x"},
                {"iat": c // 1000 + 5, "iat_ms": c + 1}, {"iat_ms": c + 1}):
        assert await revoked(starter_user.id, 0, bad), bad


@pytest.mark.asyncio
async def test_a_login_in_the_same_second_as_logout_all_works(
    client: AsyncClient, starter_user: User
) -> None:
    login = {"email": starter_user.email, "password": "TestPass123!"}
    for _ in range(5):  # several tries make a same-second login all but certain
        first = (await client.post("/auth/login", json=login)).json()
        auth = {"Authorization": f"Bearer {first['access_token']}"}
        assert (await client.post("/auth/logout-all", headers=auth)).status_code == 204
        fresh = (await client.post("/auth/login", json=login)).json()
        me = await client.get("/auth/me", headers={"Authorization": f"Bearer {fresh['access_token']}"})
        assert me.status_code == 200, "a login after logout-all was rejected"
        assert (await client.get("/auth/me", headers=auth)).status_code == 401
        assert "iat_ms" in decode_secure_token(fresh["access_token"])


@pytest.mark.asyncio
async def test_the_cutoff_never_moves_backward(db: AsyncSession, starter_user: User) -> None:
    later = datetime.now(UTC) + timedelta(minutes=5)  # e.g. stamped by a clock running ahead
    await db.execute(update(User).where(User.id == starter_user.id).values(revoked_at=later))
    await db.commit()
    returned = await _sign_out_everywhere(starter_user.id)
    stored = (await db.execute(
        select(User.revoked_at).where(User.id == starter_user.id)
        .execution_options(populate_existing=True)
    )).scalar_one()
    assert stored == later and returned == later


@pytest.mark.asyncio
async def test_the_committed_cutoff_is_what_counts(db: AsyncSession, starter_user: User) -> None:
    """No cache in front of it: a cutoff written in a transaction that rolls back
    never revokes anything, and a committed one does at once."""
    now_ms = _epoch_ms(datetime.now(UTC))
    async with _db_session.AsyncSessionLocal() as s:
        await revoke_in_transaction(s, starter_user.id)
        await s.rollback()
    assert not await revoked(starter_user.id, 0, _token(now_ms))
    cutoff = await _sign_out_everywhere(starter_user.id)
    assert await revoked(starter_user.id, 0, _token(_epoch_ms(cutoff)))
