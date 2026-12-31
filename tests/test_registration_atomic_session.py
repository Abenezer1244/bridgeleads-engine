"""A new account and its first login session commit together, or not at all.

Failure test 2026-12-13: with no connection pool (production today), registration
committed the user, then opened the session on a second connection. When the database
refused that connection, the client got a 503 for an account that existed, and its
retry got "Registration failed". The session row now joins the account's transaction.

Real Postgres (no mocks): a temporary trigger makes the session insert fail for real.
"""

import uuid

import pytest
from httpx import AsyncClient
from sqlalchemy import delete, func, select, text
from sqlalchemy.exc import DBAPIError

from src.api.routes.auth_helpers.tokens import _mint_verify_token
from src.config import settings
from src.config.constants import LEGAL_DOCUMENT_VERSIONS
from src.db import PendingRegistration, User
from src.db.models import UserSession
from src.utils.crypto import blind_index

_PASSWORD = "SecurePass1!"
_CURRENT = {
    "accepted_terms_version": LEGAL_DOCUMENT_VERSIONS["terms"],
    "accepted_privacy_version": LEGAL_DOCUMENT_VERSIONS["privacy"],
}


def _email() -> str:
    return f"atomic_{uuid.uuid4().hex[:10]}@test.bridgeleads.io"


@pytest.fixture
async def session_insert_fails(db):
    """Every user_sessions insert raises until the test ends."""
    await db.execute(text(
        "CREATE OR REPLACE FUNCTION pg_temp_fail_session_insert() RETURNS trigger "
        "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'session insert refused (test)'; END $$"))
    await db.execute(text(
        "CREATE TRIGGER t_fail_session_insert BEFORE INSERT ON user_sessions "
        "FOR EACH ROW EXECUTE FUNCTION pg_temp_fail_session_insert()"))
    await db.commit()
    try:
        yield
    finally:
        await db.execute(text("DROP TRIGGER IF EXISTS t_fail_session_insert ON user_sessions"))
        await db.execute(text("DROP FUNCTION IF EXISTS pg_temp_fail_session_insert()"))
        await db.commit()


async def _drop_trigger(db) -> None:
    await db.execute(text("DROP TRIGGER IF EXISTS t_fail_session_insert ON user_sessions"))
    await db.commit()


async def _users(db, email: str) -> int:
    await db.rollback()  # read what is committed now
    return (await db.execute(
        select(func.count()).select_from(User).where(User.email_hmac == blind_index(email))
    )).scalar_one()


async def _acceptances(db, email: str) -> int:
    return (await db.execute(text(
        "SELECT count(*) FROM legal_acceptances la JOIN users u ON u.id = la.user_id "
        "WHERE u.email_hmac = :h"), {"h": blind_index(email)})).scalar_one()


async def test_a_failed_session_leaves_no_account_and_the_retry_succeeds(
    client: AsyncClient, db, monkeypatch, session_insert_fails
):
    monkeypatch.setattr(settings, "EMAIL_VERIFICATION_ENABLED", False)
    email = _email()
    body = {"first_name": "Atomic", "last_name": "Signup", "email": email,
            "password": _PASSWORD, **_CURRENT}

    # the suite's client re-raises what the app's generic 500 handler would answer
    with pytest.raises(DBAPIError, match="session insert refused"):
        await client.post("/auth/register", json=body)
    assert await _users(db, email) == 0  # the account rolled back with its session
    assert await _acceptances(db, email) == 0

    await _drop_trigger(db)
    r = await client.post("/auth/register", json=body)  # the retry is a clean first signup
    assert r.status_code == 201
    assert await _users(db, email) == 1
    uid = (await db.execute(select(User.id).where(User.email_hmac == blind_index(email)))).scalar_one()
    sessions = (await db.execute(
        select(func.count()).select_from(UserSession).where(UserSession.user_id == uid))).scalar_one()
    assert sessions == 1


async def test_a_failed_session_at_verify_keeps_the_link_and_creates_nothing(
    client: AsyncClient, db, monkeypatch, session_insert_fails
):
    monkeypatch.setattr(settings, "EMAIL_VERIFICATION_ENABLED", True)
    email = _email()
    try:
        r = await client.post("/auth/register", json={"email": email, **_CURRENT})
        assert r.status_code == 200
        pending = (await db.execute(select(PendingRegistration).where(
            PendingRegistration.email_hmac == blind_index(email)))).scalars().one()
        token = _mint_verify_token(pending.id, pending.expires_at)
        verify = {"token": token, "new_password": _PASSWORD,
                  "first_name": "Atomic", "last_name": "Verify", **_CURRENT}

        with pytest.raises(DBAPIError, match="session insert refused"):
            await client.post("/auth/verify-email", json=verify)
        assert await _users(db, email) == 0
        still = (await db.execute(select(func.count()).select_from(PendingRegistration).where(
            PendingRegistration.email_hmac == blind_index(email)))).scalar_one()
        assert still == 1  # the single-use link was not spent

        await _drop_trigger(db)
        r = await client.post("/auth/verify-email", json=verify)  # the same link now works
        assert r.status_code == 200
        assert await _users(db, email) == 1
    finally:
        await db.execute(delete(PendingRegistration).where(
            PendingRegistration.email_hmac == blind_index(email)))
        await db.commit()
