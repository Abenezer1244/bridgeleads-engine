"""Revocation by credential version (users.credential_generation, migration 183).

Every token carries the generation it was granted from (claim "cg"); every
"sign out everywhere" increments the row in the same transaction as the change it
protects. These tests exercise the races the revoked_at timestamp could not close:
a login whose password check finished before a logout-all committed, and tokens
whose issue time is AFTER the revoke cutoff but whose grant predates it. Nothing
in the auth path is replaced; the hash thread is held with a real blocking job.
"""
import uuid

import pyotp
import pytest
from fastapi import HTTPException
from httpx import AsyncClient
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from src.db import User
from src.utils.crypto import blind_index
from src.utils.mfa import _TOTP_INTERVAL
from tests.test_break_glass_login import _challenge, _email, _register_and_enable_mfa
from tests.test_password_hash_offload import _HeldLoginThread, _login, _register


async def _bump_generation(db: AsyncSession, email: str) -> None:
    """Advance ONLY the credential generation: revoked_at is left untouched, so the
    old timestamp check alone would still accept every token."""
    await db.execute(
        update(User).where(User.email_hmac == blind_index(email))
        .values(credential_generation=User.credential_generation + 1)
    )
    await db.commit()


async def test_logout_all_during_queued_verify_refuses_the_login(client: AsyncClient, db: AsyncSession):
    email = await _register(client)
    reg = await client.post("/auth/login", json={"email": email, "password": "SecurePass1!"})
    headers = {"Authorization": f"Bearer {reg.json()['access_token']}"}
    with _HeldLoginThread() as held:
        task = _login(client, email)
        await held.until_queued(1)  # the login has read the row and waits for its verify
        # "Sign out everywhere" commits while the (correct) password is being checked.
        out = await client.post("/auth/logout-all", headers=headers)
        assert out.status_code == 204, out.text
    resp = await task
    # The new token's iat is after the revoke cutoff, so only the version catches it.
    assert resp.status_code == 401, resp.text
    assert "access_token" not in resp.json()


async def test_stale_generation_access_and_refresh_tokens_are_refused(client: AsyncClient, db: AsyncSession):
    email = await _register(client)
    pair = (await client.post("/auth/login", json={"email": email, "password": "SecurePass1!"})).json()
    me = await client.get("/auth/me", headers={"Authorization": f"Bearer {pair['access_token']}"})
    assert me.status_code == 200, me.text  # control: the pair works before the bump

    await _bump_generation(db, email)

    me = await client.get("/auth/me", headers={"Authorization": f"Bearer {pair['access_token']}"})
    assert me.status_code == 401, me.text
    ref = await client.post("/auth/refresh", json={"refresh_token": pair["refresh_token"]})
    assert ref.status_code == 401, ref.text

    # A fresh login is granted the new generation and works.
    fresh = (await client.post("/auth/login", json={"email": email, "password": "SecurePass1!"})).json()
    me = await client.get("/auth/me", headers={"Authorization": f"Bearer {fresh['access_token']}"})
    assert me.status_code == 200, me.text


async def test_stale_generation_mfa_challenge_is_refused(client: AsyncClient, db: AsyncSession, redis_client):
    email = _email()
    secret = await _register_and_enable_mfa(client, redis_client, email)
    mfa_token = await _challenge(client, redis_client, email)

    await _bump_generation(db, email)

    import time
    code = pyotp.TOTP(secret).at((int(time.time()) // _TOTP_INTERVAL + 1) * _TOTP_INTERVAL)
    resp = await client.post("/auth/login/mfa", json={"mfa_token": mfa_token, "code": code})
    assert resp.status_code == 401, resp.text
    assert "access_token" not in resp.json()

    # Control: a challenge issued after the bump redeems with the same code.
    fresh = await _challenge(client, redis_client, email)
    resp = await client.post("/auth/login/mfa", json={"mfa_token": fresh, "code": code})
    assert resp.status_code == 200, resp.text


async def test_break_glass_with_stale_challenge_is_refused(client: AsyncClient, db: AsyncSession, redis_client):
    from tests.test_break_glass_login import _seed_break_glass, _user_id

    email = _email()
    await _register_and_enable_mfa(client, redis_client, email)
    codes = await _seed_break_glass(db, await _user_id(db, email))
    mfa_token = await _challenge(client, redis_client, email)

    await _bump_generation(db, email)

    resp = await client.post("/auth/login/break-glass", json={"mfa_token": mfa_token, "code": codes[0]})
    assert resp.status_code == 401, resp.text
    assert resp.json()["detail"] == "Invalid or expired MFA challenge."

    # Refused before the code was consumed: the same code recovers with a fresh
    # challenge, and the recovery session it mints works.
    fresh = await _challenge(client, redis_client, email)
    resp = await client.post("/auth/login/break-glass", json={"mfa_token": fresh, "code": codes[0]})
    assert resp.status_code == 200, resp.text
    me = await client.get("/auth/me", headers={"Authorization": f"Bearer {resp.json()['access_token']}"})
    assert me.status_code == 200, me.text


async def _generation(db: AsyncSession, email: str) -> int:
    return (await db.execute(
        select(User.credential_generation).where(User.email_hmac == blind_index(email))
    )).scalar_one()


async def test_real_revocation_writers_advance_the_generation(client: AsyncClient, db: AsyncSession):
    email = await _register(client)
    tok = (await client.post("/auth/login", json={"email": email, "password": "SecurePass1!"})).json()
    before = await _generation(db, email)

    out = await client.post("/auth/logout-all", headers={"Authorization": f"Bearer {tok['access_token']}"})
    assert out.status_code == 204, out.text
    after_logout = await _generation(db, email)
    assert after_logout > before

    tok = (await client.post("/auth/login", json={"email": email, "password": "SecurePass1!"})).json()
    ch = await client.post(
        "/auth/change-password",
        headers={"Authorization": f"Bearer {tok['access_token']}"},
        json={"current_password": "SecurePass1!", "new_password": "An0ther-Secure-Pass!"},
    )
    assert ch.status_code == 204, ch.text
    assert await _generation(db, email) > after_logout


async def test_break_glass_lock_timeout_is_retryable_and_spends_nothing(client: AsyncClient, db: AsyncSession, redis_client):
    """A recovery whose cleanup can't get its row locks answers 503, commits nothing
    and leaves the challenge unclaimed, so the very same request then succeeds."""
    from sqlalchemy import text

    from src.db.session import async_engine
    from tests.test_break_glass_login import _seed_break_glass, _user_id

    email = _email()
    await _register_and_enable_mfa(client, redis_client, email)
    uid = await _user_id(db, email)
    codes = await _seed_break_glass(db, uid)
    mfa_token = await _challenge(client, redis_client, email)
    gen = await _generation(db, email)

    async with async_engine.connect() as other:
        await other.begin()
        held = (await other.execute(
            text("SELECT id FROM mfa_backup_codes WHERE user_id = :u FOR UPDATE"), {"u": uid}
        )).all()
        assert held, "enrollment should have created backup codes to lock"
        resp = await client.post("/auth/login/break-glass", json={"mfa_token": mfa_token, "code": codes[0]})
        await other.rollback()
    assert resp.status_code == 503, resp.text
    assert await _generation(db, email) == gen  # nothing committed

    resp = await client.post("/auth/login/break-glass", json={"mfa_token": mfa_token, "code": codes[0]})
    assert resp.status_code == 200, resp.text


async def _wait_for_lock_wait(db: AsyncSession, task) -> None:
    """Until some backend of this database is blocked on a lock (the request)."""
    import asyncio

    from sqlalchemy import text

    for _ in range(500):
        waiting = (await db.execute(text(
            "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid "
            "WHERE NOT l.granted AND a.datname = current_database()"))).scalar()
        await db.commit()
        if waiting:
            return
        if task.done():
            raise AssertionError(f"finished without waiting: {task.result().status_code} {task.result().text}")
        await asyncio.sleep(0.01)
    raise AssertionError("the request never waited on a lock")


async def test_break_glass_waits_for_a_concurrent_revocation_and_refuses(
    client: AsyncClient, db: AsyncSession, redis_client,
):
    """The revocation commits while break-glass waits for the account row: the
    locked re-check sees the new generation and refuses, spending nothing."""
    import asyncio

    from sqlalchemy import text

    from src.db.session import async_engine
    from tests.test_break_glass_login import _seed_break_glass, _user_id

    email = _email()
    await _register_and_enable_mfa(client, redis_client, email)
    uid = await _user_id(db, email)
    codes = await _seed_break_glass(db, uid)
    mfa_token = await _challenge(client, redis_client, email)

    async with async_engine.connect() as other:
        await other.begin()
        await other.execute(text("SELECT 1 FROM users WHERE id = :u FOR UPDATE"), {"u": uid})
        task = asyncio.create_task(client.post(
            "/auth/login/break-glass", json={"mfa_token": mfa_token, "code": codes[0]}))
        await _wait_for_lock_wait(db, task)  # break-glass is blocked on the row
        await other.execute(
            text("UPDATE users SET credential_generation = credential_generation + 1 WHERE id = :u"),
            {"u": uid})
        await other.commit()
    resp = await task
    assert resp.status_code == 401, resp.text
    assert resp.json()["detail"] == "Invalid or expired MFA challenge."

    fresh = await _challenge(client, redis_client, email)
    resp = await client.post("/auth/login/break-glass", json={"mfa_token": fresh, "code": codes[0]})
    assert resp.status_code == 200, resp.text


async def test_refresh_replay_never_hands_back_a_pair_revoked_during_the_wait(
    client: AsyncClient, db: AsyncSession,
):
    """A concurrent refresh loses the jti race and waits for the winner's pair; a
    revocation lands meanwhile. The cached pair (valid tokens, old generation) must
    not be handed back."""
    import asyncio
    import json

    from src.api.auth import create_token_pair, decode_refresh_token
    from src.api.middleware.auth_hardening import TokenBlacklist

    email = await _register(client)
    pair = (await client.post("/auth/login", json={"email": email, "password": "SecurePass1!"})).json()
    claims = decode_refresh_token(pair["refresh_token"])
    assert "cg" in claims
    # The "winner" already claimed this jti, so the request becomes the loser and waits.
    assert await TokenBlacklist.consume_once(claims["jti"], 600)

    task = asyncio.create_task(client.post("/auth/refresh", json={"refresh_token": pair["refresh_token"]}))
    await asyncio.sleep(0.3)  # past the request's up-front checks, inside its 1.5 s wait
    assert not task.done()
    await _bump_generation(db, email)
    stale_access, stale_refresh = create_token_pair(
        claims["sub"], amr=claims["amr"], fam=claims["fam"], cg=claims["cg"])
    await TokenBlacklist.remember_rotation(
        claims["jti"], json.dumps({"access_token": stale_access, "refresh_token": stale_refresh}))
    resp = await task
    assert resp.status_code == 401, resp.text
    assert "access_token" not in resp.json()


async def test_mfa_challenge_claim_is_stored_with_the_factor_and_single_use(
    client: AsyncClient, db: AsyncSession, redis_client,
):
    import time
    import uuid

    from sqlalchemy import text

    from src.api.routes.auth_helpers.tokens import _decode_mfa_challenge_token

    email = _email()
    secret = await _register_and_enable_mfa(client, redis_client, email)
    mfa_token = await _challenge(client, redis_client, email)
    jti = uuid.UUID(_decode_mfa_challenge_token(mfa_token)["jti"])
    step = int(time.time()) // _TOTP_INTERVAL
    resp = await client.post("/auth/login/mfa", json={
        "mfa_token": mfa_token, "code": pyotp.TOTP(secret).at((step + 1) * _TOTP_INTERVAL)})
    assert resp.status_code == 200, resp.text
    assert (await db.execute(
        text("SELECT count(*) FROM mfa_challenge_claims WHERE jti = :j"), {"j": jti})).scalar() == 1

    # The same challenge with another valid factor (an unused backup code) is a
    # replay: refused by the claim, and the code stays unspent.
    from src.db.models import MfaBackupCode
    from src.utils.mfa import generate_backup_codes
    from tests.test_break_glass_login import _user_id

    plain, hashes = generate_backup_codes(1)
    db.add(MfaBackupCode(user_id=await _user_id(db, email), code_hash=hashes[0]))
    await db.commit()
    resp = await client.post("/auth/login/mfa", json={"mfa_token": mfa_token, "code": plain[0]})
    assert resp.status_code == 401, resp.text
    assert resp.json()["detail"] == "Invalid or expired MFA challenge."
    fresh = await _challenge(client, redis_client, email)
    resp = await client.post("/auth/login/mfa", json={"mfa_token": fresh, "code": plain[0]})
    assert resp.status_code == 200, resp.text


async def test_a_challenge_without_a_generation_is_refused(
    client: AsyncClient, db: AsyncSession, redis_client,
):
    """A challenge minted by the previous build (claimed in Redis, no cg) could have
    been redeemed there already: the Postgres claim can't know, so it is refused."""
    import time

    import jwt

    from src.api.routes.auth_helpers.tokens import _decode_mfa_challenge_token
    from src.config import settings

    email = _email()
    secret = await _register_and_enable_mfa(client, redis_client, email)
    payload = _decode_mfa_challenge_token(await _challenge(client, redis_client, email))
    del payload["cg"]
    legacy = jwt.encode(payload, settings.SECRET_KEY, algorithm="HS256")
    # Generation 0 is what a missing claim would count as: refused for being
    # cg-less, not for a mismatch.
    await db.execute(update(User).where(User.email_hmac == blind_index(email))
                     .values(credential_generation=0))
    await db.commit()
    code = pyotp.TOTP(secret).at((int(time.time()) // _TOTP_INTERVAL + 1) * _TOTP_INTERVAL)
    resp = await client.post("/auth/login/mfa", json={"mfa_token": legacy, "code": code})
    assert resp.status_code == 401, resp.text


async def test_clock_skew_cannot_revoke_a_current_generation_token(client: AsyncClient, db: AsyncSession):
    """A revoke cutoff stamped by a container whose clock runs an hour ahead would
    have killed every token issued in that hour; with a version, only the version
    decides."""
    from datetime import UTC, datetime, timedelta


    email = await _register(client)
    pair = (await client.post("/auth/login", json={"email": email, "password": "SecurePass1!"})).json()
    ahead = datetime.now(UTC) + timedelta(hours=1)
    uid = (await db.execute(select(User.id).where(User.email_hmac == blind_index(email)))).scalar_one()
    await db.execute(update(User).where(User.id == uid).values(revoked_at=ahead))
    await db.commit()

    me = await client.get("/auth/me", headers={"Authorization": f"Bearer {pair['access_token']}"})
    assert me.status_code == 200, me.text
    ref = await client.post("/auth/refresh", json={"refresh_token": pair["refresh_token"]})
    assert ref.status_code == 200, ref.text


async def test_a_challenge_for_the_previous_claim_store_is_refused(
    client: AsyncClient, db: AsyncSession, redis_client,
):
    """A challenge minted for the Redis-claimed audience (v1) may already have been
    redeemed there, even with a current generation: the v2 decoder refuses it."""
    import time

    import jwt

    from src.api.routes.auth_helpers.tokens import _decode_mfa_challenge_token
    from src.config import settings

    email = _email()
    secret = await _register_and_enable_mfa(client, redis_client, email)
    payload = _decode_mfa_challenge_token(await _challenge(client, redis_client, email))
    payload["aud"] = "bridgeleads-mfa"
    v1 = jwt.encode(payload, settings.SECRET_KEY, algorithm="HS256")
    code = pyotp.TOTP(secret).at((int(time.time()) // _TOTP_INTERVAL + 1) * _TOTP_INTERVAL)
    resp = await client.post("/auth/login/mfa", json={"mfa_token": v1, "code": code})
    assert resp.status_code == 401, resp.text


async def test_devices_list_shows_a_current_session_under_a_skewed_cutoff(
    client: AsyncClient, db: AsyncSession,
):
    from datetime import UTC, datetime, timedelta


    email = await _register(client)
    pair = (await client.post("/auth/login", json={"email": email, "password": "SecurePass1!"})).json()
    headers = {"Authorization": f"Bearer {pair['access_token']}"}
    uid = (await db.execute(select(User.id).where(User.email_hmac == blind_index(email)))).scalar_one()
    ahead = datetime.now(UTC) + timedelta(hours=1)
    await db.execute(update(User).where(User.id == uid).values(revoked_at=ahead))
    await db.commit()

    listed = await client.get("/auth/sessions", headers=headers)
    assert listed.status_code == 200, listed.text
    assert any(s.get("current") for s in listed.json()), listed.json()


async def test_a_reset_link_is_judged_by_version_not_clock(client: AsyncClient, db: AsyncSession):
    from datetime import UTC, datetime, timedelta

    from src.api.routes.auth_helpers.tokens import _mint_reset_token

    email = await _register(client)
    user = (await db.execute(select(User).where(User.email_hmac == blind_index(email)))).scalar_one()
    uid, gen = str(user.id), user.credential_generation
    ahead = datetime.now(UTC) + timedelta(hours=1)
    await db.execute(update(User).where(User.id == uid).values(revoked_at=ahead))
    await db.commit()

    stale = _mint_reset_token(uid, gen)
    await _bump_generation(db, email)
    resp = await client.post("/auth/reset-password",
                             json={"token": stale, "new_password": "A-brand-new-Pass1!"})
    assert resp.status_code == 400, resp.text  # issued before the revocation

    current = _mint_reset_token(uid, gen + 1)  # after it, under the skewed cutoff
    resp = await client.post("/auth/reset-password",
                             json={"token": current, "new_password": "A-brand-new-Pass1!"})
    assert resp.status_code == 200, resp.text


async def test_a_legacy_reset_link_dies_with_any_revocation_since_versions(
    client: AsyncClient, db: AsyncSession,
):
    """A link without a version counts as generation 0: once the account has been
    revoked by version, it is refused even when its issue time is after the cutoff."""
    from src.api.routes.auth_helpers.tokens import _mint_reset_token

    email = await _register(client)
    uid = str((await db.execute(select(User.id).where(User.email_hmac == blind_index(email))))
              .scalar_one())
    await _bump_generation(db, email)  # revoked by version; revoked_at untouched (NULL)
    legacy = jwt_without_cg(_mint_reset_token(uid, 1))
    resp = await client.post("/auth/reset-password",
                             json={"token": legacy, "new_password": "A-brand-new-Pass1!"})
    assert resp.status_code == 400, resp.text


async def test_a_legacy_reset_link_works_once(client: AsyncClient, db: AsyncSession):
    """Single use by version, not a Redis claim: the reset bumps the generation
    from 0, so the same legacy link is refused the second time."""
    from src.api.routes.auth_helpers.tokens import _mint_reset_token

    email = await _register(client)
    uid = str((await db.execute(select(User.id).where(User.email_hmac == blind_index(email))))
              .scalar_one())
    legacy = jwt_without_cg(_mint_reset_token(uid, 0))
    first = await client.post("/auth/reset-password",
                              json={"token": legacy, "new_password": "A-brand-new-Pass1!"})
    assert first.status_code == 200, first.text
    again = await client.post("/auth/reset-password",
                              json={"token": legacy, "new_password": "Another-new-Pass2!"})
    assert again.status_code == 400, again.text


async def test_a_reset_waits_for_a_concurrent_revocation_and_refuses(client: AsyncClient, db: AsyncSession):
    """A logout-all (or another reset) commits while this reset waits for the
    account row: its link is checked under the lock and refused, password unchanged."""
    import asyncio

    from sqlalchemy import text

    from src.api.routes.auth_helpers.tokens import _mint_reset_token
    from src.db.session import async_engine

    email = await _register(client)
    user = (await db.execute(select(User).where(User.email_hmac == blind_index(email)))).scalar_one()
    uid, gen = str(user.id), user.credential_generation
    link = _mint_reset_token(uid, gen)

    async with async_engine.connect() as other:
        await other.begin()
        await other.execute(text("SELECT 1 FROM users WHERE id = :u FOR UPDATE"), {"u": uid})
        task = asyncio.create_task(client.post(
            "/auth/reset-password", json={"token": link, "new_password": "A-brand-new-Pass1!"}))
        await _wait_for_lock_wait(db, task)
        await other.execute(
            text("UPDATE users SET credential_generation = credential_generation + 1 WHERE id = :u"),
            {"u": uid})
        await other.commit()
    resp = await task
    assert resp.status_code == 400, resp.text
    ok = await client.post("/auth/login", json={"email": email, "password": "SecurePass1!"})
    assert ok.status_code == 200, ok.text  # the old password still works


async def test_a_legacy_session_row_learns_its_generation_at_refresh(client: AsyncClient, db: AsyncSession):
    from datetime import UTC, datetime, timedelta

    from src.db.models import UserSession

    email = await _register(client)
    pair = (await client.post("/auth/login", json={"email": email, "password": "SecurePass1!"})).json()
    uid = (await db.execute(select(User.id).where(User.email_hmac == blind_index(email)))).scalar_one()
    # as if recorded before migration 184
    await db.execute(update(UserSession).where(UserSession.user_id == uid)
                     .values(credential_generation=None))
    await db.commit()
    ref = (await client.post("/auth/refresh", json={"refresh_token": pair["refresh_token"]})).json()

    ahead = datetime.now(UTC) + timedelta(hours=1)
    await db.execute(update(User).where(User.id == uid).values(revoked_at=ahead))
    await db.commit()
    listed = await client.get("/auth/sessions", headers={"Authorization": f"Bearer {ref['access_token']}"})
    assert listed.status_code == 200, listed.text
    assert any(s.get("current") for s in listed.json()), listed.json()


async def _race_a_revocation(db: AsyncSession, uid: str, request):
    """Hold the account row, start `request`, wait until it blocks on the row, then
    commit a revocation (generation bump) ahead of it. Returns its response."""
    import asyncio

    from sqlalchemy import text

    from src.db.session import async_engine

    async with async_engine.connect() as other:
        await other.begin()
        await other.execute(text("SELECT 1 FROM users WHERE id = :u FOR UPDATE"), {"u": uid})
        task = asyncio.create_task(request)
        await _wait_for_lock_wait(db, task)
        await other.execute(
            text("UPDATE users SET credential_generation = credential_generation + 1 WHERE id = :u"),
            {"u": uid})
        await other.commit()
    return await task


async def test_a_password_change_cannot_overwrite_a_concurrent_revocation(
    client: AsyncClient, db: AsyncSession,
):
    email = await _register(client)
    pair = (await client.post("/auth/login", json={"email": email, "password": "SecurePass1!"})).json()
    uid = str((await db.execute(select(User.id).where(User.email_hmac == blind_index(email)))).scalar_one())
    resp = await _race_a_revocation(db, uid, client.post(
        "/auth/change-password",
        json={"current_password": "SecurePass1!", "new_password": "A-brand-new-Pass1!"},
        headers={"Authorization": f"Bearer {pair['access_token']}"}))
    assert resp.status_code == 409, resp.text
    ok = await client.post("/auth/login", json={"email": email, "password": "SecurePass1!"})
    assert ok.status_code == 200, ok.text  # unchanged


async def test_an_api_key_mint_cannot_outlive_a_concurrent_revocation(
    client: AsyncClient, db: AsyncSession, business_user: User,
):
    pair = (await client.post(
        "/auth/login", json={"email": business_user.email, "password": "TestPass123!"})).json()
    resp = await _race_a_revocation(db, str(business_user.id), client.post(
        "/auth/api-key", json={"current_password": "TestPass123!"},
        headers={"Authorization": f"Bearer {pair['access_token']}"}))
    assert resp.status_code == 401, resp.text
    key = (await db.execute(select(User.api_key_hash).where(User.id == business_user.id)
                            .execution_options(populate_existing=True))).scalar_one()
    assert key is None


async def test_a_change_never_adopts_a_generation_its_session_was_not_granted(
    client: AsyncClient, db: AsyncSession,
):
    """Revoked between authentication and the route's own read: the route sees the
    new generation, but the session was authenticated at the old one."""
    from starlette.requests import Request

    from src.api.routes.auth_helpers.password import change_user_password
    from src.api.schemas import PasswordChange
    from src.db.session import AsyncSessionLocal

    email = await _register(client)
    async with AsyncSessionLocal() as route_db:
        authed = (await route_db.execute(
            select(User).where(User.email_hmac == blind_index(email)))).scalar_one()
        await _bump_generation(db, email)  # a logout-all lands now
        request = Request({"type": "http", "method": "POST", "path": "/auth/change-password",
                           "headers": [], "client": ("127.0.0.1", 1)})
        with pytest.raises(HTTPException) as refused:
            await change_user_password(
                PasswordChange(current_password="SecurePass1!", new_password="A-brand-new-Pass1!"),
                request, authed, route_db)
    assert refused.value.status_code == 409
    ok = await client.post("/auth/login", json={"email": email, "password": "SecurePass1!"})
    assert ok.status_code == 200, ok.text


async def test_logout_all_clears_the_api_key_in_the_same_commit(
    client: AsyncClient, db: AsyncSession, business_user: User,
):
    pair = (await client.post(
        "/auth/login", json={"email": business_user.email, "password": "TestPass123!"})).json()
    headers = {"Authorization": f"Bearer {pair['access_token']}"}
    assert (await client.post("/auth/api-key", json={"current_password": "TestPass123!"},
                              headers=headers)).status_code == 201
    assert (await client.post("/auth/logout-all", headers=headers)).status_code == 204
    row = (await db.execute(
        select(User.api_key_hash, User.credential_generation).where(User.id == business_user.id)
        .execution_options(populate_existing=True))).one()
    assert row.api_key_hash is None and row.credential_generation == business_user.credential_generation + 1


async def test_a_revoked_session_cannot_clear_a_fresh_api_key(
    client: AsyncClient, db: AsyncSession, business_user: User,
):
    old = (await client.post(
        "/auth/login", json={"email": business_user.email, "password": "TestPass123!"})).json()
    headers = {"Authorization": f"Bearer {old['access_token']}"}
    assert (await client.post("/auth/api-key", json={"current_password": "TestPass123!"},
                              headers=headers)).status_code == 201
    # the key now stands for the one a fresh session minted after the revocation
    resp = await _race_a_revocation(db, str(business_user.id), client.delete(
        "/auth/api-key", headers=headers))
    assert resp.status_code == 401, resp.text
    key = (await db.execute(select(User.api_key_hash).where(User.id == business_user.id)
                            .execution_options(populate_existing=True))).scalar_one()
    assert key is not None


async def test_mfa_disable_from_a_session_revoked_mid_request_is_refused(
    client: AsyncClient, db: AsyncSession, redis_client,
):
    import time

    email = _email()
    secret = await _register_and_enable_mfa(client, redis_client, email)
    step = int(time.time()) // _TOTP_INTERVAL
    signed_in = await client.post("/auth/login/mfa", json={
        "mfa_token": await _challenge(client, redis_client, email),
        "code": pyotp.TOTP(secret).at((step + 1) * _TOTP_INTERVAL)})
    assert signed_in.status_code == 200, signed_in.text
    uid = str((await db.execute(select(User.id).where(User.email_hmac == blind_index(email)))).scalar_one())
    resp = await _race_a_revocation(db, uid, client.post(
        "/auth/mfa/disable",
        json={"password": "SecurePass1!", "code": pyotp.TOTP(secret).at((step + 2) * _TOTP_INTERVAL)},
        headers={"Authorization": f"Bearer {signed_in.json()['access_token']}"}))
    assert resp.status_code == 401, resp.text
    still = (await db.execute(select(User.mfa_enabled).where(User.id == uid)
                              .execution_options(populate_existing=True))).scalar_one()
    assert still is True


# ── Codex round 5 ──────────────────────────────────────────────────────────────

async def _signed_in(client: AsyncClient, email: str) -> dict[str, str]:
    pair = (await client.post("/auth/login", json={"email": email, "password": "SecurePass1!"})).json()
    return {"Authorization": f"Bearer {pair['access_token']}"}


async def test_an_email_change_link_dies_with_a_sign_out_everywhere(
    client: AsyncClient, db: AsyncSession, monkeypatch,
):
    """The link the request actually emails carries the generation, and a
    sign-out-everywhere after it kills that link."""
    import jwt

    from src.config.settings import settings
    from src.workers import account_emails

    sent: list[str] = []
    # Resend is the external boundary: capture the link instead of sending it, and
    # no key, so nothing else in the flow can send real mail either.
    monkeypatch.setattr(settings, "RESEND_API_KEY", "")
    monkeypatch.setattr(account_emails, "send_email_change_verification",
                        lambda _to, link: sent.append(link))
    email = await _register(client)
    auth = await _signed_in(client, email)
    new = f"moved_{uuid.uuid4().hex[:8]}@test.bridgeleads.io"
    asked = await client.post("/auth/email/change", headers=auth,
                              json={"new_email": new, "current_password": "SecurePass1!"})
    assert asked.status_code == 202, asked.text
    (link,) = sent
    token = link.split("#token=", 1)[1]
    user = (await db.execute(select(User).where(User.email_hmac == blind_index(email)))).scalar_one()
    claims = jwt.decode(token, options={"verify_signature": False})
    assert claims["cg"] == user.credential_generation

    assert (await client.post("/auth/email/confirm",
                              json={"token": jwt_without_cg(token)})).status_code == 400
    assert (await client.post("/auth/logout-all", headers=auth)).status_code == 204
    assert (await client.post("/auth/email/confirm", json={"token": token})).status_code == 400
    still = (await db.execute(select(User.email_hmac).where(User.id == user.id)
                              .execution_options(populate_existing=True))).scalar_one()
    assert still == blind_index(email)


def jwt_without_cg(token: str) -> str:
    import jwt

    from src.config import settings

    payload = jwt.decode(token, options={"verify_signature": False})
    payload.pop("cg")
    return jwt.encode(payload, settings.SECRET_KEY, algorithm="HS256")


async def test_a_break_glass_code_from_an_earlier_enrollment_is_refused(
    client: AsyncClient, db: AsyncSession, redis_client,
):
    from sqlalchemy import text

    from tests.test_break_glass_login import _seed_break_glass, _user_id

    email = _email()
    await _register_and_enable_mfa(client, redis_client, email)
    uid = await _user_id(db, email)
    codes = await _seed_break_glass(db, uid, n=1)
    # MFA turned off and on again after the code was issued (the enrollment instant).
    await db.execute(text("UPDATE users SET mfa_enrolled_at = clock_timestamp() WHERE id = :u"),
                     {"u": uid})
    await db.commit()
    resp = await client.post("/auth/login/break-glass", json={
        "mfa_token": await _challenge(client, redis_client, email), "code": codes[0]})
    assert resp.status_code == 401, resp.text


async def test_enrolling_mfa_revokes_break_glass_codes_left_from_before(
    client: AsyncClient, db: AsyncSession, redis_client,
):
    """An unused code an older build left behind (it never revoked on disable) cannot
    carry into a new enrollment, whatever its timestamps say."""
    from src.db.models import MfaBreakGlassCode
    from tests.test_break_glass_login import _seed_break_glass, _user_id

    email = _email()
    reg = await client.post("/auth/register", json={
        "first_name": "Test", "last_name": "User", "email": email, "password": "SecurePass1!"})
    assert reg.status_code == 201, reg.text
    uid = await _user_id(db, email)
    await _seed_break_glass(db, uid, n=1)  # a leftover from an earlier enrollment
    headers = {"Authorization": f"Bearer {reg.json()['access_token']}"}
    secret = (await client.post("/auth/mfa/setup", headers=headers,
                                json={"current_password": "SecurePass1!"})).json()["secret"]
    enabled = await client.post("/auth/mfa/enable", headers=headers,
                                json={"code": pyotp.TOTP(secret).now()})
    assert enabled.status_code == 200, enabled.text
    left = (await db.execute(select(MfaBreakGlassCode.revoked_at)
                             .where(MfaBreakGlassCode.user_id == uid)
                             .execution_options(populate_existing=True))).scalars().all()
    assert left and all(r is not None for r in left)


async def test_disabling_mfa_revokes_its_break_glass_codes(
    client: AsyncClient, db: AsyncSession, redis_client,
):
    import time

    from src.db.models import MfaBreakGlassCode
    from tests.test_break_glass_login import _seed_break_glass, _user_id

    email = _email()
    secret = await _register_and_enable_mfa(client, redis_client, email)
    uid = await _user_id(db, email)
    await _seed_break_glass(db, uid, n=2)
    from src.db.models import MfaBackupCode
    from src.utils.mfa import generate_backup_codes

    backup, hashes = generate_backup_codes()
    db.add(MfaBackupCode(user_id=uid, code_hash=hashes[0]))
    await db.commit()
    step = int(time.time()) // _TOTP_INTERVAL
    signed_in = (await client.post("/auth/login/mfa", json={
        "mfa_token": await _challenge(client, redis_client, email),
        "code": pyotp.TOTP(secret).at((step + 1) * _TOTP_INTERVAL)})).json()
    off = await client.post(
        "/auth/mfa/disable",
        json={"password": "SecurePass1!", "code": backup[0]},
        headers={"Authorization": f"Bearer {signed_in['access_token']}"})
    assert off.status_code == 204, off.text
    live = (await db.execute(select(MfaBreakGlassCode.id).where(
        MfaBreakGlassCode.user_id == uid, MfaBreakGlassCode.revoked_at.is_(None))
        .execution_options(populate_existing=True))).all()
    assert live == []


async def test_a_restore_from_a_session_revoked_mid_request_is_refused(
    client: AsyncClient, db: AsyncSession,
):
    email = await _register(client)
    auth = await _signed_in(client, email)
    uid = str((await db.execute(select(User.id).where(User.email_hmac == blind_index(email)))).scalar_one())
    resp = await _race_a_revocation(db, uid, client.post(
        "/auth/account/restore", json={"current_password": "SecurePass1!"}, headers=auth))
    assert resp.status_code == 401, resp.text


async def test_the_operator_mfa_reset_is_one_revocation(
    client: AsyncClient, db: AsyncSession, redis_client,
):
    import importlib

    from tests.test_break_glass_login import _seed_break_glass, _user_id

    email = _email()
    await _register_and_enable_mfa(client, redis_client, email)
    uid = await _user_id(db, email)
    await _seed_break_glass(db, uid, n=1)
    before = (await db.execute(select(User.credential_generation).where(User.id == uid)
                               .execution_options(populate_existing=True))).scalar_one()
    assert importlib.import_module("scripts.reset_user_mfa").run(email, "integration test") == 0
    after = (await db.execute(select(User).where(User.id == uid)
                              .execution_options(populate_existing=True))).scalar_one()
    assert after.credential_generation == before + 1
    assert not after.mfa_enabled and after.api_key_hash is None and after.revoked_at is not None


async def test_no_codes_are_issued_against_an_enrollment_time_in_the_future(
    client: AsyncClient, db: AsyncSession, redis_client,
):
    """An enrollment stamped ahead of the database clock would make every new code
    unredeemable: the generator refuses, and the batch already issued stays live."""
    import importlib

    from sqlalchemy import text

    from src.db.models import MfaBreakGlassCode
    from tests.test_break_glass_login import _seed_break_glass, _user_id

    email = _email()
    await _register_and_enable_mfa(client, redis_client, email)
    uid = await _user_id(db, email)
    await _seed_break_glass(db, uid, n=1)
    await db.execute(text("UPDATE users SET mfa_enrolled_at = clock_timestamp() + interval '1 hour' "
                          "WHERE id = :u"), {"u": uid})
    await db.commit()
    script = importlib.import_module("scripts.generate_break_glass")
    assert script.run(email, 2, "integration test", None, False) == 3
    rows = (await db.execute(select(MfaBreakGlassCode.revoked_at)
                             .where(MfaBreakGlassCode.user_id == uid)
                             .execution_options(populate_existing=True))).scalars().all()
    assert rows == [None]
