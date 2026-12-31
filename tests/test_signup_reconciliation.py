"""Signup reconciliation (launch gate A): an account the client never saw created.

Verifying the emailed link creates the account and spends the link in one commit. When
that answer never reaches the client (its own or a proxy's timeout, a 503 after a lost
commit acknowledgement), the server-side state is exactly what a completed verify
leaves, so each test below verifies once and DISCARDS the answer, as such a client
would. Its retry of the same link must say the address is verified and to sign in,
never that the link is invalid, and must never create, change or sign in anything.

Real Postgres and Redis; links minted with the server's own minter.
"""
import asyncio
import importlib.util
import pathlib
import re
import secrets
import uuid

import pytest
from httpx import AsyncClient
from sqlalchemy import delete, func, select, text

from src.api.routes.auth_helpers.registration import _ALREADY_VERIFIED
from src.api.routes.auth_helpers.tokens import _mint_verify_token
from src.config import settings
from src.config.constants import LEGAL_DOCUMENT_VERSIONS
from src.db import PendingRegistration, User
from src.db.models import UserSession
from src.utils.crypto import blind_index

# Made per run, never stored: one upper, lower, digit and symbol plus random tail.
_PASSWORD = "Aa1!" + secrets.token_urlsafe(16)
_OTHER_PASSWORD = "Bb2!" + secrets.token_urlsafe(16)
_GENERIC = "Invalid or expired verification link."
_CURRENT = {
    "accepted_terms_version": LEGAL_DOCUMENT_VERSIONS["terms"],
    "accepted_privacy_version": LEGAL_DOCUMENT_VERSIONS["privacy"],
}


@pytest.fixture
async def link(client: AsyncClient, db, monkeypatch):
    """Sign up an address and return (email, a verify body for its emailed link)."""
    monkeypatch.setattr(settings, "EMAIL_VERIFICATION_ENABLED", True)
    email = f"recon_{uuid.uuid4().hex[:10]}@test.bridgeleads.io"
    assert (await client.post("/auth/register", json={"email": email, **_CURRENT})).status_code == 200
    try:
        yield email, await _verify_body(db, email)
    finally:
        await db.execute(delete(PendingRegistration).where(
            PendingRegistration.email_hmac == blind_index(email)))
        await db.commit()


async def _verify_body(db, email: str, *, newest: bool = True) -> dict:
    rows = (await db.execute(select(PendingRegistration).where(
        PendingRegistration.email_hmac == blind_index(email))
        .order_by(PendingRegistration.created_at))).scalars().all()
    pending = rows[-1] if newest else rows[0]
    return {"token": _mint_verify_token(pending.id, pending.expires_at),
            "new_password": _PASSWORD, "first_name": "Recon", "last_name": "Ciled", **_CURRENT}


async def _account(db, email: str):
    await db.rollback()  # what is committed now
    return (await db.execute(select(User).where(User.email_hmac == blind_index(email))
                             .execution_options(populate_existing=True))).scalar_one_or_none()


async def _sessions(db, user_id: str) -> int:
    await db.rollback()
    return (await db.execute(select(func.count()).select_from(UserSession)
                             .where(UserSession.user_id == user_id))).scalar_one()


def _pending_id(body: dict) -> str:
    import jwt
    return jwt.decode(body["token"], options={"verify_signature": False})["sub"]


async def test_a_retry_after_an_unseen_success_is_told_to_sign_in(client, db, link):
    email, body = link
    assert (await client.post("/auth/verify-email", json=body)).status_code == 200  # never seen
    user = await _account(db, email)
    assert user.verified_from_pending_id == _pending_id(body)

    retry = await client.post("/auth/verify-email", json=body)
    assert retry.status_code == 400
    assert retry.json()["detail"] == _ALREADY_VERIFIED
    assert "access_token" not in retry.text
    assert await _sessions(db, user.id) == 1, "a replayed link must sign nothing in"
    login = await client.post("/auth/login", json={"email": email, "password": _PASSWORD})
    assert login.status_code == 200, "the account the client never saw is usable"


async def test_a_retry_with_other_details_changes_nothing(client, db, link):
    email, body = link
    assert (await client.post("/auth/verify-email", json=body)).status_code == 200
    other = {**body, "new_password": _OTHER_PASSWORD, "first_name": "Mallory"}
    retry = await client.post("/auth/verify-email", json=other)
    assert (retry.status_code, retry.json()["detail"]) == (400, _ALREADY_VERIFIED)
    user = await _account(db, email)
    assert user.first_name == "Recon"
    assert (await client.post("/auth/login", json={"email": email, "password": _OTHER_PASSWORD})
            ).status_code == 401
    assert (await client.post("/auth/login", json={"email": email, "password": _PASSWORD})
            ).status_code == 200


async def test_a_retry_after_signing_out_everywhere_signs_nothing_back_in(client, db, link):
    email, body = link
    first = await client.post("/auth/verify-email", json=body)
    auth = {"Authorization": f"Bearer {first.json()['access_token']}"}
    assert (await client.post("/auth/logout-all", headers=auth)).status_code in (200, 204)
    uid = (await _account(db, email)).id  # a rollback expires the row object
    before = await _sessions(db, uid)
    retry = await client.post("/auth/verify-email", json=body)
    assert (retry.status_code, retry.json()["detail"]) == (400, _ALREADY_VERIFIED)
    assert "access_token" not in retry.text
    assert await _sessions(db, uid) == before


async def test_two_simultaneous_verifies_make_one_account_and_tell_the_other_to_sign_in(
        client, db, link):
    email, body = link
    a, b = await asyncio.gather(client.post("/auth/verify-email", json=body),
                                client.post("/auth/verify-email", json=body))
    assert sorted((a.status_code, b.status_code)) == [200, 400]
    loser = a if a.status_code == 400 else b
    assert loser.json()["detail"] == _ALREADY_VERIFIED
    user = await _account(db, email)
    assert await _sessions(db, user.id) == 1


async def test_a_redeem_that_meets_the_link_index_first_is_told_to_sign_in(client, db, link):
    """Two redeems of one link at once may trip either unique index first. Here the
    link is already recorded on an account (under another address, so only the link
    index can fire): the answer is the sign-in one, never a 500."""
    from src.api.auth import hash_password
    from src.utils.crypto import encrypt_field

    email, body = link
    other = f"recon_other_{uuid.uuid4().hex[:8]}@test.bridgeleads.io"
    uid = str(uuid.uuid4())
    await db.execute(text(
        "INSERT INTO users (id, email, email_hmac, password_hash, verified_from_pending_id) "
        "VALUES (:u, :e, :h, :pw, :p)"),
        {"u": uid, "e": encrypt_field(other), "h": blind_index(other),
         "pw": hash_password(_PASSWORD), "p": _pending_id(body)})
    await db.commit()
    try:
        r = await client.post("/auth/verify-email", json=body)
        assert (r.status_code, r.json()["detail"]) == (400, _ALREADY_VERIFIED)
        assert await _account(db, email) is None
    finally:
        await db.execute(delete(User).where(User.id == uid))
        await db.commit()


async def test_a_sibling_link_after_another_link_won_gets_the_generic_answer(
        client, db, link):
    """Only the link that created the account is answered with sign-in: a sibling
    (another signup of the same address) was never redeemed."""
    email, newer = link
    assert (await client.post("/auth/register", json={"email": email, **_CURRENT})).status_code == 200
    older_sibling, winner = await _verify_body(db, email, newest=False), await _verify_body(db, email)
    assert older_sibling["token"] != winner["token"]
    assert (await client.post("/auth/verify-email", json=winner)).status_code == 200
    retry = await client.post("/auth/verify-email", json=older_sibling)
    assert (retry.status_code, retry.json()["detail"]) == (400, _GENERIC)


async def test_a_signed_link_for_no_signup_gets_the_generic_answer(client):
    from datetime import UTC, datetime, timedelta

    body = {"token": _mint_verify_token(str(uuid.uuid4()), datetime.now(UTC) + timedelta(hours=1)),
            "new_password": _PASSWORD, "first_name": "No", "last_name": "One", **_CURRENT}
    r = await client.post("/auth/verify-email", json=body)
    assert (r.status_code, r.json()["detail"]) == (400, _GENERIC)


# ─── Schema: the index, the model and migration 189 ───────────────────────────

def _mig189():
    path = pathlib.Path(__file__).resolve().parents[1] / "alembic" / "versions" / (
        "189_users_verified_from_pending_id.py")
    spec = importlib.util.spec_from_file_location("_mig189", path)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    return mig


def _autocommit():
    from src.db.session import sync_engine
    return sync_engine.connect().execution_options(isolation_level="AUTOCOMMIT")


def _index_row(conn):
    return conn.execute(text(
        "SELECT pg_get_indexdef(i.indexrelid), i.indisvalid FROM pg_index i "
        "JOIN pg_class c ON c.oid = i.indexrelid "
        "WHERE c.relname = 'uq_users_verified_from_pending_id'")).first()


def _has_column(conn) -> bool:
    return conn.execute(text(
        "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'public' "
        "AND table_name = 'users' AND column_name = 'verified_from_pending_id'")).scalar_one() == 1


def test_the_link_index_is_unique_and_partial():
    mig = _mig189()
    with _autocommit() as conn:
        assert _index_row(conn) == (mig._INDEX_DEF, True), "migration 189's index is missing"
        assert _has_column(conn)


def test_migration_189_runs_down_and_up_again_and_reruns_cleanly():
    mig = _mig189()
    with _autocommit() as conn:
        try:
            mig._drop(conn)
            assert not _has_column(conn) and _index_row(conn) is None
            mig._add_columns(conn)
            mig._build_index(conn)
            mig._add_columns(conn)  # restart after the column already exists
            mig._build_index(conn)
            assert _index_row(conn) == (mig._INDEX_DEF, True)
        finally:
            mig._add_columns(conn)
            mig._build_index(conn)
            # Dropping the column took migration 190's grant with it: back to head.
            conn.execute(text("GRANT SELECT (verified_from_pending_id) ON public.users "
                              "TO bridgeleads_purge"))


def test_migration_189_rebuilds_a_same_named_index_of_another_shape():
    mig = _mig189()
    with _autocommit() as conn:
        try:
            conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{mig._INDEX}"))
            conn.execute(text(
                f"CREATE INDEX CONCURRENTLY {mig._INDEX} ON public.users (verified_from_pending_id)"))
            mig._build_index(conn)
            assert _index_row(conn) == (mig._INDEX_DEF, True)
        finally:
            mig._build_index(conn)


def test_migration_189_refuses_a_name_owned_by_something_else():
    mig = _mig189()
    with _autocommit() as conn:
        try:
            conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{mig._INDEX}"))
            conn.execute(text(f"CREATE TABLE public.{mig._INDEX} (id int)"))
            with pytest.raises(RuntimeError, match="not an index on public.users"):
                mig._build_index(conn)
        finally:
            conn.execute(text(f"DROP TABLE IF EXISTS public.{mig._INDEX}"))
            mig._build_index(conn)


def test_the_model_declares_what_the_migration_builds_and_autogenerate_skips_it():
    idx = {i.name: i for i in User.__table__.indexes}["uq_users_verified_from_pending_id"]
    assert idx.unique
    assert [c.name for c in idx.columns] == ["verified_from_pending_id"]
    assert "verified_from_pending_id IS NOT NULL" in str(idx.dialect_options["postgresql"]["where"])
    env = (pathlib.Path(__file__).resolve().parents[1] / "alembic" / "env.py").read_text(encoding="utf-8")
    block = re.search(r"CONCURRENT_INDEXES = \{(.*?)\}", env, re.S).group(1)
    assert '"uq_users_verified_from_pending_id"' in block


# ─── Migration 190: the purge's tombstone checks see the column ──────────────

_PURGE_FUNCTIONS = ("record_deletion_progress", "complete_account_deletion")


def _step190(conn, step: str) -> None:
    from alembic.operations import Operations
    from alembic.runtime.migration import MigrationContext

    path = pathlib.Path(__file__).resolve().parents[1] / "alembic" / "versions" / (
        "190_purge_checks_verified_link.py")
    spec = importlib.util.spec_from_file_location("_mig190", path)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    with Operations.context(MigrationContext.configure(conn)):  # joins the open transaction
        getattr(mig, step)()


def _purge_checks(conn) -> list:
    return conn.execute(text(
        "SELECT p.proname, pg_get_userbyid(p.proowner), p.prosecdef, "
        "position('OR u.verified_from_pending_id IS NOT NULL' in pg_get_functiondef(p.oid)) > 0 "
        "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
        "WHERE n.nspname = 'public' AND p.proname IN ('record_deletion_progress', "
        "'complete_account_deletion') ORDER BY p.proname")).all()


def _purge_reads_the_column(conn) -> bool:
    return conn.execute(text("SELECT has_column_privilege('bridgeleads_purge', 'public.users', "
                             "'verified_from_pending_id', 'SELECT')")).scalar_one()


def test_migration_190_adds_the_check_and_takes_it_back_out():
    from src.db.session import sync_engine

    with_check = [(f, "bridgeleads_purge", True, True) for f in sorted(_PURGE_FUNCTIONS)]
    without = [(f, "bridgeleads_purge", True, False) for f in sorted(_PURGE_FUNCTIONS)]
    with sync_engine.connect() as c:
        tx = c.begin()
        try:
            assert _purge_checks(c) == with_check and _purge_reads_the_column(c)
            _step190(c, "downgrade")
            _step190(c, "downgrade")  # rerun: nothing left to take out
            assert _purge_checks(c) == without and not _purge_reads_the_column(c)
            _step190(c, "upgrade")
            _step190(c, "upgrade")  # rerun: already there
            assert _purge_checks(c) == with_check and _purge_reads_the_column(c)
            assert c.execute(text(  # as 113 asserts: no one left able to act as it
                "SELECT count(*) FROM pg_auth_members WHERE roleid = 'bridgeleads_purge'::regrole "
                "AND (member <> current_user::regrole OR set_option OR inherit_option)")).scalar_one() == 0
        finally:
            tx.rollback()


def test_migration_190_refuses_a_function_it_does_not_know():
    from src.db.session import sync_engine

    with sync_engine.connect() as c:
        tx = c.begin()
        try:
            _step190(c, "downgrade")
            d = c.execute(text("SELECT pg_get_functiondef('public.complete_account_deletion(uuid,uuid)'"
                               "::regprocedure)")).scalar_one()
            c.execute(text("GRANT CREATE ON SCHEMA public TO bridgeleads_purge"))  # rolled back
            c.execute(text("SET LOCAL ROLE bridgeleads_purge"))  # its owner
            # The raw cursor, with no parameters: the body's own % and : stay literal.
            c.connection.cursor().execute(
                d.replace("OR u.referral_code IS NOT NULL", "OR u.timezone IS NOT NULL"))
            c.execute(text("RESET ROLE"))
            with pytest.raises(RuntimeError, match="not the function this migration knows"):
                _step190(c, "upgrade")
        finally:
            tx.rollback()
