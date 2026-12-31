"""Public API keys (src/api/public_keys.py, migration 192). Real Postgres, no mocks."""

from __future__ import annotations

import asyncio
import importlib.util
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from sqlalchemy import select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from src.api import public_keys as pk
from src.api.auth import hash_password
from src.config import settings
from src.db import session as dbs
from src.db.models import ApiKey, User

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def agency_user(db: AsyncSession) -> User:
    """A second tenant with API access (the shared fixtures have one)."""
    user = User(id=str(uuid.uuid4()), email=f"test_{uuid.uuid4().hex[:8]}@test.bridgeleads.io",
                password_hash=hash_password("TestPass123!"),
                plan="agency", records_used=0, records_limit=0)
    db.add(user)
    await db.commit()
    await db.refresh(user)
    return user


@pytest.fixture(autouse=True)
def _fresh_keyring():
    pk.reset_keyring_cache()
    yield
    pk.reset_keyring_cache()


async def _mint(db: AsyncSession, user: User, **kw) -> tuple[ApiKey, str]:
    kw.setdefault("name", "ci")
    kw.setdefault("scopes", ["leads:read"])
    row, token = await pk.mint_key(db, user.id, session_generation=int(user.credential_generation or 0), **kw)
    await db.commit()
    return row, token


# ── format, storage, verification ───────────────────────────────────────────

async def test_mint_returns_the_token_once_and_stores_only_its_hmac(db, business_user):
    row, token = await _mint(db, business_user, scopes=["runs:read", "leads:read"])
    assert pk.parse_key_id(token) == row.key_id
    assert len(token) == pk.TOKEN_LENGTH
    stored = (await db.execute(text(
        "SELECT secret_hash, pepper_version, scopes FROM api_keys WHERE id = :i"), {"i": row.id})).one()
    assert token not in stored.secret_hash and len(stored.secret_hash) == 64
    assert stored.secret_hash == pk.hash_token(token, stored.pepper_version)
    assert stored.scopes == ["leads:read", "runs:read"]
    found = await pk.authenticate(db, token)
    assert found is not None and found.user.id == business_user.id and found.key_id == row.id
    assert found.scopes == {"leads:read", "runs:read"}


@pytest.mark.parametrize("raw", [
    None, "", "bl_" + "a" * 54, "blk_live_", "Bearer x",
    "blk_live_" + "a" * 16 + "_" + "b" * 42,       # one short
    "blk_live_" + "a" * 16 + "_" + "b" * 44,       # one long
    "blk_live_" + "A" * 16 + "_" + "b" * 43,       # key_id must be lowercase base32
    "blk_live_" + "a1" * 8 + "_" + "b" * 43,       # '1' is not base32
    "blk_test_" + "a" * 16 + "_" + "b" * 43,
])
async def test_malformed_tokens_never_reach_the_database(raw):
    assert pk.parse_key_id(raw) is None


async def test_a_wrong_secret_for_a_real_key_id_is_refused(db, business_user):
    row, token = await _mint(db, business_user)
    forged = token[: -43] + ("A" if token[-43] != "A" else "B") + token[-42:]
    assert pk.parse_key_id(forged) == row.key_id
    assert await pk.authenticate(db, forged) is None


async def test_a_key_in_a_log_message_is_redacted(db, business_user):
    from src.utils.logger import _scrub
    _, token = await _mint(db, business_user)
    for line in (f"bad request from key {token} (retrying)", f"credential_{token}",
                 f"x{token}", f'{{"key":"{token}"}}', f"key={token[:30]}"):
        scrubbed = _scrub(line)
        assert "blk_live_" not in scrubbed and pk.parse_key_id(token) not in scrubbed, line
        assert "[REDACTED_API_KEY]" in scrubbed


# ── lifecycle ───────────────────────────────────────────────────────────────

async def test_revoke_kills_only_that_key(db, business_user, starter_user):
    a, ta = await _mint(db, business_user, name="a")
    _, tb = await _mint(db, business_user, name="b")
    assert await pk.revoke_key(db, starter_user.id, a.id, session_generation=0) is False, "another tenant revoked it"
    assert await pk.revoke_key(db, business_user.id, a.id, session_generation=0) is True
    await db.commit()
    assert await pk.revoke_key(db, business_user.id, a.id, session_generation=0) is False
    assert await pk.authenticate(db, ta) is None
    assert await pk.authenticate(db, tb) is not None


async def test_rotate_replaces_the_key_with_the_same_name_and_scopes(db, business_user):
    old, told = await _mint(db, business_user, name="prod", scopes=["usage:read", "leads:read"])
    new, tnew = await pk.rotate_key(db, business_user.id, old.id, session_generation=0)
    await db.commit()
    assert await pk.authenticate(db, told) is None
    got = await pk.authenticate(db, tnew)
    assert got is not None and got.key_id == new.id != old.id
    assert (new.name, sorted(new.scopes)) == ("prod", ["leads:read", "usage:read"])
    with pytest.raises(pk.KeyRefusedError) as again:
        await pk.rotate_key(db, business_user.id, old.id, session_generation=0)
    assert again.value.code == "not_found"


async def test_a_credential_generation_bump_kills_every_key(db, business_user):
    _, token = await _mint(db, business_user)
    await db.execute(update(User).where(User.id == business_user.id)
                     .values(credential_generation=User.credential_generation + 1))
    await db.commit()
    assert await pk.authenticate(db, token) is None
    with pytest.raises(pk.KeyRefusedError) as stale:
        await pk.mint_key(db, business_user.id, name="x", scopes=["leads:read"], session_generation=0)
    assert stale.value.code == "session_revoked"
    await db.rollback()


async def test_a_stale_session_cannot_revoke(db, business_user):
    uid = business_user.id
    row, token = await _mint(db, business_user)
    key_id = row.id
    await db.execute(update(User).where(User.id == uid)
                     .values(credential_generation=User.credential_generation + 1))
    await db.commit()
    with pytest.raises(pk.KeyRefusedError) as stale:
        await pk.revoke_key(db, uid, key_id, session_generation=0)
    assert stale.value.code == "session_revoked"
    await db.rollback()
    revoked = (await db.execute(select(ApiKey.revoked_at).where(ApiKey.id == key_id))).scalar_one()
    assert revoked is None
    assert await pk.revoke_key(db, uid, key_id, session_generation=1) is True


async def test_superseded_keys_free_the_cap_and_cannot_be_rotated(db, business_user):
    uid = business_user.id
    ids = [(await _mint(db, business_user, name=f"k{i}"))[0].id for i in range(pk.MAX_ACTIVE_KEYS)]
    await db.execute(update(User).where(User.id == uid)
                     .values(credential_generation=User.credential_generation + 1))
    await db.commit()
    _, fresh = await pk.mint_key(db, uid, name="after-logout", scopes=["leads:read"],
                                 session_generation=1)
    await db.commit()
    assert await pk.authenticate(db, fresh) is not None
    for key_id in ids:
        with pytest.raises(pk.KeyRefusedError) as dead:
            await pk.rotate_key(db, uid, key_id, session_generation=1)
        assert dead.value.code == "not_found"
        await db.rollback()


async def test_only_a_key_id_collision_is_retried(db, business_user):
    from sqlalchemy.exc import IntegrityError
    ghost = User(id=str(uuid.uuid4()), credential_generation=0)  # no such row: FK violation
    with pytest.raises(IntegrityError, match="foreign key"):
        await pk._insert_key(db, ghost, name="x", scopes=["leads:read"], expires_at=None)
    await db.rollback()


async def test_a_real_key_id_collision_is_retried(db, business_user, monkeypatch):
    """Force one 80-bit collision: the first draw repeats a stored key_id."""
    taken, _ = await _mint(db, business_user, name="first")
    draws = iter([(taken.key_id, "blk_live_" + taken.key_id + "_" + "x" * 43)])
    real = pk._new_token
    monkeypatch.setattr(pk, "_new_token", lambda: next(draws, None) or real())
    row, token = await _mint(db, business_user, name="second")
    assert row.key_id != taken.key_id and await pk.authenticate(db, token) is not None


async def test_listing_rereads_keys_revoked_by_another_session(db, business_user):
    uid = business_user.id
    row, _ = await _mint(db, business_user)
    listed, _ = await pk.list_keys(db, uid)   # held, as a handler would
    await db.commit()
    async with dbs.AsyncSessionLocal() as other:
        assert await pk.revoke_key(other, uid, row.id, session_generation=0)
        await other.commit()
    again, _ = await pk.list_keys(db, uid)
    assert listed and again[0].revoked_at is not None


async def test_expired_inactive_and_deleting_owners_are_refused(db, business_user):
    row, token = await _mint(db, business_user,
                             expires_at=datetime.now(UTC) + timedelta(days=1))
    # The guard trigger freezes expires_at; skip triggers for this one setup write.
    await db.execute(text("SET LOCAL session_replication_role = replica"))
    await db.execute(update(ApiKey).where(ApiKey.id == row.id)
                     .values(expires_at=datetime.now(UTC) - timedelta(seconds=1)))
    await db.commit()
    assert await pk.authenticate(db, token) is None

    _, live = await _mint(db, business_user)
    await db.execute(update(User).where(User.id == business_user.id).values(is_active=False))
    await db.commit()
    assert await pk.authenticate(db, live) is None
    with pytest.raises(pk.KeyRefusedError) as inactive:
        await pk.mint_key(db, business_user.id, name="x", scopes=["leads:read"], session_generation=0)
    assert inactive.value.code == "account_inactive"
    await db.rollback()


async def test_minting_is_refused_for_plans_without_api_access(db, starter_user):
    with pytest.raises(pk.KeyRefusedError) as refused:
        await _mint(db, starter_user)
    assert refused.value.code == "plan"
    await db.rollback()


@pytest.mark.parametrize("name,scopes,code", [
    ("", ["leads:read"], "invalid_name"),
    ("x" * 65, ["leads:read"], "invalid_name"),
    ("bad\x00name", ["leads:read"], "invalid_name"),
    ("ok", [], "invalid_scopes"),
    ("ok", ["leads:read", "admin"], "invalid_scopes"),
])
async def test_invalid_names_and_scopes_are_refused(db, business_user, name, scopes, code):
    with pytest.raises(pk.KeyRefusedError) as refused:
        await pk.mint_key(db, business_user.id, name=name, scopes=scopes, session_generation=0)
    assert refused.value.code == code


async def test_past_or_naive_expiry_is_refused(db, business_user):
    for when in (datetime.now(UTC) - timedelta(seconds=1), datetime.now() + timedelta(days=1)):
        with pytest.raises(pk.KeyRefusedError) as refused:
            await _mint(db, business_user, expires_at=when)
        assert refused.value.code == "invalid_expiry"


async def test_the_cap_counts_only_live_keys(db, business_user):
    uid = business_user.id
    ids = [(await _mint(db, business_user, name=f"k{i}"))[0].id for i in range(pk.MAX_ACTIVE_KEYS)]
    with pytest.raises(pk.KeyRefusedError) as full:
        await _mint(db, business_user, name="one-too-many")
    assert full.value.code == "key_limit"
    await db.rollback()  # expires loaded objects: use the ids taken above
    assert await pk.revoke_key(db, uid, ids[0], session_generation=0)
    await db.commit()
    await pk.mint_key(db, uid, name="fits-again", scopes=["leads:read"], session_generation=0)
    await db.commit()


async def test_listing_shows_only_the_callers_keys(db, business_user, agency_user):
    await _mint(db, business_user, name="mine")
    await _mint(db, agency_user, name="theirs")
    assert [k.name for k in (await pk.list_keys(db, business_user.id))[0]] == ["mine"]


async def test_last_used_is_stamped_at_most_once_per_window(db, business_user):
    row, token = await _mint(db, business_user)
    found = await pk.authenticate(db, token)
    await pk.touch_last_used(db, found)
    await db.commit()
    first = (await db.execute(select(ApiKey.last_used_at).where(ApiKey.id == row.id))).scalar_one()
    await pk.touch_last_used(db, found)
    await db.commit()
    again = (await db.execute(select(ApiKey.last_used_at).where(ApiKey.id == row.id))).scalar_one()
    assert first is not None and again == first


# ── races ───────────────────────────────────────────────────────────────────

async def test_a_mint_racing_a_revoke_everything_waits_and_is_refused(db, business_user):
    """The revoke-everything holds the user row; the mint blocks on it, then sees
    the new generation and refuses instead of minting a key that outlives it."""
    async with dbs.AsyncSessionLocal() as revoker, dbs.AsyncSessionLocal() as minter:
        await revoker.execute(select(User).where(User.id == business_user.id).with_for_update())
        await revoker.execute(update(User).where(User.id == business_user.id)
                              .values(credential_generation=User.credential_generation + 1))
        mint = asyncio.create_task(pk.mint_key(
            minter, business_user.id, name="late", scopes=["leads:read"], session_generation=0))
        await asyncio.sleep(0.5)
        assert not mint.done(), "the mint did not wait for the user-row lock"
        await revoker.commit()
        with pytest.raises(pk.KeyRefusedError) as refused:
            await mint
        assert refused.value.code == "session_revoked"
        await minter.rollback()
    assert (await pk.list_keys(db, business_user.id))[0] == []


async def test_a_session_holding_stale_rows_still_sees_revocations(db, business_user):
    """expire_on_commit=False keeps loaded rows in the identity map; every security
    decision must re-read them (Codex H1)."""
    uid = business_user.id
    _, token = await _mint(db, business_user)
    async with dbs.AsyncSessionLocal() as stale, dbs.AsyncSessionLocal() as other:
        # Keep the loaded User referenced: the identity map holds rows weakly, and a
        # live request keeps its caller's User for the whole request.
        held = await pk.authenticate(stale, token)
        assert held is not None
        await stale.commit()
        await other.execute(update(User).where(User.id == uid)
                            .values(credential_generation=User.credential_generation + 1))
        await other.commit()
        assert await pk.authenticate(stale, token) is None
        with pytest.raises(pk.KeyRefusedError) as refused:
            await pk.mint_key(stale, uid, name="x", scopes=["leads:read"], session_generation=0)
        assert refused.value.code == "session_revoked"
        await stale.rollback()

        await other.execute(update(User).where(User.id == uid).values(is_active=False))
        await other.commit()
        with pytest.raises(pk.KeyRefusedError) as inactive:
            await pk.mint_key(stale, uid, name="x", scopes=["leads:read"], session_generation=1)
        assert inactive.value.code == "account_inactive"
        await stale.rollback()
        assert held is not None  # still referenced through every check above


async def test_concurrent_mints_never_exceed_the_cap(db, business_user):
    for i in range(pk.MAX_ACTIVE_KEYS - 1):
        await _mint(db, business_user, name=f"k{i}")

    async def one(name: str) -> str:
        async with dbs.AsyncSessionLocal() as s:
            try:
                await pk.mint_key(s, business_user.id, name=name, scopes=["leads:read"],
                                  session_generation=0)
                await s.commit()
                return "minted"
            except pk.KeyRefusedError as e:
                await s.rollback()
                return e.code

    outcomes = sorted(await asyncio.gather(one("x"), one("y"), one("z")))
    assert outcomes == ["key_limit", "key_limit", "minted"]
    assert len((await pk.list_keys(db, business_user.id))[0]) == pk.MAX_ACTIVE_KEYS


# ── pepper keyring ──────────────────────────────────────────────────────────

async def test_no_pepper_outside_development_fails_closed(monkeypatch):
    monkeypatch.setattr(settings, "API_KEY_PEPPERS", "")
    monkeypatch.setattr(settings, "ENVIRONMENT", "production")
    with pytest.raises(RuntimeError, match="API_KEY_PEPPERS is not set"):
        pk.hash_token("blk_live_x", "v1")


@pytest.mark.parametrize("peppers,current", [
    ("v1:short", "v1"),
    ("v1:" + "a" * 40 + ",v1:" + "b" * 40, "v1"),
    ("v1:" + "a" * 40, "v2"),
    ("nope:" + "a" * 40, "v1"),
])
async def test_malformed_pepper_config_is_refused(monkeypatch, peppers, current):
    monkeypatch.setattr(settings, "API_KEY_PEPPERS", peppers)
    monkeypatch.setattr(settings, "API_KEY_PEPPER_CURRENT_VERSION", current)
    with pytest.raises(RuntimeError):
        pk.hash_token("blk_live_x", current)


async def test_pepper_rotation_keeps_old_keys_working_until_their_version_is_dropped(
    db, business_user, monkeypatch
):
    v1, v2 = "v1:" + "a" * 40, "v2:" + "b" * 40
    monkeypatch.setattr(settings, "API_KEY_PEPPERS", v1)
    monkeypatch.setattr(settings, "API_KEY_PEPPER_CURRENT_VERSION", "v1")
    old, told = await _mint(db, business_user, name="old")

    monkeypatch.setattr(settings, "API_KEY_PEPPERS", f"{v1},{v2}")
    monkeypatch.setattr(settings, "API_KEY_PEPPER_CURRENT_VERSION", "v2")
    pk.reset_keyring_cache()
    new, tnew = await _mint(db, business_user, name="new")
    assert (old.pepper_version, new.pepper_version) == ("v1", "v2")
    assert await pk.authenticate(db, told) is not None
    assert await pk.authenticate(db, tnew) is not None

    monkeypatch.setattr(settings, "API_KEY_PEPPERS", v2)
    pk.reset_keyring_cache()
    assert await pk.authenticate(db, told) is None
    assert await pk.authenticate(db, tnew) is not None


# ── RLS and grants under the runtime role ───────────────────────────────────

def _migration_192():
    path = Path(__file__).resolve().parents[1] / "alembic" / "versions" / "192_api_keys.py"
    spec = importlib.util.spec_from_file_location("mig192", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _script_api_keys_sql() -> list[str]:
    """The api_keys statements of the two RLS scripts, as the deploy runs them."""
    root = Path(__file__).resolve().parents[1] / "scripts"
    provision = [ln.strip().rstrip(";") for ln in
                 (root / "provision_rls_roles.sql").read_text(encoding="utf-8").splitlines()
                 if not ln.lstrip().startswith("--")
                 and ("ON api_keys" in ln or "api_key_for_auth" in ln)
                 and "bridgeleads_purge" not in ln]  # its own test below
    cutover = (root / "apply_rls_cutover_policies.sql").read_text(encoding="utf-8")
    block = cutover[cutover.index("-- ── api_keys (192)"):cutover.index("-- end api_keys (192)")]
    return provision + [block]


@pytest.mark.parametrize("order", ["roles_first", "migration_first"])
async def test_runtime_roles_see_only_what_they_must(db, business_user, agency_user, order):
    """Replay migration 192 with the runtime roles created before it (it installs the
    grants and policies itself) or after it (the RLS scripts install them, M2), then
    act as each role. One transaction, rolled back."""
    from alembic.operations import Operations
    from alembic.runtime.migration import MigrationContext

    mine, theirs = business_user.id, agency_user.id
    await db.commit()  # the fixtures' refresh left a read open on users; DROP TABLE waits on it
    mig = _migration_192()
    roles = ("bridgeleads_app", "bridgeleads_system")

    def make_roles(conn) -> None:
        for r in roles:
            conn.execute(text(
                f"DO $r$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{r}') "
                f"THEN CREATE ROLE {r} NOLOGIN NOBYPASSRLS; END IF; END $r$"))
            conn.execute(text(f"GRANT USAGE ON SCHEMA public TO {r}"))

    with dbs.sync_engine.connect() as conn:
        trans = conn.begin()
        try:
            if order == "migration_first":
                if conn.execute(text("SELECT count(*) FROM pg_roles WHERE rolname = ANY(:r)"),
                                {"r": list(roles)}).scalar_one():
                    pytest.skip("runtime roles already exist in this database")
            else:
                make_roles(conn)
            with Operations.context(MigrationContext.configure(conn)):
                mig.downgrade()
                mig.upgrade()
            if order == "migration_first":
                make_roles(conn)
                for stmt in _script_api_keys_sql():
                    conn.execute(text(stmt))

            def seed(uid: str) -> tuple[str, str]:
                kid = uuid.uuid4().hex[:16].translate(str.maketrans("0189", "abcd"))
                row = conn.execute(text(
                    "INSERT INTO api_keys (id, user_id, name, key_id, secret_hash, pepper_version,"
                    " scopes, credential_generation) VALUES (gen_random_uuid(), :u, 'k', :k,"
                    " repeat('a', 64), 'v1', '[\"leads:read\"]', 0) RETURNING id"),
                    {"u": uid, "k": kid}).scalar_one()
                return str(row), kid

            def refused(stmt, why: str) -> None:
                conn.execute(text("SAVEPOINT probe"))
                with pytest.raises(Exception, match=why):
                    stmt()
                conn.execute(text("ROLLBACK TO SAVEPOINT probe"))

            def run(sql: str, **p):
                return conn.execute(text(sql), p)

            their_key, their_kid = seed(theirs)
            spare_key, _ = seed(theirs)

            run("SET LOCAL ROLE bridgeleads_app")
            run("SELECT set_config('app.current_user_id', :u, true)", u=mine)
            own_key, _ = seed(mine)
            # Tenant-scoped reads; the one pre-tenant lookup is the definer function.
            assert run("SELECT count(*) FROM api_keys").scalar_one() == 1
            assert run("SELECT count(*) FROM api_keys WHERE id = :i", i=their_key).scalar_one() == 0
            found = run("SELECT user_id::text FROM public.api_key_for_auth(:k)", k=their_kid).all()
            assert [r[0] for r in found] == [theirs]
            assert run("UPDATE api_keys SET revoked_at = now() WHERE id = :i",
                       i=their_key).rowcount == 0
            assert run("UPDATE api_keys SET revoked_at = now() WHERE id = :i",
                       i=own_key).rowcount == 1
            refused(lambda: run("UPDATE api_keys SET revoked_at = NULL WHERE id = :i", i=own_key),
                    "stays revoked")
            refused(lambda: seed(theirs), "row-level security")
            refused(lambda: run("UPDATE api_keys SET secret_hash = repeat('b', 64) WHERE id = :i",
                                i=own_key), "permission denied")
            refused(lambda: run("UPDATE api_keys SET user_id = :t WHERE id = :i",
                                t=theirs, i=own_key), "permission denied")
            refused(lambda: run("DELETE FROM api_keys WHERE id = :i", i=own_key),
                    "permission denied")

            run("RESET ROLE")
            run("SET LOCAL ROLE bridgeleads_system")
            assert run("SELECT count(*) FROM api_keys").scalar_one() == 3
            assert run("UPDATE api_keys SET revoked_at = now() WHERE id = :i",
                       i=spare_key).rowcount == 1
            refused(lambda: run("UPDATE api_keys SET revoked_at = NULL WHERE id = :i", i=spare_key),
                    "stays revoked")
            refused(lambda: run("UPDATE api_keys SET last_used_at = now() WHERE id = :i",
                                i=their_key), "permission denied")
            refused(lambda: run("SELECT * FROM public.api_key_for_auth(:k)", k=their_kid),
                    "permission denied")
        finally:
            trans.rollback()


def _purge_migrations():
    folder = Path(__file__).resolve().parents[1] / "alembic" / "versions"
    for name in ("193_api_keys_account_deletion", "195_purge_idempotency_keys"):
        spec = importlib.util.spec_from_file_location(name, folder / f"{name}.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        yield mod


def test_the_purge_migrations_refuse_a_function_open_to_everyone():
    """A NULL proacl is PostgreSQL's default for a function: PUBLIC may execute it."""
    fn = "public.purge_account_data(uuid,uuid,text[],integer)"
    with dbs.sync_engine.connect() as conn:
        trans = conn.begin()
        try:
            conn.execute(text(f"UPDATE pg_proc SET proacl = NULL WHERE oid = '{fn}'::regprocedure"))
            m193, m195 = _purge_migrations()
            with pytest.raises(RuntimeError, match="not locked down"):
                m193._rewrite(conn, lambda definition: definition)
            with pytest.raises(RuntimeError, match="not locked down"):
                m195._rewrite(conn, fn, back=True)
        finally:
            trans.rollback()


def test_provisioning_restores_the_purge_grant_on_api_keys():
    script = (Path(__file__).resolve().parents[1] / "scripts" / "provision_rls_roles.sql").read_text(
        encoding="utf-8")
    [line] = [ln.split("--")[0].strip() for ln in script.splitlines()
              if "ON api_keys" in ln and "bridgeleads_purge" in ln]
    held = text("SELECT has_table_privilege('bridgeleads_purge', 'public.api_keys', 'DELETE')")
    with dbs.sync_engine.connect() as conn:
        trans = conn.begin()
        try:
            conn.execute(text("REVOKE ALL ON public.api_keys FROM bridgeleads_purge"))
            assert conn.execute(held).scalar() is False
            conn.execute(text(line))
            assert conn.execute(held).scalar() is True
        finally:
            trans.rollback()


async def test_a_revocation_waits_for_a_write_in_progress_and_other_requests_do_not(db, business_user):
    row, _token = await _mint(db, business_user)
    key_id, uid = row.id, business_user.id
    await db.commit()
    async with dbs.AsyncSessionLocal() as writer, dbs.AsyncSessionLocal() as other:
        await pk.lock_presenting_key(writer, uid, key_id, sorted(row.scopes)[0], share=True)
        await other.execute(text("SET LOCAL lock_timeout = '300ms'"))
        await pk.lock_presenting_key(other, uid, key_id, sorted(row.scopes)[0], share=True)
        for change in ("UPDATE api_keys SET revoked_at = now() WHERE id = :k",
                       "UPDATE users SET credential_generation = credential_generation + 1 WHERE id = :u"):
            await other.rollback()
            await other.execute(text("SET LOCAL lock_timeout = '300ms'"))
            with pytest.raises(DBAPIError):
                await other.execute(text(change).bindparams(**({"k": key_id} if ":k" in change else {"u": uid})))
        await other.rollback()
        await writer.rollback()
