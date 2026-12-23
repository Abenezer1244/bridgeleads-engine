"""Shared scraper-create pieces the public API needs (P3c-2c-1). Real Postgres.

- Migration 194: scraper_configs.idempotency_key + request_fingerprint and the per-user
  partial unique index, restartable like migration 187.
- enforce_entitlements: an explicit plan (the plan in force) and forced enforcement,
  so the public API never runs in audit mode; the dashboard's behaviour is unchanged.
- _build_scraper_config stores the idempotency pair, so a second create under the same
  key fails on the index, and its refusals carry stable codes (ScraperCreateRefusal).
"""
from __future__ import annotations

import importlib.util
import re
import uuid
from pathlib import Path

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from fastapi import HTTPException
from sqlalchemy import text, update
from sqlalchemy.exc import IntegrityError

from src.api.entitlements import enforce_entitlements
from src.api.routes.scrapers import ScraperCreateRefusal, _build_scraper_config
from src.api.schemas import ScraperConfigCreate
from src.config import settings
from src.db.models import CountyConnector, ScraperConfig, User
from src.db.session import SyncSessionLocal, sync_engine
from src.scrapers.doc_types import validate_selection

_INDEX = "uq_scraper_configs_user_idempotency_key"


# ─── Migration 194 ────────────────────────────────────────────────────────────

def _mig194():
    path = Path(__file__).resolve().parents[1] / "alembic" / "versions" / "194_scraper_idempotency_key.py"
    spec = importlib.util.spec_from_file_location("_mig194", path)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    return mig


def _autocommit():
    return sync_engine.connect().execution_options(isolation_level="AUTOCOMMIT")


def _index_row(conn):
    return conn.execute(text(
        "SELECT pg_get_indexdef(i.indexrelid), i.indisvalid FROM pg_index i "
        "JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = :n"), {"n": _INDEX}).first()


def _columns(conn) -> set[str]:
    return {r[0] for r in conn.execute(text(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' "
        "AND table_name = 'scraper_configs' AND column_name IN ('idempotency_key', 'request_fingerprint')"
    ))}


def test_the_key_index_is_unique_partial_and_per_user():
    mig = _mig194()
    with _autocommit() as conn:
        assert _index_row(conn) == (mig._INDEX_DEF, True), "migration 194's index is missing"
        assert _columns(conn) == {"idempotency_key", "request_fingerprint"}


def test_migration_194_runs_down_and_up_again_and_reruns_cleanly():
    mig = _mig194()
    with _autocommit() as conn:
        try:
            mig._drop(conn)
            assert _columns(conn) == set() and _index_row(conn) is None
            mig._add_columns(conn)
            mig._build_index(conn)
            mig._add_columns(conn)  # restart after the columns already exist
            mig._build_index(conn)
            assert _index_row(conn) == (mig._INDEX_DEF, True)
        finally:
            mig._add_columns(conn)
            mig._build_index(conn)
            # Migration 195's column grant went with the columns.
            conn.execute(text("GRANT UPDATE (idempotency_key, request_fingerprint) "
                              "ON public.scraper_configs TO bridgeleads_purge"))


def test_migration_195_puts_both_functions_back_and_forward():
    path = Path(__file__).resolve().parents[1] / "alembic" / "versions" / "195_purge_idempotency_keys.py"
    spec = importlib.util.spec_from_file_location("_mig195", path)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    with sync_engine.connect() as conn:
        trans = conn.begin()
        try:
            now = {fn: mig._fn_state(conn, fn) for fn in mig._EDITS}
            pinned = {t: mig._trigger(conn, t) for t in mig._PINNED}
            with Operations.context(MigrationContext.configure(conn)):
                mig.downgrade()
                assert not any("idempotency_key" in mig._fn_state(conn, fn)[0] for fn in now)
                assert not any("idempotency_key" in mig._trigger(conn, t)[0] for t in pinned)
                mig.upgrade()
            assert {fn: mig._fn_state(conn, fn) for fn in now} == now
            assert all("idempotency_key" in state[0] for state in now.values())
            assert {t: mig._trigger(conn, t) for t in pinned} == pinned
            assert all("idempotency_key" in d and on == "A" for d, on in pinned.values())
        finally:
            trans.rollback()


def test_migration_194_rebuilds_a_same_named_index_of_another_shape():
    mig = _mig194()
    with _autocommit() as conn:
        try:
            conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_INDEX}"))
            conn.execute(text(f"CREATE INDEX CONCURRENTLY {_INDEX} ON public.scraper_configs (user_id)"))
            mig._build_index(conn)
            assert _index_row(conn) == (mig._INDEX_DEF, True)
        finally:
            mig._build_index(conn)


def test_migration_194_refuses_a_name_owned_by_something_else():
    mig = _mig194()
    with _autocommit() as conn:
        try:
            conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_INDEX}"))
            conn.execute(text(f"CREATE TABLE public.{_INDEX} (id int)"))
            for step in (mig._build_index, mig._drop):
                with pytest.raises(RuntimeError, match="not an index on public.scraper_configs"):
                    step(conn)
        finally:
            conn.execute(text(f"DROP TABLE IF EXISTS public.{_INDEX}"))
            mig._build_index(conn)


def test_the_model_declares_what_the_migration_builds_and_autogenerate_skips_it():
    idx = {i.name: i for i in ScraperConfig.__table__.indexes}[_INDEX]
    assert idx.unique
    assert [c.name for c in idx.columns] == ["user_id", "idempotency_key"]
    assert "idempotency_key IS NOT NULL" in str(idx.dialect_options["postgresql"]["where"])
    env = (Path(__file__).resolve().parents[1] / "alembic" / "env.py").read_text()
    block = re.search(r"CONCURRENT_INDEXES = \{(.*?)\}", env, re.S).group(1)
    assert f'"{_INDEX}"' in block


# ─── Entitlements: the plan in force, never audit mode ───────────────────────

async def _fresh(db, uid) -> User:
    """The user again after a rollback (which expires every loaded object)."""
    return await db.get(User, uid, populate_existing=True)


async def _ten_counties(db, user) -> None:
    for i in range(10):
        db.add(ScraperConfig(id=str(uuid.uuid4()), user_id=user.id, name=f"c{i}", county=f"cap{i}",
                             state="WA", record_type="probate", fields={}, enrichment={},
                             schedule={"frequency": "manual"}, deliver={}))
    await db.commit()


@pytest.mark.asyncio
async def test_forced_enforcement_refuses_while_the_flag_is_off(db, business_user, monkeypatch):
    monkeypatch.setattr(settings, "ENTITLEMENT_ENFORCEMENT", False)
    uid = business_user.id
    await _ten_counties(db, business_user)
    kw = {"state": "WA", "counties": {"cap-eleventh"}, "record_types": {"probate"}, "context": "t"}
    await enforce_entitlements(db, await _fresh(db, uid), **kw)  # the dashboard: audit only
    await db.rollback()
    with pytest.raises(HTTPException) as exc:
        await enforce_entitlements(db, await _fresh(db, uid), require_enforcement=True, **kw)
    assert exc.value.status_code == 402 and exc.value.detail["code"] == "county_limit"
    # The per-user lock that serializes concurrent creates at the cap is held too.
    assert (await db.execute(text(
        "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted "
        "AND classid = 4242 AND pid = pg_backend_pid()"))).scalar() == 1
    await db.rollback()


@pytest.mark.asyncio
async def test_the_plan_given_wins_over_the_stored_plan(db, business_user, monkeypatch):
    monkeypatch.setattr(settings, "ENTITLEMENT_ENFORCEMENT", True)
    uid = business_user.id
    await db.execute(update(User).where(User.id == uid).values(plan="agency"))
    await db.commit()
    await _ten_counties(db, await _fresh(db, uid))
    kw = {"state": "WA", "counties": {"cap-eleventh"}, "record_types": {"probate"}, "context": "t"}
    await enforce_entitlements(db, await _fresh(db, uid), **kw)  # agency: no county cap
    await db.rollback()
    with pytest.raises(HTTPException) as exc:
        await enforce_entitlements(db, await _fresh(db, uid), plan="business", **kw)
    assert exc.value.detail["code"] == "county_limit"
    await db.rollback()


@pytest.mark.asyncio
async def test_the_builder_passes_the_plan_to_both_gates(db, business_user, monkeypatch, connector):
    monkeypatch.setattr(settings, "ENTITLEMENT_ENFORCEMENT", False)
    uid = business_user.id
    daily = _body(connector, schedule={"frequency": "daily"})
    await _build_scraper_config(db, business_user, daily, None)      # stored plan: allowed
    await db.rollback()
    with pytest.raises(HTTPException) as exc:                        # the feature gate
        await _build_scraper_config(db, await _fresh(db, uid), daily, None, plan="starter")
    assert exc.value.status_code == 402
    await db.rollback()
    await db.execute(update(User).where(User.id == uid).values(plan="agency"))
    await db.commit()
    await _ten_counties(db, await _fresh(db, uid))
    with pytest.raises(HTTPException) as exc:                        # the county cap
        await _build_scraper_config(db, await _fresh(db, uid), _body(connector), None,
                                    plan="business", require_enforcement=True)
    assert exc.value.detail["code"] == "county_limit"
    await db.rollback()


# ─── _build_scraper_config: the key on the row, coded refusals ──────────────

@pytest.fixture
def connector():
    county = f"p3c2c-{uuid.uuid4().hex[:8]}"
    cid = str(uuid.uuid4())
    with SyncSessionLocal() as s:
        s.add(CountyConnector(id=cid, county=county, state="WA", record_types=["probate", "pre_foreclosure"],
                              scraper_class="src.scrapers.base_scraper.BridgeScraper",
                              scraper_mode="manual", base_url=f"https://{county}.example.gov",
                              health_status="healthy", active=True))
        s.commit()
    yield county
    with SyncSessionLocal() as s:
        s.execute(text("DELETE FROM county_connectors WHERE id = :c"), {"c": cid})
        s.commit()


def _body(county, **kw) -> ScraperConfigCreate:
    return ScraperConfigCreate(name="API probate", county=county, state="WA",
                               record_type="probate", **kw)


@pytest.mark.asyncio
async def test_the_key_and_fingerprint_are_stored_and_a_second_insert_hits_the_index(
        db, business_user, starter_user, connector):
    uid, other_id = business_user.id, starter_user.id
    config = await _build_scraper_config(db, business_user, _body(connector), None,
                                         idempotency_key="key-abcdefgh", request_fingerprint="f" * 64)
    config_id = config.id
    await db.commit()
    stored = (await db.execute(text(
        "SELECT idempotency_key, request_fingerprint FROM scraper_configs WHERE id = :i"),
        {"i": config_id})).one()
    assert tuple(stored) == ("key-abcdefgh", "f" * 64)
    with pytest.raises(IntegrityError) as exc:
        await _build_scraper_config(db, await _fresh(db, uid), _body(connector), None,
                                    idempotency_key="key-abcdefgh", request_fingerprint="e" * 64)
    assert _INDEX in str(exc.value.orig)
    await db.rollback()
    # Another account may use the same key; the dashboard's keyless creates never collide.
    for user_id, key in ((other_id, "key-abcdefgh"), (uid, None), (uid, None)):
        await _build_scraper_config(db, await _fresh(db, user_id), _body(connector), None,
                                    idempotency_key=key)
        await db.commit()


@pytest.mark.asyncio
async def test_create_refusals_keep_their_sentence_and_carry_a_code(db, business_user, connector):
    uid = business_user.id
    cases = [
        (_body("no-such-county-xyz"), "connector_unavailable",
         "No active connector found for no-such-county-xyz, WA"),
        (ScraperConfigCreate(name="x", county=connector, state="WA", record_type="divorce"),
         "record_type_unsupported",
         tuple(f"Record type 'divorce' not supported for {connector}, WA. Supported: {types}"
               for types in (["probate", "pre_foreclosure"], ["pre_foreclosure", "probate"]))),
        (_body(connector, doc_types=["lis_pendens"]), "invalid_doc_types",
         "doc_types is only valid for the pre_foreclosure record type"),
        (ScraperConfigCreate(name="x", county=connector, state="WA", record_type="pre_foreclosure",
                             doc_types=["not_a_doc_type"]), "invalid_doc_types",
         validate_selection(connector, "WA", ["not_a_doc_type"])[1]),
        (ScraperConfigCreate(name="x", county=connector, state="WA", record_type="pre_foreclosure",
                             include_living_owner_tod=False), "invalid_tod_toggle",
         "include_living_owner_tod is only valid for the probate record type"),
    ]
    for body, code, sentence in cases:
        with pytest.raises(ScraperCreateRefusal) as exc:
            await _build_scraper_config(db, await _fresh(db, uid), body, None)
        assert (exc.value.status_code, exc.value.code) == (422, code)
        # The supported types are listed in set order: either order is the same sentence.
        assert exc.value.detail in (sentence if isinstance(sentence, tuple) else (sentence,))
        await db.rollback()
