"""Migrations 179 and 180: the claim's record type, then the cutover to a per-type key.

179 adds delivered_records.record_type nullable and empty (retry-safe). 180 types every
untyped claim, keeps every stamp, refuses while any job is unfinished or a stamp disagrees
with its provenance, and swaps UNIQUE(user_id, dedup_hash) for UNIQUE(user_id, dedup_hash,
record_type) with the column NOT NULL. Its downgrade refuses once a property holds claims
of two types.

Driven through an Alembic MigrationContext on the suite's GUARDED test connection, as in
tests/test_pending_skip_trace_frontier_index.py. Every test leaves the database at head.
"""
import importlib.util
import pathlib
import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from src.db.session import sync_engine, system_sync_session

_VERSIONS = pathlib.Path(__file__).resolve().parents[1] / "alembic" / "versions"
M179 = "179_delivered_records_record_type.py"
M180 = "180_dedup_scope_cutover.py"


def _mig(name):
    spec = importlib.util.spec_from_file_location(name[:-3], _VERSIONS / name)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _run(name: str, step: str) -> None:
    from alembic.operations import Operations
    from alembic.runtime.migration import MigrationContext

    mig = _mig(name)
    with sync_engine.connect() as conn:
        ctx = MigrationContext.configure(conn)
        with Operations.context(ctx), ctx.begin_transaction():
            getattr(mig, step)()
        if conn.in_transaction():
            conn.commit()


def _to_179() -> None:
    if _keys() == ["uq_delivered_records_user_hash_type"]:
        _run(M180, "downgrade")


def _to_head() -> None:
    # As Alembic would: only the revisions not applied yet.
    if _column() is None:
        _run(M179, "upgrade")
    if _keys() != ["uq_delivered_records_user_hash_type"]:
        _run(M180, "upgrade")


def _column():
    with sync_engine.connect() as conn:
        row = conn.execute(text(
            "SELECT data_type, character_maximum_length, is_nullable "
            "FROM information_schema.columns "
            "WHERE table_name = 'delivered_records' AND column_name = 'record_type'"
        )).first()
    return tuple(row) if row else None


def _keys():
    with sync_engine.connect() as conn:
        return sorted(r[0] for r in conn.execute(text(
            "SELECT conname FROM pg_constraint "
            "WHERE conrelid = 'delivered_records'::regclass AND contype = 'u'")))


@pytest.fixture
def account():
    from src.api.auth import hash_password
    from src.db.models import User

    uid = str(uuid.uuid4())
    with system_sync_session() as db:
        db.add(User(id=uid, email=f"test_{uid[:8]}@test.bridgeleads.io",
                    password_hash=hash_password("TestPass123!"), plan="business",
                    records_used=0, records_limit=5000))
        db.commit()
    yield uid
    with system_sync_session() as db:
        db.execute(text("DELETE FROM users WHERE id = CAST(:u AS uuid)"), {"u": uid})
        db.commit()
    _to_head()


def _run_of(uid, record_type, status="done"):
    sc, job = str(uuid.uuid4()), str(uuid.uuid4())
    with system_sync_session() as db:
        db.execute(text("""
            INSERT INTO scraper_configs (id, user_id, name, county, state, record_type, fields,
                enrichment, schedule, deliver, skip_trace_enabled, active)
            VALUES (:sc, :u, 'cutover', 'king', 'WA', :rt, '[]'::json, '[]'::json,
                    '{"frequency":"manual"}'::json, '{"format":"csv","emails":[]}'::json, false, true)
        """), {"sc": sc, "u": uid, "rt": record_type})
        db.execute(text("""
            INSERT INTO jobs (id, user_id, scraper_config_id, status, trigger, page_current,
                              page_total, record_count, retry_count)
            VALUES (:j, :u, :sc, :st, 'manual', 0, 0, 0, 0)
        """), {"j": job, "u": uid, "sc": sc, "st": status})
        db.commit()
    return job


def _claim(uid, *, job=None, stamp=None, dedup_hash=None):
    cid = str(uuid.uuid4())
    with system_sync_session() as db:
        db.execute(text(
            "INSERT INTO delivered_records (id, user_id, dedup_hash, first_job_id, record_type) "
            "VALUES (:i, CAST(:u AS uuid), :h, CAST(:j AS uuid), :rt)"),
            {"i": cid, "u": uid, "h": dedup_hash or uuid.uuid4().hex, "j": job, "rt": stamp})
        db.commit()
    return cid


def _type_of(cid):
    with sync_engine.connect() as conn:
        return conn.execute(text("SELECT record_type FROM delivered_records WHERE id = :i"),
                            {"i": cid}).scalar()


# ── 179 ──────────────────────────────────────────────────────────────────────

def test_179_adds_an_empty_nullable_column_and_is_retry_safe():
    try:
        _to_179()
        _run(M179, "downgrade")
        assert _column() is None
        _run(M179, "upgrade")
        assert _column() == ("character varying", 64, "YES")
        _run(M179, "upgrade")  # a retry after a partial run: column already there
        assert _column() == ("character varying", 64, "YES")
        assert _keys() == ["uq_delivered_records_user_hash"]
    finally:
        _to_head()


# ── 180: the cutover ─────────────────────────────────────────────────────────

def test_180_types_the_untyped_keeps_every_stamp_and_swaps_the_key(account):
    _to_179()
    probate = _run_of(account, "probate")
    by_job = _claim(account, job=probate)                 # untyped: resolves to probate
    orphan = _claim(account)                              # untyped, no route: legacy
    stamped = _claim(account, stamp="divorce")            # no route, but stamped: kept
    _run(M180, "upgrade")
    assert (_type_of(by_job), _type_of(orphan), _type_of(stamped)) == ("probate", "*", "divorce")
    assert _keys() == ["uq_delivered_records_user_hash_type"]
    assert _column() == ("character varying", 64, "NO")
    # The new key: another type on the same property is a new claim; the same type is not.
    shared = uuid.uuid4().hex
    _claim(account, stamp="probate", dedup_hash=shared)
    _claim(account, stamp="tax_delinquent", dedup_hash=shared)
    with pytest.raises(IntegrityError, match="uq_delivered_records_user_hash_type"):
        _claim(account, stamp="probate", dedup_hash=shared)
    with pytest.raises(IntegrityError, match="record_type"):
        _claim(account)  # an untyped claim is refused outright


def test_180_refuses_a_stamp_that_disagrees_and_leaves_179_intact(account):
    _to_179()
    probate = _run_of(account, "probate")
    wrong = _claim(account, job=probate, stamp="tax_delinquent")
    with pytest.raises(RuntimeError, match="1 stamped claim"):
        _run(M180, "upgrade")
    assert _keys() == ["uq_delivered_records_user_hash"]
    assert _column()[2] == "YES" and _type_of(wrong) == "tax_delinquent"
    with system_sync_session() as db:
        db.execute(text("DELETE FROM delivered_records WHERE id = :i"), {"i": wrong})
        db.commit()
    _run(M180, "upgrade")  # once decided, the retry goes through
    assert _keys() == ["uq_delivered_records_user_hash_type"]


@pytest.mark.parametrize("status", ["queued", "enriching", "running", "pending"])
def test_180_refuses_while_any_job_is_unfinished_whatever_its_status(account, status):
    _to_179()
    job = _run_of(account, "probate", status=status)
    with pytest.raises(RuntimeError, match=f"{status}=1"):
        _run(M180, "upgrade")
    assert _keys() == ["uq_delivered_records_user_hash"]
    with system_sync_session() as db:
        db.execute(text("UPDATE jobs SET status = 'done' WHERE id = CAST(:j AS uuid)"), {"j": job})
        db.commit()


def test_180_downgrade_refuses_while_a_property_holds_two_types(account):
    _to_head()
    shared = uuid.uuid4().hex
    _claim(account, stamp="probate", dedup_hash=shared)
    tax = _claim(account, stamp="tax_delinquent", dedup_hash=shared)
    with pytest.raises(RuntimeError, match="more than one type"):
        _run(M180, "downgrade")
    assert _keys() == ["uq_delivered_records_user_hash_type"]
    with system_sync_session() as db:
        db.execute(text("DELETE FROM delivered_records WHERE id = :i"), {"i": tax})
        db.commit()
    _run(M180, "downgrade")
    assert _keys() == ["uq_delivered_records_user_hash"] and _column()[2] == "YES"
    _run(M180, "upgrade")
    assert _keys() == ["uq_delivered_records_user_hash_type"] and _column()[2] == "NO"


def test_180_types_claims_with_exactly_the_shared_rule():
    from src.workers.tasks_helpers.claim_scope import resolved_type_sql

    assert _mig(M180).RESOLVED_TYPE_SQL == resolved_type_sql("d")
