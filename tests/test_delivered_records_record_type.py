"""Migration 177: delivered_records.record_type is added nullable and empty, retry-safe,
and removed cleanly; billing's unique key is untouched either way.

Driven through an Alembic MigrationContext on the suite's GUARDED test connection, as in
tests/test_pending_skip_trace_frontier_index.py."""
import importlib.util
import pathlib
import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from src.db.session import sync_engine

_PATH = (pathlib.Path(__file__).resolve().parents[1] / "alembic" / "versions"
         / "177_delivered_records_record_type.py")


def _run(step: str) -> None:
    from alembic.operations import Operations
    from alembic.runtime.migration import MigrationContext

    spec = importlib.util.spec_from_file_location("mig177", _PATH)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    with sync_engine.connect() as conn:
        ctx = MigrationContext.configure(conn)
        with Operations.context(ctx), ctx.begin_transaction():
            getattr(mig, step)()
        if conn.in_transaction():
            conn.commit()


def _column():
    with sync_engine.connect() as conn:
        row = conn.execute(text(
            "SELECT data_type, character_maximum_length, is_nullable "
            "FROM information_schema.columns "
            "WHERE table_name = 'delivered_records' AND column_name = 'record_type'"
        )).first()
    return tuple(row) if row else None


def _user_claim_twice(uid):
    """Insert a user and try two claims on one hash; returns the error of the second."""
    from src.api.auth import hash_password
    from src.db.models import DeliveredRecord, User
    from src.db.session import system_sync_session

    with system_sync_session() as db:
        db.add(User(id=uid, email=f"test_{uid[:8]}@test.bridgeleads.io",
                    password_hash=hash_password("TestPass123!"), plan="business",
                    records_used=0, records_limit=5000))
        db.commit()
    with system_sync_session() as db:
        first = DeliveredRecord(user_id=uid, dedup_hash="h177")  # ORM, no record_type
        db.add(first)
        db.commit()
        assert db.execute(text("SELECT record_type FROM delivered_records WHERE id = :i"),
                          {"i": first.id}).scalar() is None
    with system_sync_session() as db:
        db.add(DeliveredRecord(user_id=uid, dedup_hash="h177"))
        with pytest.raises(IntegrityError) as err:
            db.commit()
    return err.value


def _drop_user(uid):
    from src.db.session import system_sync_session

    with system_sync_session() as db:
        db.execute(text("DELETE FROM users WHERE id = CAST(:u AS uuid)"), {"u": uid})
        db.commit()


def test_upgrade_adds_an_empty_nullable_column_and_is_retry_safe():
    try:
        _run("downgrade")
        assert _column() is None
        _run("upgrade")
        assert _column() == ("character varying", 64, "YES")
        _run("upgrade")  # a retry after a partial run: column already there
        assert _column() == ("character varying", 64, "YES")
    finally:
        _run("upgrade")


def test_the_unique_key_still_blocks_a_second_claim_after_upgrade_and_after_downgrade():
    uid = str(uuid.uuid4())
    try:
        err = _user_claim_twice(uid)  # upgraded: the ORM flushes without record_type
        assert "uq_delivered_records_user_hash" in str(err)
    finally:
        _drop_user(uid)
    uid = str(uuid.uuid4())
    try:
        _run("downgrade")
        from src.api.auth import hash_password
        from src.db.models import User
        from src.db.session import system_sync_session

        with system_sync_session() as db:
            db.add(User(id=uid, email=f"test_{uid[:8]}@test.bridgeleads.io",
                        password_hash=hash_password("TestPass123!"), plan="business",
                        records_used=0, records_limit=5000))
            db.flush()
            db.execute(text("INSERT INTO delivered_records (id, user_id, dedup_hash) "
                            "VALUES (:i, :u, 'h177')"), {"i": str(uuid.uuid4()), "u": uid})
            db.commit()
        with system_sync_session() as db:
            with pytest.raises(IntegrityError, match="uq_delivered_records_user_hash"):
                db.execute(text("INSERT INTO delivered_records (id, user_id, dedup_hash) "
                                "VALUES (:i, :u, 'h177')"), {"i": str(uuid.uuid4()), "u": uid})
    finally:
        _run("upgrade")
        _drop_user(uid)
