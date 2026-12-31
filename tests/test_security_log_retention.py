"""Old security log rows are deleted only when the owner sets a period (migration 209).

Real Postgres.
"""
import importlib.util
import uuid
from pathlib import Path

import pytest
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from src.config import settings
from src.config.settings import Settings
from src.db.session import SyncSessionLocal, sync_engine
from src.workers.scheduler_helpers import retention
from src.workers.scheduler_helpers.retention import _purge_security_log_impl

_MIGRATION = Path(__file__).resolve().parents[1] / "alembic" / "versions" / "209_security_log_retention.py"
_PURGE = text("SELECT public.purge_audit_events(:d, :b)")


def _add(conn, event: str, *ages: int) -> None:
    for age in ages:
        conn.execute(text("INSERT INTO audit_events (id, event, created_at) "
                          "VALUES (gen_random_uuid(), :e, now() - make_interval(days => :a))"), {"e": event, "a": age})


def _left(conn, event: str) -> list[int]:
    return list(conn.execute(text("SELECT extract(day FROM now() - created_at)::int FROM audit_events "
                                  "WHERE event = :e ORDER BY created_at"), {"e": event}).scalars())


@pytest.fixture
def event():
    name = f"t_{uuid.uuid4().hex}"
    yield name
    with SyncSessionLocal() as db:
        db.execute(text("DELETE FROM audit_events WHERE event = :e"), {"e": name})
        db.commit()


@pytest.fixture
def conn():
    with sync_engine.connect() as c:
        tx = c.begin()
        yield c
        tx.rollback()


def test_it_is_off_until_a_period_is_set(event):
    assert Settings.model_fields["SECURITY_LOG_RETENTION_DAYS"].default == 0
    with SyncSessionLocal() as db:
        _add(db, event, 4000)
        db.commit()
        assert _purge_security_log_impl() == 0
        assert _left(db, event) == [4000]


def test_only_rows_past_the_period_go_in_batches(event, monkeypatch):
    monkeypatch.setattr(settings, "SECURITY_LOG_RETENTION_DAYS", 3650)
    monkeypatch.setattr(settings, "RETENTION_PURGE_BATCH", 2)
    with SyncSessionLocal() as db:
        _add(db, event, 3900, 3800, 3700, 3660, 3651, 3649, 400, 0)
        db.commit()
        assert _purge_security_log_impl() >= 5
        assert _left(db, event) == [3649, 400, 0]


def test_a_backlog_past_one_run_is_counted(event, monkeypatch, caplog):
    monkeypatch.setattr(settings, "SECURITY_LOG_RETENTION_DAYS", 3650)
    monkeypatch.setattr(settings, "RETENTION_PURGE_BATCH", 1)
    monkeypatch.setattr(retention, "_MAX_BATCHES", 2)
    monkeypatch.setattr(retention._logger, "propagate", True)
    with SyncSessionLocal() as db:
        _add(db, event, 3900, 3800, 3700)
        db.commit()
        assert _purge_security_log_impl() == 2
    assert "1 row(s) past retention are left" in caplog.text


@pytest.mark.parametrize("days", [-1, 1, 89, 3651])
def test_a_short_or_mistyped_period_is_refused(days):
    with pytest.raises(ValidationError, match="SECURITY_LOG_RETENTION_DAYS"):
        Settings(SECURITY_LOG_RETENTION_DAYS=days)


@pytest.mark.parametrize("days", [None, -5, 0, 89])
def test_the_database_keeps_ninety_days_whatever_it_is_asked(conn, days):
    with pytest.raises(DBAPIError, match="at least 90 days"):
        conn.execute(_PURGE, {"d": days, "b": 10})


@pytest.mark.parametrize("order", ["roles_first", "migration_first"])
def test_the_workers_can_only_delete_through_it(conn, order):
    """Under forced RLS, as in production."""
    if conn.execute(text("SELECT count(*) FROM pg_roles WHERE rolname IN "
                         "('bridgeleads_app', 'bridgeleads_system')")).scalar():
        pytest.skip("runtime roles already exist in this cluster")
    spec = importlib.util.spec_from_file_location("m209", _MIGRATION)
    m209 = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m209)
    if order == "roles_first":
        with Operations.context(MigrationContext.configure(conn)):
            m209.downgrade()
    for role in ("bridgeleads_app", "bridgeleads_system"):
        conn.execute(text(f"CREATE ROLE {role} NOLOGIN NOBYPASSRLS"))
        conn.execute(text(f"GRANT USAGE ON SCHEMA public TO {role}"))
    if order == "roles_first":
        with Operations.context(MigrationContext.configure(conn)):
            m209.upgrade()
    else:
        root = _MIGRATION.parents[2] / "scripts"
        sql = [line for line in (root / "provision_rls_roles.sql").read_text(encoding="utf-8").splitlines()
               if "purge_audit_events" in line and not line.startswith("--")]
        assert len(sql) == 2 and all(
            line.rstrip(";") in (root / "_cutover_step2_grants_policies.py").read_text(encoding="utf-8") for line in sql)
        for line in sql:
            conn.execute(text(line))
    conn.execute(text("ALTER TABLE audit_events ENABLE ROW LEVEL SECURITY"))
    conn.execute(text("ALTER TABLE audit_events FORCE ROW LEVEL SECURITY"))
    event = f"t_{uuid.uuid4().hex}"
    _add(conn, event, 3900, 100)

    def denied(role: str, statement: str) -> bool:
        try:
            with conn.begin_nested():
                conn.execute(text(f"SET LOCAL ROLE {role}"))
                conn.execute(text(statement))
        except DBAPIError as exc:
            assert exc.orig.pgcode == "42501", exc
            return True
        return False

    assert denied("bridgeleads_system", "DELETE FROM audit_events")
    assert denied("bridgeleads_app", "SELECT public.purge_audit_events(3650, 10)")
    conn.execute(text("SET LOCAL ROLE bridgeleads_system"))
    assert conn.execute(_PURGE, {"d": 3650, "b": 10}).scalar() >= 1
    conn.execute(text("RESET ROLE"))
    assert _left(conn, event) == [100]
