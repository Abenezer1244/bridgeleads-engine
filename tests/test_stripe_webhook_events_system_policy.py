"""Migration 188: stripe_webhook_events gets the bridgeleads_system policy that
scripts/apply_rls_force.sql requires, and nothing else changes.

The webhook ledger must keep working for bridgeleads_app once the table is FORCED,
and bridgeleads_system must still have no access (a policy without a grant).
Driven through an Alembic MigrationContext on the suite's guarded test connection;
every test leaves the policy in place, as head does.
"""
import importlib.util
import pathlib
import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.exc import ProgrammingError

from src.db.session import sync_engine

_MIG = pathlib.Path(__file__).resolve().parents[1] / "alembic" / "versions" / (
    "188_stripe_webhook_events_system_policy.py")
POLICY = "stripe_webhook_events_system"


def _run(step: str) -> None:
    from alembic.operations import Operations
    from alembic.runtime.migration import MigrationContext

    spec = importlib.util.spec_from_file_location("_mig188", _MIG)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    with sync_engine.connect() as conn:
        ctx = MigrationContext.configure(conn)
        with Operations.context(ctx), ctx.begin_transaction():
            getattr(mig, step)()
        if conn.in_transaction():
            conn.commit()


def _policies() -> dict[str, tuple[str, list[str]]]:
    with sync_engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT policyname, cmd, roles FROM pg_policies "
            "WHERE schemaname = 'public' AND tablename = 'stripe_webhook_events'")).all()
    return {name: (cmd, list(roles)) for name, cmd, roles in rows}


def _force_script_accepts() -> bool:
    # The exact convergence predicate scripts/apply_rls_force.sql enforces per table.
    with sync_engine.connect() as conn:
        return conn.execute(text(
            "SELECT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname = 'public' "
            "AND tablename = 'stripe_webhook_events' "
            "AND 'bridgeleads_system' = ANY(roles))")).scalar_one()


@pytest.fixture(autouse=True)
def _at_head():
    _run("upgrade")
    yield
    _run("upgrade")


def test_upgrade_adds_only_the_system_policy():
    policies = _policies()
    assert policies[POLICY] == ("ALL", ["bridgeleads_system"])
    assert policies["stripe_webhook_events_app_select"] == ("SELECT", ["bridgeleads_app"])
    assert policies["stripe_webhook_events_app_insert"] == ("INSERT", ["bridgeleads_app"])
    assert set(policies) == {POLICY, "stripe_webhook_events_app_select",
                             "stripe_webhook_events_app_insert"}
    assert _force_script_accepts()


def test_system_role_gets_no_grant():
    with sync_engine.connect() as conn:
        privs = conn.execute(text(
            "SELECT privilege_type FROM information_schema.role_table_grants "
            "WHERE table_name = 'stripe_webhook_events' AND grantee = 'bridgeleads_system'")).all()
    assert privs == []


def test_downgrade_removes_it_and_upgrade_is_repeatable():
    _run("downgrade")
    assert POLICY not in _policies()
    assert not _force_script_accepts()
    _run("upgrade")
    _run("upgrade")
    assert _policies()[POLICY] == ("ALL", ["bridgeleads_system"])


def test_ledger_still_works_for_the_app_role_under_force():
    # As the webhook handler does: look the event up, then record it. FORCE is
    # applied inside this transaction only and rolled back with it.
    event_id = f"evt_test_{uuid.uuid4().hex}"
    with sync_engine.connect() as conn, conn.begin() as tx:
        conn.execute(text("ALTER TABLE public.stripe_webhook_events FORCE ROW LEVEL SECURITY"))
        conn.execute(text("SET LOCAL ROLE bridgeleads_app"))
        assert conn.execute(text(
            "SELECT 1 FROM stripe_webhook_events WHERE event_id = :e"), {"e": event_id}).first() is None
        conn.execute(text(
            "INSERT INTO stripe_webhook_events (event_id, event_type) VALUES (:e, 'invoice.paid')"),
            {"e": event_id})
        assert conn.execute(text(
            "SELECT event_type FROM stripe_webhook_events WHERE event_id = :e"),
            {"e": event_id}).scalar_one() == "invoice.paid"
        tx.rollback()


@pytest.mark.parametrize("sql", [
    "SELECT 1 FROM stripe_webhook_events LIMIT 1",
    "INSERT INTO stripe_webhook_events (event_id, event_type) VALUES ('evt_x', 'x')",
])
def test_system_role_still_cannot_touch_the_ledger(sql):
    with sync_engine.connect() as conn, conn.begin() as tx:
        conn.execute(text("SET LOCAL ROLE bridgeleads_system"))
        with pytest.raises(ProgrammingError, match="permission denied"):
            conn.execute(text(sql))
        tx.rollback()
