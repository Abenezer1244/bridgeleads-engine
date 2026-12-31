"""Migration 188: stripe_webhook_events gets the bridgeleads_system DENY policy that
scripts/apply_rls_force.sql requires before it forces the table.

The webhook ledger must keep working for bridgeleads_app once the table is FORCED,
and bridgeleads_system must stay locked out even if it is granted every privilege
(scripts/provision_rls_roles.sql grants it SELECT, INSERT, UPDATE on all tables).

Every test runs the migration step and its assertions on ONE connection inside a
transaction that is rolled back, so the test database is never left changed.
Needs the cutover roles, so it is an integration test (CI's unit job has none).
"""
import importlib.util
import pathlib
import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from src.db.session import sync_engine

pytestmark = pytest.mark.integration

_MIG = pathlib.Path(__file__).resolve().parents[1] / "alembic" / "versions" / (
    "188_stripe_webhook_events_system_policy.py")
POLICY = "stripe_webhook_events_system"
DML = {
    "SELECT": "SELECT 1 FROM stripe_webhook_events LIMIT 1",
    "INSERT": "INSERT INTO stripe_webhook_events (event_id, event_type) VALUES ('evt_sys', 'x')",
    "UPDATE": "UPDATE stripe_webhook_events SET event_type = 'y'",
    "DELETE": "DELETE FROM stripe_webhook_events",
}


@pytest.fixture
def conn():
    """One connection, one transaction, always rolled back."""
    with sync_engine.connect() as c:
        roles = set(c.execute(text(
            "SELECT rolname FROM pg_roles WHERE rolname IN ('bridgeleads_app', 'bridgeleads_system')"
        )).scalars())
        if roles != {"bridgeleads_app", "bridgeleads_system"}:
            pytest.skip("RLS cutover roles not provisioned in this database")
        c.rollback()  # end the read's autobegun transaction before opening ours
        tx = c.begin()
        try:
            yield c
        finally:
            tx.rollback()


def _step(c, step: str) -> None:
    from alembic.operations import Operations
    from alembic.runtime.migration import MigrationContext

    spec = importlib.util.spec_from_file_location("_mig188", _MIG)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    ctx = MigrationContext.configure(c)  # joins the caller's open transaction
    with Operations.context(ctx):
        getattr(mig, step)()


def _policies(c) -> dict:
    rows = c.execute(text(
        "SELECT policyname, cmd, roles, qual, with_check FROM pg_policies "
        "WHERE schemaname = 'public' AND tablename = 'stripe_webhook_events'")).all()
    return {r[0]: (r[1], list(r[2]), r[3], r[4]) for r in rows}


def _force_script_accepts(c) -> bool:
    # The exact per-table convergence predicate of scripts/apply_rls_force.sql.
    return c.execute(text(
        "SELECT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname = 'public' "
        "AND tablename = 'stripe_webhook_events' AND 'bridgeleads_system' = ANY(roles))")).scalar_one()


def _denied(c, sql: str) -> bool:
    """True when the statement, run as the current role, is refused by RLS or by a
    missing grant (inside a savepoint, so the outer transaction survives)."""
    sp = c.begin_nested()
    try:
        result = c.execute(text(sql))
    except DBAPIError as exc:
        sp.rollback()
        return "permission denied" in str(exc.orig) or "row-level security" in str(exc.orig)
    # UPDATE/DELETE under a false policy run, but on zero rows: that is a refusal too.
    refused = sql.startswith(("UPDATE", "DELETE")) and result.rowcount == 0
    sp.rollback()
    return refused


def _system_privileges(c) -> dict[str, bool]:
    return {verb: c.execute(text(
        "SELECT has_table_privilege('bridgeleads_system', 'public.stripe_webhook_events', :v)"),
        {"v": verb}).scalar_one() for verb in DML}


def test_upgrade_adds_only_a_deny_policy_for_the_system_role(conn):
    before = _system_privileges(conn)
    _step(conn, "upgrade")
    policies = _policies(conn)
    assert policies[POLICY] == ("ALL", ["bridgeleads_system"], "false", "false")
    assert policies["stripe_webhook_events_app_select"][:3] == ("SELECT", ["bridgeleads_app"], "true")
    assert policies["stripe_webhook_events_app_insert"][:2] == ("INSERT", ["bridgeleads_app"])
    assert set(policies) == {POLICY, "stripe_webhook_events_app_select",
                             "stripe_webhook_events_app_insert"}
    assert _force_script_accepts(conn)
    # The migration grants nothing: the system role's privileges are what they were.
    assert _system_privileges(conn) == before


def test_downgrade_drops_only_it_and_upgrade_is_repeatable(conn):
    _step(conn, "upgrade")
    _step(conn, "downgrade")
    assert POLICY not in _policies(conn)
    assert not _force_script_accepts(conn)
    assert {"stripe_webhook_events_app_select", "stripe_webhook_events_app_insert"} <= set(_policies(conn))
    _step(conn, "upgrade")
    _step(conn, "upgrade")
    assert _policies(conn)[POLICY][:2] == ("ALL", ["bridgeleads_system"])


def test_ledger_still_works_for_the_app_role_under_force(conn):
    # As the webhook handler does (billing.py): look the event up, then record it.
    _step(conn, "upgrade")
    conn.execute(text("ALTER TABLE public.stripe_webhook_events FORCE ROW LEVEL SECURITY"))
    event_id = f"evt_test_{uuid.uuid4().hex}"
    conn.execute(text("SET LOCAL ROLE bridgeleads_app"))
    assert conn.execute(text(
        "SELECT 1 FROM stripe_webhook_events WHERE event_id = :e"), {"e": event_id}).first() is None
    conn.execute(text(
        "INSERT INTO stripe_webhook_events (event_id, event_type) VALUES (:e, 'invoice.paid')"),
        {"e": event_id})
    assert conn.execute(text(
        "SELECT event_type FROM stripe_webhook_events WHERE event_id = :e"),
        {"e": event_id}).scalar_one() == "invoice.paid"


@pytest.mark.parametrize("granted", [False, True], ids=["no-grant", "blanket-grant"])
@pytest.mark.parametrize("verb", list(DML))
def test_system_role_is_locked_out_even_with_grants(conn, verb, granted):
    _step(conn, "upgrade")
    conn.execute(text("ALTER TABLE public.stripe_webhook_events FORCE ROW LEVEL SECURITY"))
    # A row the system role must never see, change or delete.
    conn.execute(text(
        "INSERT INTO stripe_webhook_events (event_id, event_type) VALUES (:e, 'invoice.paid')"),
        {"e": f"evt_seen_{uuid.uuid4().hex}"})
    # Set the grant state explicitly; whatever the database had is rolled back after.
    if granted:  # what a re-run of provision_rls_roles.sql (plus DELETE) would leave
        conn.execute(text(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON public.stripe_webhook_events TO bridgeleads_system"))
    else:
        conn.execute(text(
            "REVOKE SELECT, INSERT, UPDATE, DELETE ON public.stripe_webhook_events FROM bridgeleads_system"))
    conn.execute(text("SET LOCAL ROLE bridgeleads_system"))
    if verb == "SELECT" and granted:
        assert conn.execute(text("SELECT count(*) FROM stripe_webhook_events")).scalar_one() == 0
    else:
        assert _denied(conn, DML[verb])
