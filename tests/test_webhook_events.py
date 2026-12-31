"""Webhook events are recorded with the run or batch run that ended (migrations 196, 197).

Real Postgres. Most tests write inside one transaction and roll it back.
"""
from __future__ import annotations

import asyncio
import importlib.util
import threading
import time
import uuid
from pathlib import Path

import pytest
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext
from scripts._cutover_step2_grants_policies import _GRANTS as _cutover_grants
from sqlalchemy import func, null, text
from sqlalchemy.exc import DBAPIError

from src.api import webhook_endpoints as we
from src.config.constants import WEBHOOK_EVENT_TYPES
from src.db.models import Job, WebhookDelivery, WebhookEndpoint, WebhookEvent
from src.db.session import SyncSessionLocal, sync_engine

_ROOT = Path(__file__).resolve().parents[1]
_ALL = list(WEBHOOK_EVENT_TYPES)


def _user(conn) -> str:
    uid = str(uuid.uuid4())
    conn.execute(text(
        "INSERT INTO users (id, email, email_hmac, password_hash, plan) "
        "VALUES (:u, 'enc', :u, 'x', 'business')"), {"u": uid})
    return uid


def _config(conn, uid: str) -> str:
    cid = str(uuid.uuid4())
    conn.execute(text(
        "INSERT INTO scraper_configs (id, user_id, name, county, state, record_type, fields, "
        "enrichment, schedule, deliver) VALUES (:c, :u, 'Smith Probate', 'king', 'WA', 'probate', "
        "'[]', '[]', '{}', '{}')"), {"c": cid, "u": uid})
    return cid


def _endpoint(conn, uid: str, types=None, enabled=True) -> str:
    row = WebhookEndpoint(id=str(uuid.uuid4()), user_id=uid, url="https://hooks.example.com/t0ken",
                          event_types=types or _ALL, secret="whsec_test", enabled=enabled,
                          disabled_reason=null(), verified_at=func.now())
    with SyncSessionLocal(bind=conn, join_transaction_mode="create_savepoint") as s:
        s.add(row)
        s.commit()
        return str(row.id)


def _job(conn, uid: str, cid: str, status="scraping", trigger="manual", **cols) -> str:
    jid = str(uuid.uuid4())
    values = {"id": jid, "user_id": uid, "scraper_config_id": cid, "status": status,
              "trigger": trigger, **cols}
    conn.execute(Job.__table__.insert().values(**values))
    return jid


def _batch_run(conn, uid: str, status="running", **cols) -> tuple[str, str]:
    bid, rid = str(uuid.uuid4()), str(uuid.uuid4())
    conn.execute(text(
        "INSERT INTO scraper_batches (id, user_id, state, fields, enrichment, schedule, deliver, "
        "status) VALUES (:b, :u, 'WA', '[]', '[]', '{}', '{}', 'active')"), {"b": bid, "u": uid})
    conn.execute(text(
        "INSERT INTO batch_runs (id, batch_id, user_id, status, child_job_ids) "
        "VALUES (:r, :b, :u, :s, '[]')"), {"r": rid, "b": bid, "u": uid, "s": status})
    return bid, rid


def _events(conn, uid: str) -> list:
    return conn.execute(text(
        "SELECT type, source_id::text AS source_id, data FROM webhook_events "
        "WHERE user_id = :u ORDER BY created_at, type"), {"u": uid}).all()


def _set(conn, table: str, row_id: str, **cols) -> None:
    sets = ", ".join(f"{c} = :{c}" for c in cols)
    conn.execute(text(f"UPDATE {table} SET {sets} WHERE id = :row_id"), {**cols, "row_id": row_id})


@pytest.fixture
def conn():
    with sync_engine.connect() as c:
        trans = c.begin()
        try:
            yield c
        finally:
            trans.rollback()


def test_a_done_run_records_ids_counts_and_dates_only(conn):
    uid = _user(conn)
    cid = _config(conn, uid)
    _endpoint(conn, uid)
    jid = _job(conn, uid, cid, record_count=900, date_from="01/05/2026", date_to="02/28/2026")
    # As the done-CAS writes it: the billed count and the ending in one statement.
    _set(conn, "jobs", jid, status="done", record_count=7, error_message="JANE DOE 1 Main St",
         started_at="2026-03-01T01:00:00-08:00", finished_at="2026-03-01T02:00:00-08:00")
    [event] = _events(conn, uid)
    assert (event.type, event.source_id) == ("run.completed", jid)
    assert event.data == {
        "run_id": jid, "scraper_id": cid, "status": "done", "trigger": "manual", "new_leads": 7,
        "date_from": "2026-01-05", "date_to": "2026-02-28",
        "started_at": "2026-03-01T09:00:00+00:00", "finished_at": "2026-03-01T10:00:00+00:00"}


@pytest.mark.parametrize("status,kind", [("failed", "run.failed"), ("cancelled", "run.cancelled")])
def test_a_run_that_did_not_finish_claims_no_leads(conn, status, kind):
    uid = _user(conn)
    _endpoint(conn, uid)
    jid = _job(conn, uid, _config(conn, uid), trigger="retired_value", record_count=40)
    _set(conn, "jobs", jid, status=status)
    [event] = _events(conn, uid)
    assert event.type == kind and event.data["new_leads"] is None
    assert event.data["started_at"] is None and event.data["trigger"] == "unknown"


def test_a_run_inserted_already_failed_is_recorded(conn):
    """scheduler_helpers/dispatch.py inserts a due run of an unavailable type that way."""
    uid = _user(conn)
    _endpoint(conn, uid)
    jid = _job(conn, uid, _config(conn, uid), status="failed", trigger="scheduled")
    assert [(e.type, e.source_id) for e in _events(conn, uid)] == [("run.failed", jid)]


def test_each_ending_is_recorded_once_and_a_rollback_records_nothing(conn):
    uid = _user(conn)
    _endpoint(conn, uid)
    jid = _job(conn, uid, _config(conn, uid), status="pending")
    for status in ("queued", "scraping", "enriching"):
        _set(conn, "jobs", jid, status=status)
    assert _events(conn, uid) == []
    nested = conn.begin_nested()
    _set(conn, "jobs", jid, status="done")
    nested.rollback()
    assert _events(conn, uid) == []
    _set(conn, "jobs", jid, status="failed")
    _set(conn, "jobs", jid, status="failed")
    _set(conn, "jobs", jid, status="done")  # an operator's correction is not a second ending
    assert [e.type for e in _events(conn, uid)] == ["run.failed"]


def test_only_an_enabled_endpoint_subscribed_to_the_type_records(conn):
    uid, other = _user(conn), _user(conn)
    cid = _config(conn, uid)
    _set(conn, "jobs", _job(conn, uid, cid), status="done")  # no endpoint
    _endpoint(conn, other)  # another account's
    _set(conn, "jobs", _job(conn, uid, cid), status="done")
    _endpoint(conn, uid, enabled=False)
    _set(conn, "jobs", _job(conn, uid, cid), status="done")
    _endpoint(conn, uid, types=["run.failed"])
    _set(conn, "jobs", _job(conn, uid, cid), status="done")
    assert _events(conn, uid) == [] == _events(conn, other)
    _set(conn, "jobs", _job(conn, uid, cid), status="failed")
    assert [e.type for e in _events(conn, uid)] == ["run.failed"]


def test_a_batch_records_itself_and_never_its_children(conn):
    uid = _user(conn)
    _endpoint(conn, uid)
    _set(conn, "jobs", _job(conn, uid, _config(conn, uid), trigger="batch"), status="done")
    _job(conn, uid, _config(conn, uid), status="failed", trigger="batch")
    assert _events(conn, uid) == []
    # What batch_export / batch_tasks write: JSON null, no counts at all, blocked children.
    cases = (
        ("done", '{"leads_total": 12}', "null", "batch.completed", 12, 0),
        ("done", None, None, "batch.completed", 0, 0),
        ("partial", '{"leads_total": 3}', '[{"county": "SECRET"}]', "batch.completed", 3, 1),
        ("failed", None, '[{"reason": "a"}, {"reason": "b"}]', "batch.failed", None, 2),
    )
    for status, counts, failed, kind, leads, failures in cases:
        bid, rid = _batch_run(conn, uid)
        _set(conn, "batch_runs", rid, status=status, delivery_counts=counts, failed_children=failed,
             completed_at="2026-03-01T00:00:00Z")
        [event] = [e for e in _events(conn, uid) if e.source_id == rid]
        assert event.type == kind
        assert event.data == {
            "batch_id": bid, "batch_run_id": rid, "status": status, "partial": status == "partial",
            "new_leads": leads, "failure_count": failures,
            "completed_at": "2026-03-01T00:00:00+00:00"}
    _bid, rid = _batch_run(conn, uid)
    _set(conn, "batch_runs", rid, status="cancelled")
    assert not [e for e in _events(conn, uid) if e.source_id == rid]


def test_a_webhook_fault_never_undoes_the_run(conn, caplog):
    uid = _user(conn)
    _endpoint(conn, uid)
    jid = _job(conn, uid, _config(conn, uid))
    conn.execute(text("ALTER TABLE webhook_events ADD CONSTRAINT broken CHECK (false) NOT VALID"))
    with caplog.at_level("INFO", logger="sqlalchemy.dialects.postgresql"):  # server warnings
        _set(conn, "jobs", jid, status="done", record_count=5, error_message="JANE DOE")
    row = conn.execute(text("SELECT status, record_count FROM jobs WHERE id = :j"), {"j": jid}).one()
    assert tuple(row) == ("done", 5) and _events(conn, uid) == []
    [warning] = [r.getMessage() for r in caplog.records  # not the SQL that DEBUG logs
                 if r.name == "sqlalchemy.dialects.postgresql" and "webhook" in r.getMessage()]
    assert f"webhook event not recorded: jobs.{jid} sqlstate 23514" in warning
    assert "JANE" not in warning and "whsec" not in warning


@pytest.fixture
def committed():
    """A committed account with an endpoint and a running job, removed afterwards."""
    with sync_engine.begin() as c:
        uid = _user(c)
        _endpoint(c, uid)
        jid = _job(c, uid, _config(c, uid))
    yield uid, jid
    with sync_engine.begin() as c:
        c.execute(text("DELETE FROM users WHERE id = :u"), {"u": uid})


def test_account_deletion_and_an_ending_run_never_deadlock(committed):
    """Deletion holds the account and then wants the run's row; the run's ending holds its
    row and then wants the account. The ending gives up its event and commits."""
    uid, jid = committed
    out: dict = {}

    def end_run() -> None:
        started = time.monotonic()
        try:
            with sync_engine.begin() as c:
                c.execute(text("SET LOCAL lock_timeout = '4s'"))
                _set(c, "jobs", jid, status="done", record_count=3)
                out["after"] = c.execute(text("SHOW lock_timeout")).scalar()
        except DBAPIError as exc:
            out["error"] = exc
        out["seconds"] = time.monotonic() - started

    with sync_engine.connect() as deletion, deletion.begin():
        deletion.execute(text("SELECT 1 FROM users WHERE id = :u FOR UPDATE"), {"u": uid})
        worker = threading.Thread(target=end_run)
        worker.start()
        for _ in range(100):  # until the ending waits for the account
            with sync_engine.connect() as watch:
                if watch.execute(text(
                        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                        "AND wait_event_type = 'Lock' AND query LIKE 'UPDATE jobs SET status%'")).scalar():
                    break
            time.sleep(0.005)
        else:
            pytest.fail("the ending never waited for the account row")
        deletion.execute(text("UPDATE jobs SET error_message = NULL WHERE id = :j"), {"j": jid})
        worker.join(10)
    assert "error" not in out, out["error"]
    assert out["seconds"] < 0.9  # gave up before PostgreSQL's deadlock check
    assert out["after"] == "4s"  # the 250 ms is the function's own
    with sync_engine.connect() as c:
        assert c.execute(text("SELECT status FROM jobs WHERE id = :j"), {"j": jid}).scalar() == "done"
        assert _events(c, uid) == []


def test_a_short_wait_for_the_account_still_records(committed):
    uid, jid = committed
    with sync_engine.connect() as holder:
        trans = holder.begin()
        holder.execute(text("SELECT 1 FROM users WHERE id = :u FOR UPDATE"), {"u": uid})
        timer = threading.Timer(0.05, trans.commit)
        timer.start()
        with sync_engine.begin() as c:
            c.execute(text("SET LOCAL lock_timeout = '4s'"))
            _set(c, "jobs", jid, status="done")
            assert c.execute(text("SHOW lock_timeout")).scalar() == "4s"
        timer.join()
    with sync_engine.connect() as c:
        assert [e.type for e in _events(c, uid)] == ["run.completed"]


async def test_the_cancel_route_records(client, db, starter_user, starter_token, pending_job):
    db.add(WebhookEndpoint(user_id=starter_user.id, url="https://hooks.example.com/x",
                           event_types=_ALL, secret="whsec_test", enabled=True, verified_at=func.now()))
    await db.commit()
    r = await client.delete(f"/jobs/{pending_job.id}",
                            headers={"Authorization": f"Bearer {starter_token}"})
    assert r.status_code == 204, r.text
    with sync_engine.connect() as c:
        [event] = _events(c, starter_user.id)
    assert (event.type, event.data["run_id"]) == ("run.cancelled", str(pending_job.id))


@pytest.mark.parametrize("change", [
    "event_types = '[]'", "event_types = '[\"webhook.test\"]'", "event_types = '\"run.failed\"'",
    "event_types = '[\"run.failed\", 1]'", "event_types = '[null]'", "prev_secret = 'x'"])
def test_a_malformed_endpoint_is_refused(conn, change):
    _endpoint(conn, _user(conn))
    with pytest.raises(DBAPIError):
        conn.execute(text(f"UPDATE webhook_endpoints SET {change}"))


def test_the_url_and_secrets_are_ciphertext_and_deliveries_keep_one_owner(conn):
    uid, other = _user(conn), _user(conn)
    eid = _endpoint(conn, uid)
    stored = conn.execute(text("SELECT url, secret FROM webhook_endpoints WHERE id = :e"),
                          {"e": eid}).one()
    assert "t0ken" not in stored.url and "whsec" not in stored.secret
    _set(conn, "jobs", _job(conn, uid, _config(conn, uid)), status="done")
    event = conn.execute(text("SELECT id FROM webhook_events WHERE user_id = :u"), {"u": uid}).scalar()
    insert = WebhookDelivery.__table__.insert()
    with pytest.raises(DBAPIError), conn.begin_nested():
        conn.execute(insert.values(id=str(uuid.uuid4()), user_id=other, event_id=event, endpoint_id=eid))
    conn.execute(insert.values(id=str(uuid.uuid4()), user_id=uid, event_id=event, endpoint_id=eid))
    for bad in ("status = 'sending'", "status = 'delivered'", "next_attempt_at = NULL", "attempts = -1"):
        with pytest.raises(DBAPIError), conn.begin_nested():
            conn.execute(text(f"UPDATE webhook_deliveries SET {bad}"))


def _script_sql(cutover: bool = False) -> list[str]:
    """The webhook statements of the RLS scripts: grants from provision_rls_roles.sql, or
    from the Python cutover that mirrors it, then the policies."""
    lines = [ln.split("--")[0] for ln in (_ROOT / "scripts" / "provision_rls_roles.sql").read_text(
        encoding="utf-8").splitlines()]
    grants = [s.strip() for s in (_cutover_grants if cutover else "\n".join(lines).split(";"))
              if any(t in s for t in ("webhook_e", "webhook_d", "webhook_r", "webhook_t"))]
    grants = [g for g in grants if "stripe_webhook" not in g and "purge" not in g
              and g.startswith(("GRANT", "REVOKE"))]
    policies = (_ROOT / "scripts" / "apply_rls_cutover_policies.sql").read_text(encoding="utf-8")
    return grants + [policies[policies.index("-- ── webhook_* (196)"):policies.index("-- end webhook_* (196)")]]


def _app_manages_its_own_endpoints(conn, uid: str, theirs: str, denied) -> None:
    """As bridgeleads_app: nothing without a tenant, then its own rows and columns only."""
    count = text("SELECT count(*) FROM webhook_endpoints")
    for nobody in ("", None):
        conn.execute(text("SELECT set_config('app.current_user_id', :u, true)"), {"u": nobody})
        assert conn.execute(count).scalar() == 0
    conn.execute(text("SELECT set_config('app.current_user_id', :u, true)"), {"u": uid})
    assert conn.execute(count).scalar() == 1
    add = ("INSERT INTO webhook_endpoints (id, user_id, url, event_types, secret{0}) VALUES "
           "(gen_random_uuid(), '{1}', 'u', '[\"run.failed\"]', 's'{2})")
    conn.execute(text(add.format("", uid, "")))
    owner = conn.execute(text("SELECT user_id FROM webhook_endpoints WHERE id = :e"), {"e": theirs}).scalar()
    assert owner is None and denied(add.format("", str(uuid.uuid4()), ""))
    assert denied(add.format(", enabled", uid, ", true")) and denied(add.format(", prev_secret", uid, ", 's'"))
    for column in ("slow_until = now()", "url = 'x'", "user_id = user_id", "created_at = now()", "id = id"):
        assert denied(f"UPDATE webhook_endpoints SET {column}"), column
    assert conn.execute(text("UPDATE webhook_endpoints SET enabled = false, disabled_reason = 'user'")).rowcount == 2
    assert conn.execute(text("DELETE FROM webhook_endpoints WHERE id = :e"), {"e": theirs}).rowcount == 0
    assert denied("SELECT public.cancel_webhook_deliveries()")
    # Back to one enabled endpoint for the system role's turn.
    conn.execute(text("UPDATE webhook_endpoints SET enabled = true, disabled_reason = NULL, verified_at = now()"))
    conn.execute(text("DELETE FROM webhook_endpoints WHERE url = 'u'"))


async def _the_history_reads_run(conn, uid: str, owed: set[str]) -> None:
    """The service's own statements, on this connection: a column 200 does not grant fails here."""
    class Db:
        async def execute(self, query):
            return conn.execute(query)

    db = Db()
    [endpoint] = conn.execute(text("SELECT id FROM webhook_endpoints")).scalars()
    seen, before = set(), None
    for left in (2, 1, 0):
        [row], more = await we.list_deliveries(db, uid, str(endpoint), limit=1, before=before)
        assert more is (left > 0)
        seen.add(row.id)
        before = (row.created_at, row.id)
    assert seen == owed
    [done], _ = await we.list_deliveries(db, uid, str(endpoint), limit=5, status="delivered")
    assert (await we.read_delivery(db, uid, str(endpoint), done.id))[0] == done


def _app_reads_its_own_history(conn, uid: str, add: str, owed: dict[str, str]) -> None:
    conn.execute(text("SELECT set_config('app.current_user_id', '', true)"))
    for table in ("webhook_events", "webhook_deliveries", "webhook_requests"):
        assert conn.execute(text(f"SELECT count(user_id) FROM {table}")).scalar() == 0, table
    conn.execute(text("SELECT set_config('app.current_user_id', :u, true)"), {"u": uid})
    conn.execute(text(add))
    assert {str(i) for i in conn.execute(text("SELECT id FROM webhook_deliveries")).scalars()} == set(owed.values())
    for table in ("webhook_events", "webhook_deliveries", "webhook_requests"):
        assert {str(u) for u in conn.execute(text(f"SELECT user_id FROM {table}")).scalars()} == {uid}, table
    asyncio.run(_the_history_reads_run(conn, uid, set(owed.values())))
    conn.execute(text("SELECT set_config('app.current_user_id', '', true)"))


def _app_sends_a_test_and_retries(conn, uid, mine, owed, theirs, not_mine, denied) -> None:
    """The two functions of 201, as bridgeleads_app: its own tenant's, or nothing at all."""
    test = text("SELECT public.create_webhook_test(:e)")
    retry = text("SELECT public.retry_webhook_delivery(:e, :d)")
    conn.execute(text("RESET ROLE"))
    conn.execute(text("UPDATE webhook_deliveries SET status = 'exhausted', claimed_at = NULL, claim_token = NULL, "
                      "delivered_at = NULL WHERE id IN (:a, :b)"), {"a": owed["delivered"], "b": not_mine["delivered"]})
    conn.execute(text("SET LOCAL ROLE bridgeleads_app"))
    with conn.begin_nested() as undo:
        for tenant, endpoint, delivery in (("", mine, owed), (None, mine, owed), (uid, theirs, not_mine)):
            conn.execute(text("SELECT set_config('app.current_user_id', :u, true)"), {"u": tenant})
            assert conn.execute(test, {"e": endpoint}).scalar() is None
            assert conn.execute(retry, {"e": endpoint, "d": delivery["delivered"]}).scalar() is False
        assert conn.execute(retry, {"e": mine, "d": not_mine["delivered"]}).scalar() is False
        sent = conn.execute(test, {"e": mine}).scalar()
        assert sent is not None and conn.execute(test, {"e": mine}).scalar() is None
        assert conn.execute(retry, {"e": mine, "d": owed["delivered"]}).scalar() is True
        assert denied("UPDATE webhook_deliveries SET retried_at = NULL")
        undo.rollback()
    conn.execute(text("RESET ROLE"))
    conn.execute(text("UPDATE webhook_deliveries SET status = 'delivered', delivered_at = now() WHERE id IN (:a, :b)"),
                 {"a": owed["delivered"], "b": not_mine["delivered"]})
    conn.execute(text("SET LOCAL ROLE bridgeleads_app"))


def _owe(conn, uid: str, endpoint: str) -> dict[str, str]:
    """One delivery per status, each of its own event, seeded past the roles."""
    ids = {}
    for status, extra in (("pending", {}), ("sending", {"claimed_at": func.now(), "claim_token": str(uuid.uuid4())}),
                          ("delivered", {"delivered_at": func.now()})):
        event, ids[status] = str(uuid.uuid4()), str(uuid.uuid4())
        conn.execute(WebhookEvent.__table__.insert().values(
            id=event, user_id=uid, type="run.completed", source_id=str(uuid.uuid4()), data={}))
        conn.execute(WebhookDelivery.__table__.insert().values(
            id=ids[status], user_id=uid, event_id=event, endpoint_id=endpoint, status=status, **extra))
    return ids


def _owed(conn, ids: dict[str, str]) -> dict[str, tuple]:
    return {k: tuple(conn.execute(text("SELECT status, last_error, claim_token IS NULL FROM webhook_deliveries "
                                       "WHERE id = :d"), {"d": d}).one()) for k, d in ids.items()}


def _migration(name: str):
    spec = importlib.util.spec_from_file_location(name, _ROOT / "alembic" / "versions" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _walk_a_delivery(conn, uid: str, job_id: str) -> None:
    """Every transition P4b makes, as the role that makes it."""
    event = conn.execute(text("SELECT id FROM webhook_events WHERE source_id = :j"), {"j": job_id}).scalar()
    conn.execute(text(
        "INSERT INTO webhook_deliveries (id, user_id, event_id, endpoint_id) "
        "SELECT gen_random_uuid(), user_id, :e, id FROM webhook_endpoints WHERE user_id = :u"),
        {"e": event, "u": uid})
    a, b = str(uuid.uuid4()), str(uuid.uuid4())

    def step(sets: str, where: str = "true", **params) -> int:
        return conn.execute(text(f"UPDATE webhook_deliveries SET {sets} WHERE event_id = :e AND {where}"),
                            {"e": event, **params}).rowcount

    lease, release = "status = 'sending', claimed_at = now(), claim_token = :t", "claimed_at = NULL, claim_token = NULL"
    assert step(lease, t=a) == 1
    assert step(f"status = 'pending', next_attempt_at = now(), {release}") == 1
    assert step(lease, t=a) == 1
    assert step("claim_token = :b, attempts = attempts + 1", "claim_token = :a", a=a, b=b) == 1
    assert step(f"status = 'delivered', delivered_at = now(), {release}", "claim_token = :a", a=a) == 0
    for ending in ("status = 'exhausted'", "status = 'cancelled'",
                   "status = 'delivered', delivered_at = now(), last_status_code = 200"):
        with conn.begin_nested() as sp:
            assert step(f"{ending}, {release}", "claim_token = :b", b=b) == 1
            sp.rollback()
    conn.execute(text("DELETE FROM webhook_events WHERE id = :e"), {"e": event})
    assert conn.execute(text("SELECT count(*) FROM webhook_deliveries WHERE event_id = :e"),
                        {"e": event}).scalar() == 0


@pytest.mark.parametrize("order", ["roles_first", "migration_first", "cutover_script"])
def test_runtime_roles_can_end_runs_but_never_write_events(conn, order):
    if conn.execute(text("SELECT count(*) FROM pg_roles WHERE rolname IN "
                         "('bridgeleads_app', 'bridgeleads_system')")).scalar():
        pytest.skip("runtime roles already exist in this cluster")
    if order == "roles_first":
        chain = [_migration(m) for m in (
            "196_webhook_tables", "197_webhook_event_triggers",
            "198_webhook_delivery_owner_due_index", "199_webhook_endpoint_management",
            "200_webhook_requests", "201_webhook_test_and_retry", "202_webhook_slow_endpoints",
            "204_webhook_event_recipients", "205_public_api_review_fixes",
            "210_webhook_address_proof")]
        with Operations.context(MigrationContext.configure(conn)):
            for m in reversed(chain):
                m.downgrade()
    for role in ("bridgeleads_app", "bridgeleads_system"):
        conn.execute(text(f"CREATE ROLE {role} NOLOGIN NOBYPASSRLS"))
        conn.execute(text(f"GRANT USAGE ON SCHEMA public TO {role}"))
        conn.execute(text(f"GRANT SELECT, UPDATE ON jobs TO {role}"))
        conn.execute(text(f"CREATE POLICY t_{role} ON jobs FOR ALL TO {role} USING (true)"))
        # What migration 113 grants the runtime roles, for the fence on jobs itself.
        conn.execute(text("GRANT EXECUTE ON FUNCTION public.account_deletion_owner_state"
                          f"(uuid, uuid, boolean) TO {role}"))
    if order == "roles_first":
        with Operations.context(MigrationContext.configure(conn)):
            for m in chain:
                m.upgrade()
    else:
        # What a restore or a re-created function leaves: the scripts must take it back.
        conn.execute(text("GRANT EXECUTE ON FUNCTION public.create_webhook_test(uuid), "
                          "public.retry_webhook_delivery(uuid, uuid) TO PUBLIC"))
        for sql in _script_sql(cutover=order == "cutover_script"):
            conn.execute(text(sql))
    uid = _user(conn)
    mine = _endpoint(conn, uid)
    theirs = _endpoint(conn, _user(conn))
    jobs = {r: _job(conn, uid, _config(conn, uid)) for r in ("bridgeleads_app", "bridgeleads_system")}
    for table in ("webhook_endpoints", "webhook_events", "webhook_deliveries"):
        conn.execute(text(f"ALTER TABLE {table} FORCE ROW LEVEL SECURITY"))

    def denied(sql: str) -> bool:
        try:
            with conn.begin_nested():
                conn.execute(text(sql))
        except DBAPIError as exc:
            assert exc.orig.pgcode == "42501", exc
            return True
        return False

    forge = (f"INSERT INTO webhook_events (id, user_id, type, source_id, data) VALUES "
             f"(gen_random_uuid(), '{uid}', 'run.completed', gen_random_uuid(), '{{}}')")
    others = conn.execute(text("SELECT user_id FROM webhook_endpoints WHERE id = :e"), {"e": theirs}).scalar()
    for role, jid in jobs.items():
        owed, not_mine = _owe(conn, uid, mine), _owe(conn, others, theirs)
        conn.execute(text(f"SET LOCAL ROLE {role}"))
        _set(conn, "jobs", jid, status="cancelled")
        assert denied(forge), role
        assert denied("UPDATE webhook_events SET data = '{}'"), role
        assert denied("UPDATE webhook_endpoints SET url = 'x'"), role
        app = role == "bridgeleads_app"
        for lease in ("claim_token", "claimed_at", "*"):
            assert denied(f"SELECT {lease} FROM webhook_deliveries") is app, (role, lease)
        assert denied("SELECT source_id FROM webhook_events") is app
        add = ("INSERT INTO webhook_requests (user_id, idempotency_key, fingerprint, endpoint_id) VALUES "
               "('{}', 'some-key', 'f', gen_random_uuid())")
        for verb in ("UPDATE webhook_requests SET fingerprint = 'x'", *(() if not app else (
                "DELETE FROM webhook_requests", "DELETE FROM webhook_deliveries", add.format(others)))):
            assert denied(verb), (role, verb)
        if app:
            _app_reads_its_own_history(conn, uid, add.format(uid), owed)
            _app_sends_a_test_and_retries(conn, uid, mine, owed, theirs, not_mine, denied)
        else:
            assert denied(add.format(uid))
            assert denied("SELECT public.create_webhook_test(gen_random_uuid())")
            assert denied("SELECT public.retry_webhook_delivery(gen_random_uuid(), gen_random_uuid())")
            assert conn.execute(text("DELETE FROM webhook_requests")).rowcount == 1
        assert denied("UPDATE webhook_events SET fanned_out_at = now()") is app
        assert denied("UPDATE webhook_deliveries SET attempts = attempts") is app
        assert denied("DELETE FROM webhook_endpoints") is not app
        if app:
            _app_manages_its_own_endpoints(conn, uid, theirs, denied)
        if not app:
            _walk_a_delivery(conn, uid, jid)
            conn.execute(text("UPDATE webhook_endpoints SET enabled = false, disabled_reason = 'failing', slow_until = now(), last_failed_at = now() "
                              "WHERE id = :e"), {"e": mine})
        conn.execute(text("RESET ROLE"))
        # Both roles switched it off: the trigger cancelled what it owed, under forced RLS.
        cancelled = ("cancelled", "endpoint_disabled", True)
        assert _owed(conn, owed) == {"pending": cancelled, "sending": cancelled, "delivered": ("delivered", None, True)}
        assert [v[0] for v in _owed(conn, not_mine).values()] == ["pending", "sending", "delivered"]
        conn.execute(text("DELETE FROM webhook_events e USING webhook_deliveries d "
                          "WHERE d.event_id = e.id AND d.id = ANY(CAST(:i AS uuid[]))"),
                     {"i": [*owed.values(), *not_mine.values()]})
        for fn in ("publish_webhook_event", "cancel_webhook_deliveries"):
            assert not conn.execute(text(f"SELECT has_function_privilege('{role}', 'public.{fn}()', 'EXECUTE')")).scalar()
    # The system role's event is gone: its walk ended in the retention delete.
    assert {e.source_id for e in _events(conn, uid)} == {jobs["bridgeleads_app"]}
    assert conn.execute(text("SELECT pg_get_userbyid(proowner) FROM pg_proc WHERE proname = "
                             "'publish_webhook_event'")).scalar() != "bridgeleads_purge"


def test_the_catalog_matches_the_database(conn):
    uid = _user(conn)
    for kind in (*WEBHOOK_EVENT_TYPES, "webhook.test"):
        conn.execute(WebhookEvent.__table__.insert().values(
            id=str(uuid.uuid4()), user_id=uid, type=kind, source_id=str(uuid.uuid4()), data={}))
    with pytest.raises(DBAPIError):
        conn.execute(WebhookEvent.__table__.insert().values(
            id=str(uuid.uuid4()), user_id=uid, type="run.started", source_id=str(uuid.uuid4()), data={}))


def _again(conn, table: str, row_id: str) -> None:
    conn.execute(text("SELECT set_config('app.webhook_republish', 'on', true)"))
    conn.execute(text(f"UPDATE {table} SET status = status WHERE id = :i"), {"i": row_id})
    conn.execute(text("SELECT set_config('app.webhook_republish', '', true)"))


def test_a_missed_event_can_be_asked_for_once_more_and_never_twice(conn):
    uid = _user(conn)
    _endpoint(conn, uid)
    conn.execute(text("UPDATE webhook_endpoints SET wanted_since = (SELECT jsonb_object_agg(t, now() - interval '1 day') "
                      "FROM jsonb_array_elements_text(event_types) t) WHERE user_id = :u"), {"u": uid})
    jid = _job(conn, uid, _config(conn, uid))
    _set(conn, "jobs", jid, status="done", record_count=3)
    _, rid = _batch_run(conn, uid)
    _set(conn, "batch_runs", rid, status="partial")
    conn.execute(text("DELETE FROM webhook_events WHERE user_id = :u"), {"u": uid})  # as if both had timed out
    conn.execute(text("UPDATE jobs SET status = status WHERE id = :i"), {"i": jid})
    assert _events(conn, uid) == []  # an ordinary rewrite records nothing
    for _ in range(2):
        _again(conn, "jobs", jid)
        _again(conn, "batch_runs", rid)
    assert sorted((e.type, e.source_id) for e in _events(conn, uid)) == [
        ("batch.completed", rid), ("run.completed", jid)]
    running = _job(conn, uid, _config(conn, uid))
    _again(conn, "jobs", running)
    assert len(_events(conn, uid)) == 2


@pytest.mark.parametrize("stored, kept", [
    (r'{"a": "x\u0000y", "b": 1}', {"a": "xy", "b": 1}),
    (r'{"a": "\u0000\u0000"}', {"a": ""}),
    (r'{"a": "\\u0000"}', {"a": r"\u0000"}),       # the text, not the escape
    (r'{"a": "\\\u0000z"}', {"a": "\\z"}),
    (r'{"a": "\ud83d\ude00"}', {"a": "\U0001f600"}),   # a whole pair is an emoji
    (r'{"a": "p\ud83dq"}', {"a": "pq"}),
    (r'{"a": "\ud83d\ude00\ud800", "b": "\uD83D\uDE00"}', {"a": "\U0001f600", "b": "\U0001f600"}),  # its neighbours stay
    (r'{"a": "\ude00\ud83d\ud83d\ude00\u0000"}', {"a": "\U0001f600"}),
    (r'{"a": "\\ud83d\ude00"}', {"a": r"\ud83d"})])
def test_a_lead_is_never_stored_with_text_the_database_cannot_read(conn, stored, kept):
    uid = _user(conn)
    jid = _job(conn, uid, _config(conn, uid), status="done")
    rid = str(uuid.uuid4())
    conn.execute(text("INSERT INTO results (id, job_id, user_id, enrichment_data) "
                      "VALUES (:r, :j, :u, CAST(:d AS json))"), {"r": rid, "j": jid, "u": uid, "d": stored})
    read = text("SELECT enrichment_data, enrichment_data ->> 'a' AS a FROM results WHERE id = :r")
    row = conn.execute(read, {"r": rid}).one()
    assert row.enrichment_data == kept and row.a == kept["a"]
    conn.execute(text("UPDATE results SET enrichment_data = CAST(:d AS json) WHERE id = :r"), {"r": rid, "d": stored})
    assert conn.execute(read, {"r": rid}).one().a == kept["a"]


def _recorded(conn, uid: str, monkeypatch) -> list:
    """What the dispatcher would send, as endpoint ids."""
    from sqlalchemy.orm import Session

    from src.workers import webhooks as W

    monkeypatch.setattr(W, "_owner_ok", lambda user: True)
    with Session(bind=conn, join_transaction_mode="create_savepoint") as db:
        W._fan_out_owner(db, uid, 100)
        db.commit()
    return conn.execute(text("SELECT endpoint_id::text FROM webhook_deliveries WHERE user_id = :u"),
                        {"u": uid}).scalars().all()


def test_an_event_goes_only_to_endpoints_that_wanted_it_when_it_happened(conn, monkeypatch):
    uid = _user(conn)
    cid = _config(conn, uid)
    steady = _endpoint(conn, uid, ["run.completed"])
    bounced, widened = _endpoint(conn, uid, ["run.completed"]), _endpoint(conn, uid, ["run.failed"])
    _set(conn, "jobs", _job(conn, uid, cid), status="done")
    for on in (False, True):  # off and on again before the next tick
        _set(conn, "webhook_endpoints", bounced, enabled=on)
    conn.execute(text("UPDATE webhook_endpoints SET event_types = '[\"run.failed\", \"run.completed\"]' "
                      "WHERE id = :e"), {"e": widened})
    _endpoint(conn, uid, ["run.completed"])  # made later
    assert _recorded(conn, uid, monkeypatch) == [steady]
    _set(conn, "jobs", _job(conn, uid, cid), status="done")
    assert len(_recorded(conn, uid, monkeypatch)) == 1 + 4  # now all of them


def test_an_ending_still_in_flight_when_an_endpoint_is_switched_off_never_reaches_it(committed, monkeypatch):
    """Off and on while the run's transaction is open: its event names the old activation."""
    uid, jid = committed
    with sync_engine.connect() as ending, ending.begin():
        _set(ending, "jobs", jid, status="done")
        for on in ("false", "true"):
            with sync_engine.begin() as c:
                c.execute(text(f"UPDATE webhook_endpoints SET enabled = {on} WHERE user_id = :u"), {"u": uid})
    with sync_engine.begin() as c:
        assert len(_events(c, uid)) == 1
        assert _recorded(c, uid, monkeypatch) == []


async def test_managing_keys_or_endpoints_does_not_cost_an_event(committed):
    """The account is held far longer than the 250 ms a recording waits."""
    from src.api import public_keys as pk
    from src.db.session import AsyncSessionLocal

    uid, jid = committed
    async with AsyncSessionLocal() as holder:
        await pk.lock_owner(holder, uid, 0, entitled=False)
        with sync_engine.begin() as c:
            c.execute(text("SET LOCAL lock_timeout = '4s'"))
            _set(c, "jobs", jid, status="done")
        await holder.rollback()
    with sync_engine.connect() as c:
        assert [e.type for e in _events(c, uid)] == ["run.completed"]


def test_migration_204_goes_down_and_up(conn):
    mig = _migration("204_webhook_event_recipients")
    with Operations.context(MigrationContext.configure(conn)):
        mig.downgrade()
        uid = _user(conn)
        conn.execute(text("INSERT INTO webhook_endpoints (id, user_id, url, event_types, secret, enabled, verified_at) "
                          "VALUES (gen_random_uuid(), :u, 'x', '[\"run.completed\"]', 'x', true, now())"), {"u": uid})
        _set(conn, "jobs", _job(conn, uid, _config(conn, uid)), status="done")
        assert len(_events(conn, uid)) == 1
        mig.upgrade()
    _set(conn, "jobs", _job(conn, uid, _config(conn, uid)), status="done")
    assert conn.execute(text("SELECT max(cardinality(recipients)) FROM webhook_events WHERE user_id = :u"),
                        {"u": uid}).scalar() == 1
