"""Batch completion sweep: a ready parent is never hidden behind busy ones, and a
parent stuck 'running' past the force deadline raises one ops alert.

DB-backed (real Postgres), same helpers as test_batch_recovery.
"""
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import update

from src.db.models import BatchRun, Job
from src.db.session import SyncSessionLocal
from tests.test_batch_recovery import _batch, _config, _user


def _run(db, user_id, child_status, created_at):
    # One active run per batch (uq_batch_runs_one_active), so each run gets a batch.
    batch_id = _batch(db, user_id).id
    cfg = _config(db, user_id, batch_id)
    job = Job(id=str(uuid.uuid4()), user_id=user_id, scraper_config_id=cfg.id,
              status=child_status, trigger="batch")
    db.add(job)
    run = BatchRun(id=str(uuid.uuid4()), batch_id=batch_id, user_id=user_id,
                   status="running", child_job_ids=[job.id],
                   created_at=created_at, running_at=created_at)
    db.add(run)
    return run


def test_ready_run_is_finalized_behind_more_than_20_busy_runs():
    from src.workers.scheduler import batch_completion_sweep

    now = datetime.now(UTC)
    with SyncSessionLocal() as db:
        db.execute(update(BatchRun).where(BatchRun.status == "running").values(status="cancelled"))
        db.commit()
        user = _user(db)
        # 25 older runs whose child is still running and that are inside the force
        # deadline: not ready, not forced. The old LIMIT 20 picked only these.
        busy = [_run(db, user.id, "running", now - timedelta(minutes=30 - i))
                for i in range(25)]
        ready = _run(db, user.id, "done", now - timedelta(minutes=1))
        db.commit()
        ready_id, busy_ids = ready.id, [r.id for r in busy]

    batch_completion_sweep()

    with SyncSessionLocal() as db:
        assert db.get(BatchRun, ready_id).status == "done"
        assert {db.get(BatchRun, i).status for i in busy_ids} == {"running"}
        db.execute(update(BatchRun).where(BatchRun.id.in_(busy_ids)).values(status="cancelled"))
        db.commit()


def test_failing_finalizes_do_not_starve_a_ready_run(monkeypatch):
    """20+ ready runs whose finalize always raises keep their lease, so a newer ready
    run still gets a slot on the next tick (Codex High)."""
    from src.workers import batch_export
    from src.workers.scheduler import batch_completion_sweep

    real = batch_export.finalize_batch_run
    now = datetime.now(UTC)
    with SyncSessionLocal() as db:
        db.execute(update(BatchRun).where(BatchRun.status == "running").values(status="cancelled"))
        db.commit()
        user = _user(db)
        failing = [_run(db, user.id, "done", now - timedelta(minutes=30 - i)) for i in range(22)]
        db.commit()
        failing_ids = {r.id for r in failing}

    def finalize(db, run, **kw):
        if run.id in failing_ids:
            raise RuntimeError("R2 down")
        return real(db, run, **kw)

    monkeypatch.setattr(batch_export, "finalize_batch_run", finalize)
    batch_completion_sweep()  # tick 1: 20 of them fail and keep their lease
    with SyncSessionLocal() as db:
        ready = _run(db, user.id, "done", now - timedelta(minutes=1))
        db.commit()
        ready_id = ready.id
    batch_completion_sweep()  # tick 2: 2 failing left + the new ready run
    batch_completion_sweep()  # tick 3: only leased failures remain

    with SyncSessionLocal() as db:
        assert db.get(BatchRun, ready_id).status == "done"
        assert {db.get(BatchRun, i).status for i in failing_ids} == {"running"}
        db.execute(update(BatchRun).where(BatchRun.id.in_(failing_ids)).values(status="cancelled"))
        db.commit()


def test_stuck_running_batch_alerts_once(monkeypatch):
    from src.workers import ops_alerts
    from src.workers.scheduler_helpers.health import _alert_stuck_batch_runs

    sent = []
    monkeypatch.setattr(ops_alerts, "send_ops_alert",
                        lambda kind, key, subject, body, **_kw: sent.append((kind, subject)))
    now = datetime.now(UTC)
    with SyncSessionLocal() as db:
        db.execute(update(BatchRun).where(BatchRun.status == "running").values(status="cancelled"))
        db.commit()
        user = _user(db)
        stuck = _run(db, user.id, "done", now - timedelta(hours=26))
        fresh = _run(db, user.id, "running", now - timedelta(minutes=10))
        db.commit()
        stuck_id, fresh_id = stuck.id, fresh.id

    found = _alert_stuck_batch_runs(now)

    assert found == [stuck_id]
    assert sent == [("batch_run_stuck", "1 batch run(s) stuck running")]
    with SyncSessionLocal() as db:
        db.execute(update(BatchRun).where(BatchRun.id.in_([stuck_id, fresh_id]))
                   .values(status="cancelled"))
        db.commit()


def test_expired_failing_leases_queue_behind_a_never_claimed_run(monkeypatch):
    """Past lease expiry, failing runs are least-recently-claimed, not oldest-created,
    so they queue behind a ready run that was never tried (Codex High, round 2)."""
    from src.workers import batch_export
    from src.workers.scheduler import BATCH_LEASE_MINUTES, batch_completion_sweep

    real = batch_export.finalize_batch_run
    now = datetime.now(UTC)
    expired = now - timedelta(minutes=BATCH_LEASE_MINUTES + 5)
    with SyncSessionLocal() as db:
        db.execute(update(BatchRun).where(BatchRun.status == "running").values(status="cancelled"))
        db.commit()
        user = _user(db)
        failing = [_run(db, user.id, "done", now - timedelta(minutes=60 - i)) for i in range(22)]
        for r in failing:
            r.claimed_at, r.claim_token = expired, "old"
        ready = _run(db, user.id, "done", now - timedelta(minutes=1))
        db.commit()
        failing_ids, ready_id = {r.id for r in failing}, ready.id

    def finalize(db, run, **kw):
        if run.id in failing_ids:
            raise RuntimeError("R2 down")
        return real(db, run, **kw)

    monkeypatch.setattr(batch_export, "finalize_batch_run", finalize)
    batch_completion_sweep()  # one tick: the never-claimed run goes first

    with SyncSessionLocal() as db:
        assert db.get(BatchRun, ready_id).status == "done"
        db.execute(update(BatchRun).where(BatchRun.id.in_(failing_ids)).values(status="cancelled"))
        db.commit()


def test_recovery_sweep_leaves_a_child_in_retry_backoff_alone():
    """A pending child whose transient retry is scheduled for later is not stuck; the
    recovery sweep must not re-enqueue it early (Codex Medium, round 2)."""
    from kombu.exceptions import OperationalError

    from src.workers.scheduler import batch_recovery_sweep
    from tests.test_batch_recovery import _config

    with SyncSessionLocal() as db:
        db.execute(update(BatchRun).where(BatchRun.status == "running").values(status="cancelled"))
        db.commit()
        user = _user(db)
        batch = _batch(db, user.id)
        cfg = _config(db, user.id, batch.id)
        job = Job(id=str(uuid.uuid4()), user_id=user.id, scraper_config_id=cfg.id,
                  status="pending", trigger="batch",
                  next_retry_at=datetime.now(UTC) + timedelta(minutes=5))
        db.add(job)
        run = BatchRun(id=str(uuid.uuid4()), batch_id=batch.id, user_id=user.id,
                       status="running", child_job_ids=[job.id], dispatch_attempts=0)
        db.add(run)
        db.commit()
        run_id = run.id

    try:
        batch_recovery_sweep()
    except OperationalError:
        pass

    with SyncSessionLocal() as db:
        assert db.get(BatchRun, run_id).dispatch_attempts == 0
        db.execute(update(BatchRun).where(BatchRun.id == run_id).values(status="cancelled"))
        db.commit()


def test_watchdog_respects_retry_backoff_but_recovers_an_overdue_retry(monkeypatch):
    """The watchdog's stranded-retry branch re-delivers an overdue pending retry, but
    not one still inside its backoff (Codex Medium, round 3)."""
    from src.workers import tasks
    from src.workers.scheduler import watchdog_stuck_jobs
    from tests.test_workers import _create_sync_config, _create_sync_user

    delivered: list[str] = []
    monkeypatch.setattr(tasks.run_scrape_job, "apply_async", lambda args, **k: delivered.append(args[0]))
    old = datetime.now(UTC) - timedelta(minutes=80)
    with SyncSessionLocal() as db:
        user = _create_sync_user(db)
        # One active job per config (uq_jobs_one_active_per_config): a config each.
        waiting, overdue = (
            Job(id=str(uuid.uuid4()), user_id=user.id,
                scraper_config_id=_create_sync_config(db, user.id).id,
                status="pending", retry_count=1, created_at=old, next_retry_at=due)
            for due in (datetime.now(UTC) + timedelta(minutes=15),
                        datetime.now(UTC) - timedelta(minutes=30))
        )
        db.add_all([waiting, overdue])
        db.commit()
        waiting_id, overdue_id = waiting.id, overdue.id

    watchdog_stuck_jobs()

    assert overdue_id in delivered
    assert waiting_id not in delivered
    with SyncSessionLocal() as db:
        for jid in (waiting_id, overdue_id):
            db.get(Job, jid).status = "cancelled"
        db.commit()


def test_stuck_alert_key_stays_put_while_more_batches_age(monkeypatch):
    # One outage, one cooldown bucket: keyed on the OLDEST stuck run, so batches that
    # keep aging into "stuck" do not open a fresh alert every watchdog tick.
    from src.workers import ops_alerts
    from src.workers.scheduler_helpers.health import _alert_stuck_batch_runs

    keys = []
    monkeypatch.setattr(ops_alerts, "send_ops_alert",
                        lambda kind, key, subject, body, **_kw: keys.append(key))
    now = datetime.now(UTC)
    with SyncSessionLocal() as db:
        db.execute(update(BatchRun).where(BatchRun.status == "running").values(status="cancelled"))
        db.commit()
        user = _user(db)
        oldest = _run(db, user.id, "done", now - timedelta(hours=27))
        db.commit()
        oldest_id, ids = oldest.id, [oldest.id]

    _alert_stuck_batch_runs(now)
    with SyncSessionLocal() as db:
        newer = _run(db, _user(db).id, "done", now - timedelta(hours=26))
        db.commit()
        ids.append(newer.id)
    _alert_stuck_batch_runs(now)

    assert keys == [f"batch_runs:{oldest_id}"] * 2
    with SyncSessionLocal() as db:
        db.execute(update(BatchRun).where(BatchRun.id.in_(ids)).values(status="cancelled"))
        db.commit()
