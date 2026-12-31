"""A batch is not force-finalized while a child can still finish.

The completion sweep used to force-finalize any run 'running' past 90 minutes and
cancel its children, cutting off a child waiting out a retry. Now 90 minutes forces
only a run whose unfinished children are all missing; any other run is forced at
BATCH_HARD_FORCE_MINUTES. A forced finalize cancels children BEFORE reading their
status, so a child that finished meanwhile reads 'done' and only the children it
cancelled read 'timed out'.
"""
from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy.exc import OperationalError

from src.db.models import BatchRun, Job
from src.db.session import SyncSessionLocal
from src.workers.scheduler_helpers.batch import BATCH_HARD_FORCE_MINUTES
from tests.test_batch_recovery import _batch, _config, _user


def _run_with(minutes_running: float, child_statuses: list[str], extra_ids=()) -> tuple[str, list[str]]:
    with SyncSessionLocal() as db:
        user = _user(db)
        batch = _batch(db, user.id)
        jobs = [Job(id=str(uuid.uuid4()), user_id=user.id,
                    scraper_config_id=_config(db, user.id, batch.id).id,
                    status=st, trigger="batch") for st in child_statuses]
        db.add_all(jobs)
        since = datetime.now(UTC) - timedelta(minutes=minutes_running)
        run = BatchRun(id=str(uuid.uuid4()), batch_id=batch.id, user_id=user.id,
                       status="running", child_job_ids=[j.id for j in jobs] + list(extra_ids),
                       created_at=since, running_at=since)
        db.add(run)
        db.commit()
        return run.id, [j.id for j in jobs]


def _sweep():
    from src.workers.scheduler import batch_completion_sweep
    batch_completion_sweep()


def _state(run_id, job_ids):
    with SyncSessionLocal() as db:
        run = db.get(BatchRun, run_id)
        return run.status, [db.get(Job, j).status for j in job_ids], run.failed_children


def test_a_child_waiting_on_a_retry_is_not_cut_off_at_90_minutes():
    run_id, ids = _run_with(120, ["done", "pending"])
    _sweep()
    status, jobs, _ = _state(run_id, ids)
    assert status == "running" and jobs == ["done", "pending"]


def test_a_running_child_is_not_cut_off_at_90_minutes():
    run_id, ids = _run_with(120, ["scraping"])
    _sweep()
    assert _state(run_id, ids)[:2] == ("running", ["scraping"])


def test_a_run_whose_unfinished_children_are_missing_is_forced_at_90():
    run_id, ids = _run_with(120, ["done"], extra_ids=[str(uuid.uuid4())])
    _sweep()
    status, _, failed = _state(run_id, ids)
    assert status == "partial"
    assert [f["reason"] for f in failed] == ["missing"]


def test_the_hard_cap_forces_and_labels_only_its_own_cancellations():
    run_id, ids = _run_with(BATCH_HARD_FORCE_MINUTES + 5, ["done", "scraping", "cancelled"])
    _sweep()
    status, jobs, failed = _state(run_id, ids)
    assert status == "partial"
    assert jobs == ["done", "cancelled", "cancelled"]
    reasons = {f["job_id"]: f["reason"] for f in failed}
    assert reasons == {ids[1]: "timed out", ids[2]: "cancelled"}


def test_recovery_reenqueues_a_pending_child_past_90_but_not_past_the_hard_cap(monkeypatch):
    from src.workers import tasks
    from src.workers.scheduler import batch_recovery_sweep

    delivered: list[str] = []
    monkeypatch.setattr(tasks.run_scrape_job, "apply_async", lambda args, **k: delivered.append(args[0]))
    _, (mid,) = _run_with(120, ["pending"])
    _, (late,) = _run_with(BATCH_HARD_FORCE_MINUTES + 5, ["pending"])
    try:
        batch_recovery_sweep()
    except OperationalError:
        pass
    assert mid in delivered and late not in delivered


def test_the_stuck_batch_alert_waits_for_the_hard_cap(monkeypatch):
    from src.workers import ops_alerts
    from src.workers.scheduler_helpers.health import _alert_stuck_batch_runs

    monkeypatch.setattr(ops_alerts, "send_ops_alert", lambda *a, **k: None)
    now = datetime.now(UTC)
    retrying, _ = _run_with(4 * 60, ["pending"])
    found = _alert_stuck_batch_runs(now)
    assert retrying not in found
    assert retrying in _alert_stuck_batch_runs(now + timedelta(hours=24))


def test_a_child_finishing_during_a_forced_finalize_reads_done():
    import threading

    from sqlalchemy import text

    from src.workers.batch_export import finalize_batch_run

    run_id, (child,) = _run_with(BATCH_HARD_FORCE_MINUTES + 5, ["enriching"])
    finisher = SyncSessionLocal()
    # The child's own attempt is committing 'done' and holds its row lock.
    finisher.execute(text("UPDATE jobs SET status = 'done' WHERE id = :j"), {"j": child})

    def _finalize():
        with SyncSessionLocal() as db:
            finalize_batch_run(db, db.get(BatchRun, run_id), forced=True)

    t = threading.Thread(target=_finalize)
    t.start()
    t.join(1.5)  # the finalizer is now blocked on the child's row lock
    finisher.commit()
    finisher.close()
    t.join(30)
    status, jobs, failed = _state(run_id, [child])
    assert jobs == ["done"]
    assert status == "done" and not failed
