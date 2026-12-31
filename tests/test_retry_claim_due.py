"""A backed-off retry may not start before its wait is over.

The worker's pending->queued claim used to ignore next_retry_at, so a duplicate or
early queue delivery started a retry early. The claim now refuses it (a logged
no-op) and the stranded-retry watchdog keys a lost countdown on its due time.
"""
from __future__ import annotations

import uuid

from sqlalchemy import text

from src.db.models import Job
from src.db.session import SyncSessionLocal
from src.workers.tasks_helpers.status import RETRY_CLAIM_GRACE_S, claim_attempt, retry_not_due


def _pending_retry(due_in_s: float) -> str:
    from tests.test_workers import _create_sync_config, _create_sync_user

    with SyncSessionLocal() as db:
        user = _create_sync_user(db)
        job = Job(id=str(uuid.uuid4()), user_id=user.id,
                  scraper_config_id=_create_sync_config(db, user.id).id,
                  status="pending", retry_count=1)
        db.add(job)
        db.commit()
        db.execute(text("UPDATE jobs SET next_retry_at = now() + make_interval(secs => :s) "
                        "WHERE id = :j"), {"s": due_in_s, "j": job.id})
        db.commit()
        return job.id


def _cancel(*job_ids: str) -> None:
    with SyncSessionLocal() as db:
        for jid in job_ids:
            db.get(Job, jid).status = "cancelled"
        db.commit()


def test_an_early_delivery_does_not_start_the_retry():
    jid = _pending_retry(600)
    try:
        with SyncSessionLocal() as db:
            assert claim_attempt(db, jid) is None
            assert retry_not_due(db, jid)
            assert db.get(Job, jid).status == "pending"
    finally:
        _cancel(jid)


def test_a_due_retry_and_one_inside_the_grace_are_claimed():
    due, skewed = _pending_retry(-1), _pending_retry(RETRY_CLAIM_GRACE_S - 10)
    try:
        with SyncSessionLocal() as db:
            for jid in (due, skewed):
                assert claim_attempt(db, jid) is not None
                row = db.get(Job, jid)
                db.refresh(row)
                assert row.status == "queued" and row.next_retry_at is None
    finally:
        _cancel(due, skewed)


def test_a_missed_claim_on_a_running_job_is_not_called_early():
    jid = _pending_retry(-1)
    try:
        with SyncSessionLocal() as db:
            assert claim_attempt(db, jid) is not None
            assert claim_attempt(db, jid) is None  # a duplicate of a started attempt
            assert not retry_not_due(db, jid)
    finally:
        _cancel(jid)


def test_watchdog_recovers_a_young_retry_whose_countdown_was_lost(monkeypatch):
    from src.workers import tasks
    from src.workers.scheduler import watchdog_stuck_jobs

    delivered: list[str] = []
    monkeypatch.setattr(tasks.run_scrape_job, "apply_async", lambda args, **k: delivered.append(args[0]))
    lost, just_due, waiting = _pending_retry(-15 * 60), _pending_retry(-60), _pending_retry(600)
    try:
        watchdog_stuck_jobs()
        assert lost in delivered        # created seconds ago, due 15 min ago
        assert just_due not in delivered  # its countdown delivery is still on its way
        assert waiting not in delivered
    finally:
        _cancel(lost, just_due, waiting)
