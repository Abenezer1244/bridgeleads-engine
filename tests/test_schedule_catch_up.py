"""Phase 3a: a late scheduler still starts the day's run, a burst is dispatched in bulk,
and a backlog neither repeats messages nor hides dead runs. Real Postgres and Redis; only
the Celery publish is replaced."""
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import event, text

from src.db.models import BatchRun, Job, ScraperConfig
from src.db.session import SyncSessionLocal, sync_engine
from src.workers import tasks
from src.workers.scheduler_helpers import dispatch, health
from src.workers.scheduler_helpers.batch import BATCH_HARD_FORCE_MINUTES
from src.workers.scheduler_helpers.dispatch import (
    _dispatch_due_batches,
    _dispatch_due_jobs,
    _due_occurrence,
    redeliver,
)
from tests.test_batch_2b_scheduled import _batch, _runs
from tests.test_dispatch_due_jobs import _config, _jobs, _user

DAILY = {"frequency": "daily", "run_at_hour": 6, "run_at_minute": 0}
DUE = datetime(2026, 6, 12, 6, 0, tzinfo=UTC)  # a Friday


@pytest.fixture
def sent(monkeypatch):
    out: list[tuple[str, str]] = []
    monkeypatch.setattr(tasks.run_scrape_job, "apply_async",
                        lambda args, queue, **_k: out.append((args[0], queue)))
    return out


def _old(db, table: str, row_id: str, days: int = 2) -> None:
    """As if the row was made well before the schedule came due."""
    db.flush()
    stamp = ", updated_at = :t" if table == "scraper_configs" else ""
    db.execute(text(f"UPDATE {table} SET created_at = :t{stamp} WHERE id = :i"),
               {"t": DUE - timedelta(days=days), "i": row_id})
    db.commit()
    db.expire_all()


def _scheduled(db, schedule=DAILY) -> ScraperConfig:
    config = _config(db, _user(db).id, dict(schedule))
    _old(db, "scraper_configs", config.id)
    return config


# ── when it is due ───────────────────────────────────────────────────────────

@pytest.mark.parametrize("late", [2, 5, 60, 360])
def test_a_late_tick_still_starts_the_run_once(late):
    with SyncSessionLocal() as db:
        config = _scheduled(db)
        for extra in (0, 1):
            _dispatch_due_jobs(db, DUE + timedelta(minutes=late, seconds=5 + extra))
        (job,) = _jobs(db, config.id)
        assert (job.scheduled_for, job.status, job.trigger) == (DUE, "pending", "scheduled")


def test_too_late_does_not_start_it():
    with SyncSessionLocal() as db:
        config = _scheduled(db)
        _dispatch_due_jobs(db, DUE + timedelta(minutes=361))
        assert _jobs(db, config.id) == []


def test_midnight_and_month_end():
    late = {"frequency": "daily", "run_at_hour": 23, "run_at_minute": 59}
    assert _due_occurrence(late, datetime(2026, 7, 1, 0, 30, tzinfo=UTC)) == datetime(
        2026, 6, 30, 23, 59, tzinfo=UTC)
    month_end = {**late, "frequency": "monthly", "run_at_day_of_month": 31}
    assert _due_occurrence(month_end, datetime(2026, 7, 1, 0, 30, tzinfo=UTC)) == datetime(
        2026, 6, 30, 23, 59, tzinfo=UTC)
    friday = {**late, "frequency": "weekly", "run_at_weekday": 4}
    assert _due_occurrence(friday, datetime(2026, 6, 13, 0, 30, tzinfo=UTC)) == datetime(
        2026, 6, 12, 23, 59, tzinfo=UTC)
    # A minute early for tomorrow's midnight run: one key, whichever tick fires it.
    midnight = {"frequency": "daily", "run_at_hour": 0, "run_at_minute": 0}
    keys = {_due_occurrence(midnight, datetime(2026, 6, 12, 23, 59, 30, tzinfo=UTC)),
            _due_occurrence(midnight, datetime(2026, 6, 13, 0, 1, tzinfo=UTC))}
    assert keys == {datetime(2026, 6, 13, 0, 0, tzinfo=UTC)}


@pytest.mark.parametrize("column", ["created_at", "updated_at"])
def test_a_schedule_made_or_edited_since_does_not_catch_up(column):
    with SyncSessionLocal() as db:
        config = _scheduled(db)
        db.execute(text(f"UPDATE scraper_configs SET {column} = :t WHERE id = :i"),
                   {"t": DUE + timedelta(minutes=1), "i": config.id})
        db.commit()
        db.expire_all()
        _dispatch_due_jobs(db, DUE + timedelta(minutes=30))
        assert _jobs(db, config.id) == []


def test_a_run_under_way_at_the_time_is_an_overlap_not_a_missed_run():
    with SyncSessionLocal() as db:
        overlapped, earlier = _scheduled(db), _scheduled(db)
        for config, started, ended in ((overlapped, -20, 10), (earlier, -60, -30)):
            db.add(Job(id=str(uuid.uuid4()), user_id=config.user_id, trigger="manual",
                       scraper_config_id=config.id, status="done",
                       created_at=DUE + timedelta(minutes=started),
                       finished_at=DUE + timedelta(minutes=ended)))
        db.commit()
        _dispatch_due_jobs(db, DUE + timedelta(minutes=30))
        assert [j.trigger for j in _jobs(db, overlapped.id)] == ["manual"]
        assert sorted(j.trigger for j in _jobs(db, earlier.id)) == ["manual", "scheduled"]


# ── batches ──────────────────────────────────────────────────────────────────

def test_a_batch_catches_up_once_and_skips_an_overlap():
    with SyncSessionLocal() as db:
        missed, overlapped, new = (_batch(db, _user(db).id) for _ in range(3))
        for batch_id in (missed, overlapped):
            _old(db, "scraper_batches", batch_id)
        db.add(BatchRun(
            id=str(uuid.uuid4()), batch_id=overlapped, status="done", child_job_ids=[],
            user_id=db.execute(text("SELECT user_id FROM scraper_batches WHERE id = :i"),
                               {"i": overlapped}).scalar(),
            created_at=DUE - timedelta(minutes=20), completed_at=DUE + timedelta(minutes=10)))
        db.commit()
        for minutes in (30, 31):
            _dispatch_due_batches(db, DUE + timedelta(minutes=minutes))
            db.commit()
        (run,) = _runs(db, missed)
        assert run.scheduled_for == DUE
        assert [r.scheduled_for for r in _runs(db, overlapped)] == [None]
        assert _runs(db, new) == []  # made after that time


def test_a_batch_has_a_day_to_finish():
    assert BATCH_HARD_FORCE_MINUTES == 24 * 60


# ── the 06:00 rush ───────────────────────────────────────────────────────────

def test_a_burst_is_dispatched_in_bulk(monkeypatch):
    monkeypatch.setattr(dispatch, "_DISPATCH_CHUNK", 50)
    with SyncSessionLocal() as db:
        # Only these are due, whatever other tests left behind.
        db.execute(text("UPDATE scraper_configs SET active = false"))
        user = _user(db)
        ids = {_config(db, user.id, dict(DAILY)).id for _ in range(120)}
        db.commit()
        count = [0]

        def seen(*_a):
            count[0] += 1

        event.listen(sync_engine, "before_cursor_execute", seen)
        try:
            created = _dispatch_due_jobs(db, DUE)
        finally:
            event.remove(sync_engine, "before_cursor_execute", seen)
        got = {j.scraper_config_id for j in db.query(Job).filter(Job.id.in_(created))}
        assert ids <= got
        assert count[0] < 40, f"{count[0]} queries for {len(created)} jobs"


def test_a_chunk_that_fails_costs_only_itself(monkeypatch, sent):
    monkeypatch.setattr(dispatch, "_DISPATCH_CHUNK", 2)
    with SyncSessionLocal() as db:
        db.execute(text("UPDATE scraper_configs SET active = false"))
        user = _user(db)
        now = datetime.now(UTC)
        ids = [_config(db, user.id, {"frequency": "daily", "run_at_hour": now.hour,
                                     "run_at_minute": now.minute}).id for _ in range(4)]
        db.commit()
    real, calls = dispatch._scheduled_dispatch_blockers, [0]

    def blockers(*a):
        calls[0] += 1
        if calls[0] == 2:
            raise RuntimeError("database hiccup")
        return real(*a)

    monkeypatch.setattr(dispatch, "_scheduled_dispatch_blockers", blockers)
    for expected in (2, 4):  # the first chunk is enqueued; the next tick gets the other
        dispatch._dispatch_scheduled_jobs_impl()
        with SyncSessionLocal() as db:
            jobs = {j.id for j in db.query(Job).filter(Job.scraper_config_id.in_(ids))}
        assert len(jobs) == expected
        assert {j for j, _ in sent} >= jobs


@pytest.mark.parametrize("frequency", [[], {}, None, 7])
def test_a_malformed_schedule_is_never_due(frequency):
    assert _due_occurrence({**DAILY, "frequency": frequency}, DUE) is None


# ── backlog: no repeats, nothing hidden ──────────────────────────────────────

@pytest.fixture
def backlog(monkeypatch):
    """Five jobs waiting 3 hours and, behind them, one whose worker died."""
    monkeypatch.setattr(health, "_WATCHDOG_REQUEUE_LIMIT", 2)
    with SyncSessionLocal() as db:
        # Nothing another test left behind is this backlog's.
        db.execute(text("UPDATE jobs SET status = 'failed' WHERE status NOT IN "
                        "('done', 'failed', 'cancelled')"))
        user = _user(db)
        user.plan = "business"
        now = datetime.now(UTC)

        def job(**over):
            jid = str(uuid.uuid4())
            db.add(Job(id=jid, user_id=user.id, trigger="manual",
                       scraper_config_id=_config(db, user.id, {}).id, **over))
            db.flush()
            return jid

        waiting = [job(status="pending", created_at=now - timedelta(hours=3))
                   for _ in range(5)]
        dead = job(status="scraping", created_at=now - timedelta(hours=1),
                   started_at=now - timedelta(hours=1),
                   last_heartbeat_at=now - timedelta(minutes=30))
        db.commit()
    return waiting, dead


def _status(jid):
    with SyncSessionLocal() as db:
        job = db.get(Job, jid)
        return job.status, job.retry_count


def test_a_backlog_sends_each_job_once_and_recovers_the_dead_run(backlog, sent):
    waiting, dead = backlog
    for _ in range(3):
        health._watchdog_stuck_jobs_impl()
    assert _status(dead) == ("pending", 1)
    # The dead run first, then each waiting job: once each, on the plan's own queue.
    assert sent[0] == (dead, "scrape-priority")
    assert sorted(j for j, _ in sent) == sorted([*waiting, dead])
    assert {q for _, q in sent} == {"scrape-priority"}


def test_a_send_that_failed_costs_only_itself_until_the_next_sweep(
    backlog, sent, monkeypatch,
):
    waiting, _ = backlog
    jobs = [(j, 0) for j in waiting]
    real = tasks.run_scrape_job.apply_async
    tried = []

    def down_for(bad):
        def publish(args, queue, **_k):
            tried.append(args[0])
            if args[0] in bad:
                raise ConnectionError("broker down")
            real(args=args, queue=queue)
        monkeypatch.setattr(tasks.run_scrape_job, "apply_async", publish)

    down_for(set(waiting))
    assert redeliver(jobs) == 0 and len(tried) == 3  # gives up: each try waits its timeout
    down_for({waiting[0]})
    assert redeliver(jobs) == 4                      # one failure does not stop the rest
    down_for(set())
    assert redeliver(jobs) == 1                      # the one that failed
    assert redeliver(jobs) == 0                      # sent: not again for an hour
    assert redeliver([(waiting[0], 1)]) == 1         # a new attempt is not held back


def test_redelivery_is_capped_and_moves_on(backlog, sent, monkeypatch):
    waiting, _ = backlog
    monkeypatch.setattr(dispatch, "_REDELIVER_LIMIT", 3)
    jobs = [(j, 0) for j in waiting]
    assert (redeliver(jobs), redeliver(jobs), redeliver(jobs)) == (3, 2, 0)
    assert [j for j, _ in sent] == waiting


# ── start.sh ─────────────────────────────────────────────────────────────────

@pytest.mark.skipif(sys.platform == "win32", reason="runs start.sh under sh")
@pytest.mark.parametrize(("role", "name", "says"), [
    ("", "worker", "refusing to start worker"), ("", "beat", "refusing to start beat"),
    ("", "web", "refusing to start API"),
    ("worker", "jobs-2", "refusing to start worker"), ("api", "worker", "refusing to start API"),
    ("wroker", "jobs-2", "SERVICE_ROLE must be"),
])
def test_the_service_role_picks_the_process(tmp_path, role, name, says):
    # `python` stands in for both boot gates and refuses, so nothing is started.
    stub = tmp_path / "python"
    stub.write_text("#!/bin/sh\nexit 1\n")
    stub.chmod(0o755)
    script = Path(__file__).resolve().parents[1] / "start.sh"
    run = subprocess.run(
        ["sh", str(script)], capture_output=True, text=True, timeout=30, check=False,
        env={"PATH": f"{tmp_path}:/usr/bin:/bin", "SERVICE_ROLE": role,
             "RAILWAY_SERVICE_NAME": name})
    assert run.returncode == 1 and says in run.stdout
