"""E2E DB-backed tests for _dispatch_due_jobs — the scheduled single-config
dispatch core (Q7).

Exercises the full glue with a FIXED `now` (no real-clock flakiness): due-ness by
frequency + day, the record-limit gate, the dedup blocker, and that a created job
is a durable 'pending' row keyed to the config. Mirrors test_batch_2b_scheduled.
"""
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from src.api import quota
from src.api.auth import hash_password
from src.db.models import Job, ScraperConfig, User
from src.db.session import SyncSessionLocal
from src.workers.scheduler_helpers import dispatch
from src.workers.scheduler_helpers.dispatch import _dispatch_due_jobs

# Fixed tick: 2026-06-12 06:00 UTC — a Friday (weekday 4).
TICK = datetime(2026, 6, 12, 6, 0, tzinfo=UTC)


def _user(db: Session, records_used: int = 0, records_limit: int = 50) -> User:
    user = User(
        id=str(uuid.uuid4()),
        email=f"due_jobs_{uuid.uuid4().hex[:8]}@test.bridgeleads.io",
        password_hash=hash_password("TestPass123!"),
        plan="pro",
        records_used=records_used,
        records_limit=records_limit,
    )
    db.add(user)
    db.flush()
    return user


def _config(db: Session, user_id: str, schedule: dict, active: bool = True) -> ScraperConfig:
    config = ScraperConfig(
        id=str(uuid.uuid4()),
        user_id=user_id,
        name="Due Jobs Test",
        county="king",
        state="WA",
        record_type="probate",
        fields=["party_name"],
        enrichment=[],
        schedule=schedule,
        deliver={},
        active=active,
    )
    db.add(config)
    db.flush()
    return config


def _jobs(db: Session, config_id: str) -> list[Job]:
    return db.query(Job).filter(Job.scraper_config_id == config_id).all()


def test_due_daily_config_creates_pending_scheduled_job():
    with SyncSessionLocal() as db:
        config = _config(db, _user(db).id, {"frequency": "daily", "run_at_hour": 6, "run_at_minute": 0})
        created = _dispatch_due_jobs(db, TICK)
        db.commit()
        jobs = _jobs(db, config.id)
        assert len(jobs) == 1
        assert jobs[0].id in created
        assert jobs[0].status == "pending"
        assert jobs[0].trigger == "scheduled"


def test_manual_config_never_dispatched():
    with SyncSessionLocal() as db:
        config = _config(db, _user(db).id, {"frequency": "manual", "run_at_hour": 6, "run_at_minute": 0})
        created = _dispatch_due_jobs(db, TICK)
        db.commit()
        assert created == []
        assert _jobs(db, config.id) == []


def test_not_due_time_does_not_fire():
    with SyncSessionLocal() as db:
        config = _config(db, _user(db).id, {"frequency": "daily", "run_at_hour": 7, "run_at_minute": 0})
        created = _dispatch_due_jobs(db, TICK)  # tick is 06:00, target 07:00
        db.commit()
        assert created == []
        assert _jobs(db, config.id) == []


def test_weekly_fires_only_on_chosen_weekday():
    with SyncSessionLocal() as db:
        user_id = _user(db).id
        # TICK is a Friday (weekday 4).
        friday = _config(db, user_id, {"frequency": "weekly", "run_at_hour": 6, "run_at_minute": 0, "run_at_weekday": 4})
        monday = _config(db, user_id, {"frequency": "weekly", "run_at_hour": 6, "run_at_minute": 0, "run_at_weekday": 0})
        _dispatch_due_jobs(db, TICK)
        db.commit()
        assert len(_jobs(db, friday.id)) == 1
        assert len(_jobs(db, monday.id)) == 0


def test_record_limit_skips_dispatch():
    with SyncSessionLocal() as db:
        user = _user(db, records_used=50, records_limit=50)  # at limit
        config = _config(db, user.id, {"frequency": "daily", "run_at_hour": 6, "run_at_minute": 0})
        created = _dispatch_due_jobs(db, TICK)
        db.commit()
        assert created == []
        assert _jobs(db, config.id) == []


def test_dedup_blocks_second_dispatch_in_window():
    with SyncSessionLocal() as db:
        config = _config(db, _user(db).id, {"frequency": "daily", "run_at_hour": 6, "run_at_minute": 0})
        first = _dispatch_due_jobs(db, TICK)
        db.commit()
        assert len(first) == 1
        # An adjacent tick (06:01) within the dedup window must NOT create a 2nd
        # job — even though the first may already be terminal in a fast scrape.
        second = _dispatch_due_jobs(db, TICK + timedelta(minutes=1))
        db.commit()
        assert second == []
        assert len(_jobs(db, config.id)) == 1


def test_dedup_blocks_after_fast_scrape_finishes():
    # The real Q2 fix: even if the first scheduled job already FINISHED (done, no
    # longer active) inside the dedup window, the adjacent tick must not create a
    # second job. This exercises the recent-scheduled branch of the dedup guard,
    # distinct from the active-status branch covered above.
    with SyncSessionLocal() as db:
        config = _config(db, _user(db).id, {"frequency": "daily", "run_at_hour": 6, "run_at_minute": 0})
        first = _dispatch_due_jobs(db, TICK)
        assert len(first) == 1
        # Simulate a fast scrape that completed before the next tick.
        db.query(Job).filter(Job.id == first[0]).update({"status": "done"})
        db.commit()
        second = _dispatch_due_jobs(db, TICK + timedelta(minutes=1))
        db.commit()
        assert second == []
        assert len(_jobs(db, config.id)) == 1


def test_inactive_config_not_dispatched():
    with SyncSessionLocal() as db:
        config = _config(db, _user(db).id, {"frequency": "daily", "run_at_hour": 6, "run_at_minute": 0}, active=False)
        created = _dispatch_due_jobs(db, TICK)
        db.commit()
        assert created == []
        assert _jobs(db, config.id) == []


def test_scheduled_job_stamps_occurrence_key():
    # Migration 079: a dispatched scheduled job carries scheduled_for = the tick
    # truncated to the run minute (TICK is already 06:00:00), so the durable
    # unique (scraper_config_id, scheduled_for) can dedupe it.
    with SyncSessionLocal() as db:
        config = _config(db, _user(db).id, {"frequency": "daily", "run_at_hour": 6, "run_at_minute": 0})
        _dispatch_due_jobs(db, TICK)
        db.commit()
        jobs = _jobs(db, config.id)
        assert len(jobs) == 1
        assert jobs[0].scheduled_for == TICK


def test_duplicate_occurrence_insert_is_noop():
    # Durable backstop (Codex P1): even if the read-then-check pre-check is lost
    # to a concurrent race, the unique (scraper_config_id, scheduled_for) index
    # makes a SECOND insert for the same occurrence a no-op. Insert two rows for
    # the same (config, occurrence) directly (mimicking two racing beats) and
    # assert only one survives.
    from sqlalchemy.dialects.postgresql import insert as pg_insert

    def _occurrence_insert(db, config_id, user_id, occurrence):
        return db.execute(
            pg_insert(Job.__table__)
            .values(
                id=str(uuid.uuid4()), user_id=user_id, scraper_config_id=config_id,
                status="pending", trigger="scheduled", page_current=0, page_total=0,
                record_count=0, retry_count=0, scheduled_for=occurrence,
            )
            .on_conflict_do_nothing()
        ).rowcount

    with SyncSessionLocal() as db:
        user = _user(db)
        config = _config(db, user.id, {"frequency": "daily", "run_at_hour": 6, "run_at_minute": 0})
        first = _occurrence_insert(db, config.id, user.id, TICK)
        second = _occurrence_insert(db, config.id, user.id, TICK)
        db.commit()
        assert first == 1
        assert second == 0  # dup occurrence rejected by the unique index
        assert len(_jobs(db, config.id)) == 1


def test_null_occurrence_never_conflicts():
    # Manual / test / on-demand jobs (scheduled_for = NULL) are NULL-distinct, so
    # any number of them coexist — the occurrence index must not block them.
    # Only ONE may be active at a time (migration 104's one-active-run index, a
    # separate rule), so the earlier two are finished runs: this still proves the
    # occurrence index lets three NULL-occurrence jobs of one config coexist.
    from sqlalchemy.dialects.postgresql import insert as pg_insert

    with SyncSessionLocal() as db:
        user = _user(db)
        config = _config(db, user.id, {"frequency": "manual"})
        for status in ("done", "failed", "pending"):
            db.execute(
                pg_insert(Job.__table__).values(
                    id=str(uuid.uuid4()), user_id=user.id, scraper_config_id=config.id,
                    status=status, trigger="manual", page_current=0, page_total=0,
                    record_count=0, retry_count=0, scheduled_for=None,
                ).on_conflict_do_nothing()
            )
        db.commit()
        assert len(_jobs(db, config.id)) == 3


# ── The schedule is judged again, held, right before the run is created ───────

def _edited_during_dispatch(monkeypatch, config_id: str, **values):
    """Commit an edit after dispatch read the schedules, before it creates the run."""
    real = dispatch._scheduled_dispatch_blockers

    def edit_then_check(db, due, now):
        with SyncSessionLocal() as other:
            other.execute(update(ScraperConfig).where(ScraperConfig.id == config_id).values(**values))
            other.commit()
        return real(db, due, now)

    monkeypatch.setattr(dispatch, "_scheduled_dispatch_blockers", edit_then_check)


@pytest.mark.parametrize(("change", "runs"), [
    ({"schedule": {"frequency": "manual"}}, 0),
    ({"schedule": {"frequency": "daily", "run_at_hour": 9, "run_at_minute": 0}}, 0),
    ({"active": False}, 0),
    ({"name": "Renamed"}, 1),
])
def test_an_edit_saved_while_dispatch_runs_is_respected(monkeypatch, change, runs):
    with SyncSessionLocal() as db:
        config = _config(db, _user(db).id, {"frequency": "daily", "run_at_hour": 6, "run_at_minute": 0})
        config_id = config.id
        db.commit()
        _edited_during_dispatch(monkeypatch, config_id, **change)
        assert len(_dispatch_due_jobs(db, TICK)) == runs
        assert len(_jobs(db, config_id)) == runs


def _can_edit(config_id: str) -> bool:
    with SyncSessionLocal() as other:
        try:
            other.execute(select(ScraperConfig.id).where(ScraperConfig.id == config_id)
                          .with_for_update(nowait=True))
            return True
        except OperationalError:
            return False


def test_an_edit_waits_for_the_run_being_created_and_no_longer(monkeypatch):
    during: list[bool] = []
    with SyncSessionLocal() as db:
        # Over its limit, so the chunk creates nothing and still has to let go.
        user = _user(db, records_used=50, records_limit=50)
        user_id = user.id
        config_id = _config(db, user_id, {"frequency": "daily", "run_at_hour": 6,
                                          "run_at_minute": 0}).id
        db.commit()
        real = quota.quota_block_reason

        def seen(user):
            if user.id == user_id:
                during.append(_can_edit(config_id))
            return real(user)

        monkeypatch.setattr(quota, "quota_block_reason", seen)
        assert _dispatch_due_jobs(db, TICK) == []
        assert during == [False]
        assert _can_edit(config_id)
