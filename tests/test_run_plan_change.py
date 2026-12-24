"""The plan that applies to a run is the one the account has when the leads are capped.

The whole production task runs against the real test DB and Redis; only the county portal
and R2 are replaced (tests/test_job_degradations_wiring.py). Each test changes the account
or the job from a second session while the run is in flight, as Stripe or the watchdog would.
"""
from __future__ import annotations

import threading
import time
from pathlib import Path

import pytest
from sqlalchemy import text

from src.api.lead_actionability import DELIVERY_EXCLUDED_KEY, OVER_QUOTA
from src.db.session import SyncSessionLocal
from src.utils.data_exporter import DataExporter
from src.workers import tasks
from src.workers.tasks_helpers import plan_cap
from src.workers.tasks_helpers.status import release_quota_reservation
from tests.test_job_degradations_wiring import _RECORDS, _apply, make_job  # noqa: F401

_AGENCY = "plan = 'agency', records_limit = -1"
_ENDED = "entitlement_ends_at = now() - interval '1 minute'"
# Another attempt owns the job now: what the watchdog's re-queue and a new claim leave.
_REPLACED = "started_at = started_at + interval '1 second', retry_count = retry_count + 1"


def _sql(statement: str, **params):
    with SyncSessionLocal() as s:
        s.execute(text(statement), params)
        s.commit()


def _set_user(job_id: str, assignments: str) -> None:
    _sql(f"UPDATE users SET {assignments} "  # noqa: S608 -- constants in this file
         "WHERE id = (SELECT user_id FROM jobs WHERE id = :j)", j=job_id)


def _hold_reservation(job_id: str, count: int, window: str = "u.quota_period_start") -> None:
    """An earlier attempt of this job reserved ``count`` before it was replaced."""
    _sql(f"UPDATE jobs SET reserved_at = now(), reserved_count = :n, "  # noqa: S608 -- constants
         f"quota_period_start = {window} FROM users u WHERE jobs.id = :j AND u.id = jobs.user_id",
         n=count, j=job_id)


def _during_scrape(monkeypatch, change) -> None:
    """Run ``change()`` while the portal is being read: after the run loaded the account."""
    portal = tasks._run_scraper

    async def changed(*a, **k):
        change()
        return await portal(*a, **k)

    monkeypatch.setattr(tasks, "_run_scraper", changed)


def _result(job_id: str):
    """(job status, billed, the account's records_used)"""
    with SyncSessionLocal() as s:
        return tuple(s.execute(text(
            "SELECT j.status, j.billed_count, u.records_used FROM jobs j "
            "JOIN users u ON u.id = j.user_id WHERE j.id = :j"), {"j": job_id}).one())


def test_an_upgrade_to_unlimited_during_the_run_delivers_everything(
        make_job, redis_client, monkeypatch):  # noqa: F811
    job_id = make_job()
    _set_user(job_id, "records_limit = 1")
    _during_scrape(monkeypatch, lambda: _set_user(job_id, _AGENCY))
    _apply(job_id)
    assert _result(job_id) == ("done", _RECORDS, _RECORDS)


@pytest.mark.parametrize("downgrade", [
    "plan = 'pro', records_limit = 1",
    # Parked until the window ends, and the window ends during the run.
    "pending_plan = 'pro', pending_records_limit = 1, quota_period_end = now() - interval '1 minute'",
], ids=["at_once", "at_the_window_end"])
def test_a_downgrade_during_the_run_caps_the_delivery(
        make_job, redis_client, monkeypatch, downgrade):  # noqa: F811
    job_id = make_job()
    _set_user(job_id, _AGENCY)
    _during_scrape(monkeypatch, lambda: _set_user(job_id, downgrade))
    _apply(job_id)
    assert _result(job_id) == ("done", 1, 1)


@pytest.mark.parametrize("plan", ["records_limit = 5000", _AGENCY], ids=["finite", "unlimited"])
def test_an_account_that_ended_gets_nothing_even_with_a_reservation(
        make_job, redis_client, monkeypatch, plan):  # noqa: F811
    job_id = make_job()
    _set_user(job_id, f"records_used = 2, {plan}")
    _hold_reservation(job_id, 2)
    _during_scrape(monkeypatch, lambda: _set_user(job_id, _ENDED))
    _apply(job_id)
    assert _result(job_id) == ("done", 0, 0)  # and the reserved 2 are handed back


def test_a_reservation_from_an_ended_window_is_replaced_not_reused(
        make_job, redis_client):  # noqa: F811
    job_id = make_job()
    _set_user(job_id, "records_limit = 1")
    _hold_reservation(job_id, _RECORDS, "u.quota_period_start - interval '30 days'")
    _apply(job_id)
    assert _result(job_id) == ("done", 1, 1)


def test_a_retry_in_the_same_window_reuses_its_reservation(make_job, redis_client):  # noqa: F811
    job_id = make_job()
    _set_user(job_id, "records_limit = 2, records_used = 2")
    _hold_reservation(job_id, 2)
    _set_user(job_id, "records_limit = 3")  # room to start; the grant itself stays 2
    _apply(job_id)
    assert _result(job_id) == ("done", 2, 2)


def test_a_retry_after_a_downgrade_is_held_to_the_new_limit(make_job, redis_client):  # noqa: F811
    """The earlier attempt reserved 3; the plan is down to 5 with 3 used by other runs."""
    job_id = make_job()
    _set_user(job_id, "records_used = 6, records_limit = 5000")
    _hold_reservation(job_id, _RECORDS)
    real = tasks.run_grant
    # At the cap: an account already past its limit is refused before the run starts.
    with pytest.MonkeyPatch.context() as m:
        m.setattr(tasks, "run_grant", lambda db, **k: (
            _set_user(job_id, "records_limit = 5"), real(db, **k))[1])
        _apply(job_id)
    assert _result(job_id) == ("done", 2, 5)


def test_a_grace_deadline_passing_mid_decision_loses_no_reservation(
        make_job, redis_client, monkeypatch):  # noqa: F811
    """The window ended, so the held reservation is replaced; were the clock read again
    after that, the account would now be frozen and the old charge stranded."""
    job_id = make_job()
    _set_user(job_id, "records_used = 3, records_limit = 2")
    _hold_reservation(job_id, _RECORDS)
    real_state, real_grant = tasks.account_charge_state, tasks.run_grant

    def then_grace_ends(db, user_id, *, lock):
        out = real_state(db, user_id, lock=lock)
        time.sleep(1.2)
        return out

    def at_the_cap(db, **k):
        _set_user(job_id, "subscription_status = 'past_due', "
                          "quota_period_end = now() - interval '1 minute', "
                          "entitlement_grace_ends_at = clock_timestamp() + interval '1 second'")
        with pytest.MonkeyPatch.context() as m:
            m.setattr(tasks, "account_charge_state", then_grace_ends)
            granted = real_grant(db, **k)
        assert granted == 2
        return granted

    monkeypatch.setattr(tasks, "run_grant", at_the_cap)
    _set_user(job_id, "records_limit = 5000")
    _during_scrape(monkeypatch, lambda: _set_user(job_id, "records_limit = 2"))
    _apply(job_id)
    assert _result(job_id) == ("done", 2, 2)


def test_a_release_that_waits_out_a_rollover_leaves_the_new_window_alone(
        make_job, redis_client):  # noqa: F811
    job_id = make_job()
    _set_user(job_id, "records_used = 3")
    _hold_reservation(job_id, _RECORDS)
    _sql("UPDATE jobs SET status = 'cancelled' WHERE id = :j", j=job_id)

    def release():
        with SyncSessionLocal() as s:
            release_quota_reservation(s, job_id)

    with SyncSessionLocal() as roll:
        holder = roll.execute(text("SELECT pg_backend_pid()")).scalar_one()
        roll.execute(text(
            "UPDATE users SET records_used = 7, quota_period_start = quota_period_end, "
            "quota_period_end = quota_period_end + interval '30 days' "
            "WHERE id = (SELECT user_id FROM jobs WHERE id = :j)"), {"j": job_id})
        waiting = threading.Thread(target=release)
        waiting.start()
        for _ in range(100):  # until the release is blocked on the users row
            time.sleep(0.05)
            with SyncSessionLocal() as s:
                if s.execute(text("SELECT count(*) FROM pg_stat_activity WHERE "
                                  ":h = ANY(pg_blocking_pids(pid))"), {"h": holder}).scalar_one():
                    break
        else:
            pytest.fail("the release never waited")
        roll.commit()
        waiting.join(10)
    assert not waiting.is_alive()
    assert _result(job_id)[2] == 7
    with SyncSessionLocal() as s:  # the release ran to its end: the ended grant is cleared
        assert tuple(s.execute(text("SELECT reserved_at, reserved_count FROM jobs WHERE id = :j"),
                               {"j": job_id}).one()) == (None, 0)


def test_a_retry_after_an_upgrade_is_not_held_to_the_old_reservation(
        make_job, redis_client):  # noqa: F811
    job_id = make_job()
    _set_user(job_id, f"records_used = 1, {_AGENCY}")
    _hold_reservation(job_id, 1)
    _apply(job_id)
    assert _result(job_id) == ("done", _RECORDS, _RECORDS)  # charged once, not 1 + 3


def test_a_replaced_attempt_changes_no_quota_mark(make_job, redis_client, monkeypatch):  # noqa: F811
    job_id = make_job()
    real = plan_cap.mark_no_address_rows

    def replaced(db, **k):
        out = real(db, **k)
        db.commit()
        _sql("UPDATE results SET enrichment_data = CAST(:m AS json) WHERE job_id = :j",
             m=f'{{"{DELIVERY_EXCLUDED_KEY}": "{OVER_QUOTA}"}}', j=job_id)
        _sql(f"UPDATE jobs SET {_REPLACED} WHERE id = :j", j=job_id)  # noqa: S608 -- constant
        return out

    monkeypatch.setattr(plan_cap, "mark_no_address_rows", replaced)
    _apply(job_id)
    with SyncSessionLocal() as s:
        marked = s.execute(text(
            "SELECT count(*) FROM results WHERE job_id = :j AND enrichment_data->>:k = :r"),
            {"j": job_id, "k": DELIVERY_EXCLUDED_KEY, "r": OVER_QUOTA}).scalar_one()
    assert marked == _RECORDS
    status, billed, used = _result(job_id)
    assert status not in ("done", "failed") and (billed, used) == (0, 0)


# The leads reserved at the cap stay with the attempt that replaced this one; a cancel frees them.
@pytest.mark.parametrize(("taken", "used"), [
    (_REPLACED, _RECORDS), ("status = 'cancelled', finished_at = now()", 0)],
                         ids=["replaced", "cancelled"])
def test_an_attempt_that_lost_the_job_uploads_nothing_more(
        make_job, redis_client, monkeypatch, taken, used):  # noqa: F811
    job_id = make_job()
    uploads: list[str] = []
    lost: list[int] = []
    monkeypatch.setattr(DataExporter, "upload_to_r2",
                        lambda self, path, key: uploads.append(Path(path).name) or key)

    def taken_over(*_a, **_k):
        _sql(f"UPDATE jobs SET {taken} WHERE id = :j", j=job_id)  # noqa: S608 -- constants
        lost.append(len(uploads))

    monkeypatch.setattr(tasks, "_enqueue_skip_trace_rows", taken_over)
    _apply(job_id)
    assert lost == [1]  # taken over after the first export
    assert len(uploads) == 1  # never the re-export over the winner's file
    assert _result(job_id)[0] != "failed" and _result(job_id)[1:] == (0, used)


def test_every_export_has_its_own_local_file(make_job, redis_client, monkeypatch):  # noqa: F811
    """Two attempts on one machine must not write or delete each other's file."""
    job_id = make_job()
    names: list[str] = []
    monkeypatch.setattr(DataExporter, "_timestamped_path",
                        lambda self, base, ext: names.append(base) or self.export_dir / f"{base}.{ext}")
    _apply(job_id)
    assert _result(job_id)[0] == "done"
    assert len(names) == 2 and len(set(names)) == 2
