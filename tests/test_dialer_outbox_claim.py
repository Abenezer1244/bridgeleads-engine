"""A contact is sent to the dialer once, however many drains of its job run, and a row
whose drain was lost is recovered. Real Postgres, real drains; only the vendor POST and
the Celery publish are recorded instead of made. The fixtures' people are synthetic."""
import threading
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import delete, select, update

import src.workers.dialer_outbox as outbox
from src.db.models import DialerDelivery, Job, User
from src.workers.scheduler_helpers import dialer as sweep
from tests.test_privacy_authorize import _keyring  # noqa: F401 -- autouse keyring
from tests.test_privacy_dialer_outbox import _outbox, _states

PEOPLE = [(f"DOE P{i}", f"98765432{i:02d}") for i in range(6)]


@pytest.fixture
def posts(monkeypatch):
    posted, lock = [], threading.Lock()

    def deliver(connector, req, row):
        with lock:
            posted.append(row.result_id)
        row.status = "delivered"
        row.last_error = None

    monkeypatch.setattr(outbox, "_deliver_one", deliver)
    return posted


@pytest.fixture
def published(monkeypatch):
    ids = []
    monkeypatch.setattr(outbox.process_dialer_outbox, "delay", ids.append)
    return ids


async def _set(db, job, **values):
    await db.execute(update(DialerDelivery).where(DialerDelivery.job_id == job).values(**values))
    await db.commit()


def _ago(**kw):
    return datetime.now(UTC) - timedelta(**kw)


async def test_two_drains_at_once_send_each_contact_once(db, business_user, posts, published,
                                                         monkeypatch):
    import asyncio

    job, ids = await _outbox(db, business_user, *PEOPLE)
    both_have_read_the_rows = threading.Barrier(2)
    real = outbox.load_rule_snapshot

    def load(session):  # runs right after a drain selected its pending rows
        both_have_read_the_rows.wait(20)
        return real(session)

    monkeypatch.setattr(outbox, "load_rule_snapshot", load)
    await asyncio.gather(*(asyncio.to_thread(outbox.process_dialer_outbox, job)
                           for _ in range(2)))
    assert sorted(posts) == sorted(ids.values())
    assert {s[0] for s in (await _states(db, job)).values()} == {"delivered"}


async def test_a_worker_killed_after_the_post_does_not_send_again(db, business_user, posts,
                                                                  published, monkeypatch):
    job, ids = await _outbox(db, business_user, PEOPLE[0])

    def killed(db_, row):
        raise SystemExit

    with monkeypatch.context() as m:
        m.setattr(outbox, "_settle", killed)
        with pytest.raises(SystemExit):
            outbox.process_dialer_outbox(job)
    outbox.process_dialer_outbox(job)  # Celery redelivers it
    assert posts == list(ids.values())
    assert [s[0] for s in (await _states(db, job)).values()] == ["sending"]

    # Not while a worker could still be alive.
    await _set(db, job, touched_at=_ago(minutes=65))
    sweep.redrive_stranded_dialer_rows()
    assert [s[0] for s in (await _states(db, job)).values()] == ["sending"]
    await _set(db, job, touched_at=_ago(minutes=95))
    sweep.redrive_stranded_dialer_rows()
    status, error, _ = next(iter((await _states(db, job)).values()))
    assert status == "unknown" and "may already be" in error
    assert published == []


async def test_a_late_outcome_does_not_overwrite_a_row_that_moved_on(db, business_user, published,
                                                                     monkeypatch):
    from sqlalchemy import text

    from src.db.session import system_sync_session

    job, _ = await _outbox(db, business_user, PEOPLE[0])

    def moved_on(connector, req, row):
        with system_sync_session() as other:
            other.execute(text("UPDATE dialer_deliveries SET attempts=2 "
                               "WHERE id = :id"), {"id": row.id})
            other.commit()
        row.status, row.last_error = "failed", "HTTP 500"

    monkeypatch.setattr(outbox, "_deliver_one", moved_on)
    outbox.process_dialer_outbox(job)
    assert list((await _states(db, job)).values()) == [("sending", None, 2)]


async def test_lost_pending_rows_are_queued_again_once_per_interval(db, business_user, posts,
                                                                    published):
    job, _ = await _outbox(db, business_user, *PEOPLE[:2])
    sweep.redrive_stranded_dialer_rows()
    assert published == []  # NULL: queued before the column existed
    await _set(db, job, touched_at=_ago(minutes=5))
    sweep.redrive_stranded_dialer_rows()
    assert published == []  # a normal queue
    await _set(db, job, touched_at=_ago(minutes=31))
    sweep.redrive_stranded_dialer_rows()
    sweep.redrive_stranded_dialer_rows()
    assert published == [job]


@pytest.mark.parametrize("why", ["downgraded", "other vendor", "failed"])
async def test_rows_that_must_not_be_sent_are_never_queued_or_sent(db, business_user, posts,
                                                                   published, why):
    job, _ = await _outbox(db, business_user, PEOPLE[0])
    await _set(db, job, touched_at=_ago(hours=2))
    if why == "downgraded":
        await db.execute(update(User).where(User.id == business_user.id).values(plan="pro"))
        await db.commit()
    elif why == "other vendor":
        await _set(db, job, vendor_id="someoneelse")
    else:
        await _set(db, job, status="failed")
    sweep.redrive_stranded_dialer_rows()
    outbox.process_dialer_outbox(job)
    assert (published, posts) == ([], [])


async def test_a_failed_publish_is_retried_next_interval(db, business_user, monkeypatch):
    jobs = [(await _outbox(db, business_user, PEOPLE[i]))[0] for i in range(2)]
    for job in jobs:
        await _set(db, job, touched_at=_ago(hours=1))
    tried = []

    def broken(job_id):
        tried.append(job_id)
        raise ConnectionError("broker down")

    monkeypatch.setattr(outbox.process_dialer_outbox, "delay", broken)
    sweep.redrive_stranded_dialer_rows()
    assert sorted(tried) == sorted(jobs)  # one failure does not cost the other
    for job in jobs:
        await _set(db, job, touched_at=_ago(minutes=31))
    sweep.redrive_stranded_dialer_rows()
    assert len(tried) == 4


async def test_a_drain_that_claims_nothing_does_not_queue_itself(db, business_user, posts,
                                                                 published, monkeypatch):
    job, _ = await _outbox(db, business_user, PEOPLE[0])
    monkeypatch.setattr(outbox, "_claim", lambda db, row: False)
    outbox.process_dialer_outbox(job)
    assert (published, posts) == ([], [])


async def test_replay_and_materialize_stamp_the_rows(client, db, business_user, business_token,
                                                     published):
    job, ids = await _outbox(db, business_user, PEOPLE[0])
    row = (await db.execute(select(DialerDelivery).where(DialerDelivery.job_id == job))).scalar_one()
    config_id, uid = str(row.scraper_config_id), str(business_user.id)
    await _set(db, job, status="failed")
    r = await client.post(f"/scrapers/{config_id}/jobs/{job}/dialer-replay",
                          headers={"Authorization": f"Bearer {business_token}"})
    assert r.status_code == 200 and r.json()["replayed"] == 1, r.text
    db.expire_all()
    row = (await db.execute(select(DialerDelivery).where(DialerDelivery.job_id == job))).scalar_one()
    assert row.status == "pending" and row.touched_at > _ago(minutes=1)
    assert published == [job]

    # One that may already be in the dialer is re-sent only when asked for by name.
    await _set(db, job, status="unknown")
    url, auth = f"/scrapers/{config_id}/jobs/{job}/dialer-replay", {
        "Authorization": f"Bearer {business_token}"}
    assert (await client.post(url, headers=auth)).json()["replayed"] == 0
    assert (await client.post(url + "?include_unknown=true", headers=auth)
            ).json()["replayed"] == 1

    from types import SimpleNamespace

    from src.db.session import system_sync_session

    await db.delete(row)
    await db.commit()
    with system_sync_session() as s:
        sweep._materialize_dialer_outbox(
            s, SimpleNamespace(id=job, user_id=uid), SimpleNamespace(id=config_id),
            "phoneburner", [{"id": next(iter(ids.values()))}])
        s.commit()
    row = (await db.execute(select(DialerDelivery).where(DialerDelivery.job_id == job))).scalar_one()
    assert row.touched_at > _ago(minutes=1)


def test_the_sweep_survives_a_redrive_failure(monkeypatch):
    from src.workers import scheduler

    ran = []

    def broken():
        raise RuntimeError("boom")

    monkeypatch.setattr(scheduler, "redrive_stranded_dialer_rows", broken)
    monkeypatch.setattr(scheduler, "_dialer_push_sweep_impl", lambda: ran.append(1))
    scheduler.dialer_push_sweep()
    assert ran == [1]


# ── The sweep's claim and what it promises are one transaction ────────────────

async def _sweep_state(db, job) -> tuple[bool, int]:
    db.expire_all()
    claimed = (await db.execute(select(Job.dialer_pushed_at).where(Job.id == job))).scalar()
    return claimed is not None, len(await _states(db, job))


async def test_a_worker_killed_before_the_rows_are_saved_does_not_lose_the_push(
        db, business_user, published, monkeypatch):
    job, ids = await _outbox(db, business_user, *PEOPLE)
    await db.execute(delete(DialerDelivery).where(DialerDelivery.job_id == job))
    await db.commit()

    def killed(*args):
        raise SystemExit

    with monkeypatch.context() as m:
        m.setattr(sweep, "_materialize_dialer_outbox", killed)
        with pytest.raises(SystemExit):
            sweep._dialer_push_sweep_impl()
    assert await _sweep_state(db, job) == (False, 0)
    sweep._dialer_push_sweep_impl()
    assert await _sweep_state(db, job) == (True, len(ids))
    assert published == [job]


async def test_a_drain_that_could_not_be_queued_is_left_to_the_redrive(
        db, business_user, published, monkeypatch):
    job, ids = await _outbox(db, business_user, *PEOPLE)
    await db.execute(delete(DialerDelivery).where(DialerDelivery.job_id == job))
    await db.commit()

    def broker_down(job_id):
        raise ConnectionError("broker down")

    with monkeypatch.context() as m:
        m.setattr(outbox.process_dialer_outbox, "delay", broker_down)
        sweep._dialer_push_sweep_impl()
    assert await _sweep_state(db, job) == (True, len(ids))
    await _set(db, job, touched_at=_ago(minutes=31))
    sweep.redrive_stranded_dialer_rows()
    assert published == [job]
