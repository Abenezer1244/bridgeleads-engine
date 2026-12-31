"""One account runs at most half of the scrape slots (owner decision 2026-12-12).

The share is checked where a worker claims a job (claim_attempt, under a per-account
advisory lock); a job past the share stays pending and is offered again later by
run_scrape_job (_defer_for_share). Real DB, real Redis, the production helpers.
"""
import base64
import json
import secrets
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from src.config import settings
from src.db.models import Job, ScraperConfig
from src.db.session import SyncSessionLocal
from src.workers import tasks
from src.workers.tasks_helpers.status import AtShare, account_slot_cap, claim_attempt


def _config(s, user_id: str) -> str:
    cfg = ScraperConfig(
        id=str(uuid.uuid4()), user_id=user_id, name="share", county="pierce", state="WA",
        record_type="probate", fields=[], enrichment=[], schedule={}, deliver={}, active=True)
    s.add(cfg)
    s.flush()
    return cfg.id


def _job(user_id: str, status: str = "pending", **kw) -> str:
    """A job on its own config (one active run per config is a unique index)."""
    with SyncSessionLocal() as s:
        job = Job(id=str(uuid.uuid4()), user_id=user_id, scraper_config_id=_config(s, user_id),
                  status=status, trigger="manual", **kw)
        s.add(job)
        s.commit()
        return job.id


def _running(user_id: str, n: int) -> None:
    now = datetime.now(UTC)
    for _ in range(n):
        _job(user_id, "scraping", started_at=now, last_heartbeat_at=now)


def _status(job_id: str) -> str:
    with SyncSessionLocal() as s:
        return s.execute(text("SELECT status FROM jobs WHERE id = :j"), {"j": job_id}).scalar_one()


def _claim(job_id: str, user_id: str, cap: int):
    with SyncSessionLocal() as s:
        return claim_attempt(s, job_id, user_id=user_id, cap=cap)


def test_the_cap_is_half_the_slots(monkeypatch):
    for total, cap in ((8, 4), (9, 4), (2, 1), (1, 1), (0, None)):
        monkeypatch.setattr(settings, "SCRAPE_SLOTS_TOTAL", total)
        assert account_slot_cap() == cap


def test_an_account_at_its_share_waits_and_another_account_still_starts(starter_user, business_user):
    a, b = starter_user.id, business_user.id
    _running(a, 2)
    waiting = _job(a)
    assert _claim(waiting, a, cap=2) == AtShare(0)
    assert _status(waiting) == "pending"
    other = _job(b)
    won = _claim(other, b, cap=2)
    assert won is not None and not isinstance(won, AtShare)
    assert _status(other) == "queued"
    # Below the share the same account claims as before.
    token = _claim(waiting, a, cap=3)
    assert token is not None and not isinstance(token, AtShare)


def test_a_cancelled_run_still_on_its_worker_counts(starter_user):
    a = starter_user.id
    now = datetime.now(UTC)
    _job(a, "cancelled", started_at=now, last_heartbeat_at=now)  # worker not stopped yet
    _job(a, "cancelled", started_at=now, last_heartbeat_at=None)  # worker acknowledged exit
    _job(a, "done", started_at=now, last_heartbeat_at=now)
    assert isinstance(_claim(_job(a), a, cap=1), AtShare)


def test_a_job_that_is_not_claimable_is_not_deferred(starter_user):
    a = starter_user.id
    _running(a, 1)
    assert _claim(_job(a, "cancelled"), a, cap=1) is None


def test_the_claim_waits_for_the_accounts_lock(starter_user):
    """Two workers claiming for one account are serialized, so both cannot count the
    same free slot. Held from another connection, the lock must stall the claim."""
    a = starter_user.id
    job = _job(a)
    result = {}
    with SyncSessionLocal() as holder:
        holder.execute(text("SELECT pg_advisory_xact_lock(hashtext(:k))"), {"k": f"scrape-share:{a}"})
        t = threading.Thread(target=lambda: result.setdefault("r", _claim(job, a, cap=1)))
        t.start()
        time.sleep(1.0)
        assert "r" not in result and _status(job) == "pending"
        # A run starts for the account while the claim waits; the claim must see it.
        _running(a, 1)
        holder.rollback()
    t.join(10)
    assert isinstance(result["r"], AtShare)


def _published(redis_client, job_id: str) -> list[dict]:
    """The run_scrape_job messages for job_id waiting in the test broker's queues."""
    found = []
    for queue in ("scrape", "scrape-priority"):
        for raw in redis_client.lrange(queue, 0, -1):
            msg = json.loads(raw)
            args, kwargs, _ = json.loads(base64.b64decode(msg["body"]))
            if args == [job_id]:
                found.append({"queue": queue, "kwargs": kwargs, "eta": msg["headers"].get("eta"),
                              "raw": raw})
    return found


@pytest.fixture
def at_share(starter_user, monkeypatch, redis_client):
    monkeypatch.setattr(settings, "SCRAPE_SLOTS_TOTAL", 2)  # cap 1
    a = starter_user.id
    _running(a, 1)
    job = _job(a)
    yield job
    for m in _published(redis_client, job):
        redis_client.lrem(m["queue"], 0, m["raw"])
    redis_client.delete(f"scrape-share-wait:{job}:0")


def test_a_job_past_the_share_is_offered_again_later(at_share, redis_client):
    tasks.run_scrape_job(at_share)
    assert _status(at_share) == "pending"
    [msg] = _published(redis_client, at_share)
    assert msg["queue"] == "scrape"  # starter plan, no routed queue in a direct call
    assert msg["eta"]  # a countdown, not an immediate re-offer
    first = msg["kwargs"]["share_wait"]
    assert first.startswith("0:")
    assert redis_client.get(f"scrape-share-wait:{at_share}:0") == first
    # The wake-up uses its token up and hands a new one on.
    tasks.run_scrape_job(at_share, share_wait=first)
    second = [m["kwargs"]["share_wait"] for m in _published(redis_client, at_share)
              if m["kwargs"]["share_wait"] != first]
    assert len(second) == 1
    assert redis_client.get(f"scrape-share-wait:{at_share}:0") == second[0]


def test_copies_of_a_waiting_job_end_instead_of_looping(at_share, redis_client):
    tasks.run_scrape_job(at_share)
    [msg] = _published(redis_client, at_share)
    token = msg["kwargs"]["share_wait"]
    tasks.run_scrape_job(at_share, share_wait=token)  # the chain moves on
    tasks.run_scrape_job(at_share, share_wait=token)  # a redelivery of that wake-up
    tasks.run_scrape_job(at_share)                     # a watchdog resend
    tasks.run_scrape_job(at_share, share_wait="7:from-an-older-attempt")
    assert len(_published(redis_client, at_share)) == 2
    # Even with the lease gone (expired), a wake-up minted for an older attempt ends.
    redis_client.delete(f"scrape-share-wait:{at_share}:0")
    tasks.run_scrape_job(at_share, share_wait="7:from-an-older-attempt")
    assert len(_published(redis_client, at_share)) == 2


def test_a_retry_not_due_yet_is_not_offered(starter_user, monkeypatch, redis_client):
    monkeypatch.setattr(settings, "SCRAPE_SLOTS_TOTAL", 2)
    a = starter_user.id
    _running(a, 1)
    job = _job(a, retry_count=1, next_retry_at=datetime.now(UTC) + timedelta(minutes=20))
    tasks.run_scrape_job(job)
    assert _published(redis_client, job) == []
    assert redis_client.get(f"scrape-share-wait:{job}:1") is None
    assert _status(job) == "pending"


def test_a_failed_re_offer_frees_the_lease_for_the_watchdog(at_share, redis_client, monkeypatch):
    def broker_down(*a, **kw):
        raise ConnectionError("broker unreachable")

    monkeypatch.setattr(tasks.run_scrape_job, "apply_async", broker_down)
    tasks.run_scrape_job(at_share)
    assert redis_client.get(f"scrape-share-wait:{at_share}:0") is None
    assert _status(at_share) == "pending"


def test_a_stale_wake_up_with_a_free_slot_does_not_start_a_newer_retry(starter_user, monkeypatch):
    monkeypatch.setattr(settings, "SCRAPE_SLOTS_TOTAL", 8)
    a = starter_user.id
    job = _job(a, retry_count=1)  # generation 1, due now
    tasks.run_scrape_job(job, share_wait="0:minted-for-generation-0")
    assert _status(job) == "pending"


# ─── Fair admission (item 14): a free slot goes to the account running fewest ──

from src.workers.tasks_helpers.status import Admitted, admit_next_scrape  # noqa: E402


def _user(plan: str = "starter") -> str:
    from src.api.auth import hash_password

    uid = str(uuid.uuid4())
    with SyncSessionLocal() as s:
        s.execute(text("INSERT INTO users (id, email, email_hmac, password_hash, plan) "
                       "VALUES (:u, :e, :h, :p, :plan)"),
                  {"u": uid, "e": f"fair_{uid[:8]}@bl.test", "h": uuid.uuid4().hex,
                   "p": hash_password(secrets.token_urlsafe(16)), "plan": plan})
        s.commit()
    return uid


def _aged(job_id: str, seconds: int) -> None:
    """Make a job look created ``seconds`` ago (older jobs come first within an account)."""
    with SyncSessionLocal() as s:
        s.execute(text("UPDATE jobs SET created_at = now() - make_interval(secs => :n) "
                       "WHERE id = :j"), {"n": seconds, "j": job_id})
        s.commit()


def _admit(delivered: str, cap: int):
    with SyncSessionLocal() as s:
        return admit_next_scrape(s, delivered, cap)


def test_the_next_free_slot_goes_to_the_account_running_fewest(db):
    """A runs 1 and has 5 older jobs waiting, C runs 2, B runs none and has 1 newer
    job: the slot A's message brings goes to B."""
    a, b, c = _user(), _user(), _user()
    _running(a, 1)
    _running(c, 2)
    a_jobs = [_job(a) for _ in range(5)]
    for i, j in enumerate(a_jobs):
        _aged(j, 600 - i)
    b_job = _job(b)
    got = _admit(a_jobs[0], cap=2)
    assert isinstance(got, Admitted) and got.job_id == b_job
    assert _status(b_job) == "queued" and _status(a_jobs[0]) == "pending"
    got = _admit(a_jobs[0], cap=2)  # next slot: A (1 running) before C (2, at the cap)
    assert isinstance(got, Admitted) and got.job_id == a_jobs[0]


def test_accounts_running_the_same_number_take_turns(db):
    """Equal counts: the account admitted longest ago goes first, not the oldest job."""
    a, b = _user(), _user()
    long_ago = datetime.now(UTC) - timedelta(hours=2)
    _job(a, "done", started_at=datetime.now(UTC))  # A was admitted a moment ago
    _job(b, "done", started_at=long_ago)
    a_job, b_job = _job(a), _job(b)
    _aged(a_job, 3600)  # A's job is far older
    got = _admit(a_job, cap=4)
    assert isinstance(got, Admitted) and got.job_id == b_job


def test_an_account_at_its_cap_is_never_admitted_and_its_job_is_deferred(db):
    a = _user()
    _running(a, 2)
    waiting = _job(a)
    assert _admit(waiting, cap=2) == AtShare(0)
    assert _status(waiting) == "pending"


def test_priority_and_standard_plans_keep_their_own_queues(db):
    """A priority (Business/Agency) delivery admits only priority jobs and a standard
    delivery only standard ones, whatever the counts."""
    std, prio = _user("starter"), _user("business")
    _running(std, 1)
    std_job, prio_job = _job(std), _job(prio)
    got = _admit(std_job, cap=4)
    assert isinstance(got, Admitted) and got.job_id == std_job
    got = _admit(prio_job, cap=4)
    assert isinstance(got, Admitted) and got.job_id == prio_job


def test_eight_simultaneous_admissions_share_the_slots_fairly(db):
    """Eight free slots at once, all of them A's messages: the slots go round the
    three accounts (A 3, B 3, C 2), never by message order, and none passes the cap."""
    a, b, c = _user(), _user(), _user()
    a_jobs = [_job(a) for _ in range(40)]
    b_jobs = [_job(b) for _ in range(3)]
    c_jobs = [_job(c) for _ in range(3)]
    results: list = []
    barrier = threading.Barrier(8)

    def worker(i):
        barrier.wait()
        results.append(_admit(a_jobs[i], cap=4))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    admitted = [r.job_id for r in results if isinstance(r, Admitted)]
    assert len(admitted) == len(set(admitted)) == 8
    per_account = sorted(len([j for j in admitted if j in jobs])
                         for jobs in (a_jobs, b_jobs, c_jobs))
    assert per_account == [2, 3, 3]


def test_a_worker_runs_the_fairer_job_and_offers_the_delivered_one_again(
        db, monkeypatch, redis_client):
    """Through run_scrape_job: A's message runs B's job (whose county has no connector,
    so it ends at once, no network) and A's job is published again, not delayed."""
    monkeypatch.setattr(settings, "SCRAPE_SLOTS_TOTAL", 4)
    a, b = _user(), _user()
    _running(a, 1)
    a_job = _job(a)
    with SyncSessionLocal() as s:
        cfg = ScraperConfig(id=str(uuid.uuid4()), user_id=b, name="fair", county="nowhere",
                            state="WA", record_type="probate", fields=[], enrichment=[],
                            schedule={}, deliver={}, active=True)
        s.add(cfg)
        s.flush()
        b_job = str(uuid.uuid4())
        s.add(Job(id=b_job, user_id=b, scraper_config_id=cfg.id, status="pending", trigger="manual"))
        s.commit()
    try:
        tasks.run_scrape_job(a_job)
        assert _status(b_job) not in ("pending", "queued"), "the worker ran B's job"
        assert _status(a_job) == "pending"
        [again] = _published(redis_client, a_job)
        assert again["eta"] is None and again["kwargs"] == {}
    finally:
        for m in _published(redis_client, a_job):
            redis_client.lrem(m["queue"], 0, m["raw"])


# ─── Migration 191: the index admission's rotation read relies on ─────────────

import importlib.util  # noqa: E402
import pathlib  # noqa: E402
import re  # noqa: E402


def _mig191():
    path = pathlib.Path(__file__).resolve().parents[1] / "alembic" / "versions" / (
        "191_jobs_user_started_index.py")
    spec = importlib.util.spec_from_file_location("_mig191", path)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    return mig


def _autocommit():
    from src.db.session import sync_engine
    return sync_engine.connect().execution_options(isolation_level="AUTOCOMMIT")


def _index_row(conn):
    return conn.execute(text(
        "SELECT pg_get_indexdef(i.indexrelid), i.indisvalid FROM pg_index i "
        "JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = 'ix_jobs_user_started'")).first()


def test_migration_191_runs_down_and_up_again_and_rebuilds_another_shape():
    mig = _mig191()
    with _autocommit() as conn:
        try:
            assert _index_row(conn) == (mig._INDEX_DEF, True), "migration 191's index is missing"
            mig._drop(conn)
            assert _index_row(conn) is None
            mig._build_index(conn)
            mig._build_index(conn)  # a rerun changes nothing
            assert _index_row(conn) == (mig._INDEX_DEF, True)
            conn.execute(text(f"DROP INDEX CONCURRENTLY public.{mig._INDEX}"))
            conn.execute(text(f"CREATE INDEX CONCURRENTLY {mig._INDEX} ON public.jobs (user_id)"))
            mig._build_index(conn)
            assert _index_row(conn) == (mig._INDEX_DEF, True)
        finally:
            mig._build_index(conn)


def test_migration_191_refuses_a_name_owned_by_something_else():
    mig = _mig191()
    with _autocommit() as conn:
        try:
            mig._drop(conn)
            conn.execute(text(f"CREATE TABLE public.{mig._INDEX} (id int)"))
            with pytest.raises(RuntimeError, match="not an index on public.jobs"):
                mig._build_index(conn)
        finally:
            conn.execute(text(f"DROP TABLE IF EXISTS public.{mig._INDEX}"))
            mig._build_index(conn)


def test_the_model_declares_the_index_and_autogenerate_skips_it():
    idx = {i.name: i for i in Job.__table__.indexes}["ix_jobs_user_started"]
    assert [c.name for c in idx.columns] == ["user_id", "started_at"] and not idx.unique
    env = (pathlib.Path(__file__).resolve().parents[1] / "alembic" / "env.py").read_text(encoding="utf-8")
    assert '"ix_jobs_user_started"' in re.search(r"CONCURRENT_INDEXES = \{(.*?)\}", env, re.S).group(1)


# ─── Review fixes: exit acknowledgement, crash hook, stale generation, shortcut ─

def _cfg_job(user_id: str, county: str = "nowhere", status: str = "pending", **kw) -> str:
    with SyncSessionLocal() as s:
        cfg = ScraperConfig(id=str(uuid.uuid4()), user_id=user_id, name="fair", county=county,
                            state="WA", record_type="probate", fields=[], enrichment=[],
                            schedule={}, deliver={}, active=True)
        s.add(cfg)
        s.flush()
        job_id = str(uuid.uuid4())
        s.add(Job(id=job_id, user_id=user_id, scraper_config_id=cfg.id, status=status,
                  trigger="manual", **kw))
        s.commit()
        return job_id


def _row(job_id: str):
    with SyncSessionLocal() as s:
        return s.execute(text("SELECT status, started_at, last_heartbeat_at FROM jobs WHERE id = :j"),
                         {"j": job_id}).one()


def test_an_admitted_job_cancelled_before_its_heartbeat_releases_its_slot(db, monkeypatch, redis_client):
    """Admission claims B's job; it is cancelled before the task body starts the
    heartbeat. The task's exit must still acknowledge it, or B's slot stays taken."""
    from src.api.middleware import security
    from src.workers.tasks_helpers.status import account_slots_busy

    monkeypatch.setattr(settings, "SCRAPE_SLOTS_TOTAL", 4)
    b = _user()
    b_job = _cfg_job(b)

    def cancel_it():
        with SyncSessionLocal() as s:
            s.execute(text("UPDATE jobs SET status = 'cancelled' WHERE id = :j"), {"j": b_job})
            s.commit()

    monkeypatch.setattr(security, "register_connector_domains_from_db", cancel_it)
    tasks.run_scrape_job(b_job)
    status, started_at, heartbeat = _row(b_job)
    assert status == "cancelled" and started_at is not None
    assert heartbeat is None, "the cancelled attempt's exit was not acknowledged"
    with SyncSessionLocal() as s:
        assert account_slots_busy(s, b) == 0


def test_a_crash_right_after_admission_fails_the_admitted_job(db, monkeypatch, redis_client):
    """An exception between admission and the task body: on_failure must fail the job
    it admitted (not leave it queued for the watchdog)."""
    from src.api.middleware import security

    monkeypatch.setattr(settings, "SCRAPE_SLOTS_TOTAL", 4)
    a, b = _user(), _user()
    _running(a, 1)
    a_job, b_job = _cfg_job(a), _cfg_job(b)

    def crash():
        raise RuntimeError("boom after admission")

    monkeypatch.setattr(security, "register_connector_domains_from_db", crash)
    try:
        tasks.run_scrape_job.apply(args=[a_job])  # eager: runs on_failure like a worker
        assert _row(b_job)[0] == "failed", "the admitted job was left for the watchdog"
        assert _row(a_job)[0] == "pending"
    finally:
        for m in _published(redis_client, a_job):
            redis_client.lrem(m["queue"], 0, m["raw"])


def test_a_stale_wake_up_admits_nothing_under_the_lock(db):
    """The wake-up was minted for generation 0; the job is now generation 1 and due.
    Checked under the admission lock: nothing is claimed, the newer retry included."""
    a = _user()
    job = _job(a, retry_count=1)
    assert admit_next_scrape_with_gen(job, generation=0) is None
    assert _status(job) == "pending"
    got = admit_next_scrape_with_gen(job, generation=1)
    assert isinstance(got, Admitted) and got.job_id == job


def admit_next_scrape_with_gen(job_id: str, generation: int):
    with SyncSessionLocal() as s:
        return admit_next_scrape(s, job_id, 4, generation=generation)


def test_a_capped_backlog_defers_without_a_full_admission_for_a_while(db, redis_client):
    """Own account at its share and a full admission just found nothing: the next such
    delivery defers at once. A job below its share still gets a full admission."""
    a, b = _user(), _user()
    _running(a, 2)
    key = "scrape-admission-none:scrape"
    redis_client.delete(key)
    try:
        waiting = _job(a)
        with SyncSessionLocal() as s:
            assert tasks._admit(tasks._redis(), s, waiting, 2, "starter", None, True, 0) == AtShare(0)
        assert redis_client.exists(key)
        b_job = _job(b)  # B becomes admissible inside the shortcut's window
        with SyncSessionLocal() as s:
            assert tasks._admit(tasks._redis(), s, waiting, 2, "starter", None, True, 0) == AtShare(0)
        assert _status(b_job) == "pending"  # the shortcut skipped the full admission
        with SyncSessionLocal() as s:  # B's own delivery is below its share: full admission
            got = tasks._admit(tasks._redis(), s, b_job, 2, "starter", None, False, 0)
        assert isinstance(got, Admitted) and got.job_id == b_job
    finally:
        redis_client.delete(key)


@pytest.mark.parametrize("where", ["bootstrap", "rls_session"])
def test_an_admitted_job_cancelled_then_a_bootstrap_failure_still_releases_its_slot(
        db, monkeypatch, redis_client, where):
    """Cancelled after admission, then the task fails before its body (the connector
    refresh, or opening the RLS session): its exit is still acknowledged."""
    from src.api.middleware import security
    from src.db import session as db_session

    monkeypatch.setattr(settings, "SCRAPE_SLOTS_TOTAL", 4)
    b = _user()
    b_job = _cfg_job(b)

    def cancel_then_fail(*_a, **_k):
        with SyncSessionLocal() as s:
            s.execute(text("UPDATE jobs SET status = 'cancelled' WHERE id = :j"), {"j": b_job})
            s.commit()
        raise RuntimeError(f"{where} failed")

    if where == "bootstrap":
        monkeypatch.setattr(security, "register_connector_domains_from_db", cancel_then_fail)
    else:
        monkeypatch.setattr(db_session, "rls_sync_session", cancel_then_fail)
    tasks.run_scrape_job.apply(args=[b_job])
    status, started_at, heartbeat = _row(b_job)
    assert status == "cancelled" and started_at is not None
    assert heartbeat is None, "the cancelled attempt's exit was not acknowledged"


def test_a_retry_that_moves_on_during_admission_is_not_claimed_by_the_old_wake_up(db):
    """The wake-up's generation (0) matches under the lock; before the selection runs,
    the job moves to retry 1. The selection must not claim that newer retry."""
    from sqlalchemy import event

    a = _user()
    job = _job(a)
    moved = []

    def move_on(_conn, _cursor, statement, *_rest):
        if "oldest" in statement and not moved:
            moved.append(1)
            with SyncSessionLocal() as other:
                other.execute(text("UPDATE jobs SET retry_count = 1 WHERE id = :j"), {"j": job})
                other.commit()

    with SyncSessionLocal() as s:
        conn = s.connection()
        event.listen(conn, "before_cursor_execute", move_on)
        try:
            got = admit_next_scrape(s, job, 4, generation=0)
        finally:
            event.remove(conn, "before_cursor_execute", move_on)
    assert moved, "the selection statement was not reached"
    assert got is None and _status(job) == "pending"
