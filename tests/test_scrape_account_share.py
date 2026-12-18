"""One account runs at most half of the scrape slots (owner decision 2026-12-12).

The share is checked where a worker claims a job (claim_attempt, under a per-account
advisory lock); a job past the share stays pending and is offered again later by
run_scrape_job (_defer_for_share). Real DB, real Redis, the production helpers.
"""
import base64
import json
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
