"""A worker process that is really killed mid-run: no lead lost, repeated or billed twice.

The run executes in a child interpreter against the real test DB and Redis, stops at a
chosen point and is killed there by the operating system (no exception, no cleanup, no
rollback of its own). The production recovery (watchdog, queue_missed_deliveries) then
runs here. Only the county portal and the email/webhook publishes are replaced.
"""
from __future__ import annotations

import os
import subprocess
import sys
import textwrap
import threading
from pathlib import Path

import pytest
from sqlalchemy import text

import src.workers.webhook_delivery as wd
from src.config import settings
from src.db.models import Job
from src.db.session import SyncSessionLocal
from src.workers import delivery, tasks
from src.workers.scheduler_helpers import dispatch
from src.workers.scheduler_helpers.health import _watchdog_stuck_jobs_impl
from tests.test_job_degradations_wiring import _RECORDS, make_job  # noqa: F401 -- fixture

_CHILD = textwrap.dedent('''
    import json, sys, time
    from src.scrapers.base_scraper import ScrapedRecord
    from src.config import settings
    from src.workers import delivery, tasks
    from src.workers.tasks_helpers import finalize
    import src.workers.webhook_delivery as wd

    job_id, where, records = sys.argv[1], sys.argv[2], json.loads(sys.argv[3])
    settings.API_BASE_URL = "https://api.test.bridgeleads.io"

    async def portal(*a, **k):
        return [ScrapedRecord(**r) for r in records]

    def say(line):
        print(line, flush=True)

    def stop(*a, **k):
        say("STOPPED")
        time.sleep(300)

    tasks._run_scraper = portal
    delivery.deliver_job_email.delay = lambda **k: say("EMAIL")
    wd.deliver_job_webhook.delay = lambda *a, **k: say("WEBHOOK")
    module, name = {"enriching": (tasks, "_run_inline_enrichment"),
                    "billed_uncommitted": (finalize, "_set_status"),
                    "done": (tasks, "_announce_done"),
                    "email_queued": (tasks, "_channel_settled")}[where]
    setattr(module, name, stop)
    tasks.run_scrape_job.apply(args=[job_id])
    say("FINISHED")
''')


def _run_until_killed(job_id: str, where: str, records: str) -> list[str]:
    """Run the job in its own process, kill it once it reaches ``where``; what it said."""
    child = subprocess.Popen(  # noqa: S603 -- our own interpreter and script
        [sys.executable, "-c", _CHILD, job_id, where, records],
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
        cwd=Path(__file__).parents[1], env=os.environ.copy())
    giving_up = threading.Timer(120, child.kill)
    giving_up.start()
    said = []
    try:
        for line in child.stdout:
            said.append(line.strip())
            if said[-1] in ("STOPPED", "FINISHED"):
                break
    finally:
        giving_up.cancel()
        child.kill()
        child.wait()
        child.stdout.close()
    said = [s for s in said if s in ("EMAIL", "WEBHOOK", "STOPPED", "FINISHED")]
    assert said[-1:] == ["STOPPED"], said
    return said[:-1]


def _sql(sql: str, **params):
    with SyncSessionLocal() as s:
        rows = s.execute(text(sql), params)
        got = rows.all() if rows.returns_rows else None
        s.commit()
        return got


def _state(job_id: str) -> dict:
    (row,) = _sql(
        "SELECT j.status, j.billing_applied_at IS NOT NULL AS billed, j.billed_count, j.record_count, "
        "u.records_used, (SELECT count(*) FROM results r WHERE r.job_id = j.id) AS leads, "
        " (SELECT count(*) FROM delivered_records d WHERE d.first_job_id = j.id) AS claims "
        "FROM jobs j JOIN users u ON u.id = j.user_id WHERE j.id = :j", j=job_id)
    return dict(row._mapping)


_COMPLETE = {"status": "done", "billed": True, "billed_count": _RECORDS, "record_count": _RECORDS,
             "records_used": _RECORDS, "leads": _RECORDS, "claims": _RECORDS}


@pytest.fixture
def run(make_job, monkeypatch):  # noqa: F811
    """A pending run with an email and a webhook, its portal's records, and what this
    process queues."""
    import asyncio
    import json
    from dataclasses import asdict

    job_id = make_job()
    with SyncSessionLocal() as s:
        config_id = s.get(Job, job_id).scraper_config_id
    _sql("UPDATE scraper_configs SET deliver = CAST(:d AS json) WHERE id = :c", c=config_id,
         d='{"emails": ["owner@test.bridgeleads.io"], '
           '"webhook_url": "https://hooks.example.test/run-done", "webhook_secret": "s"}')
    records = json.dumps([asdict(r) for r in asyncio.run(tasks._run_scraper())], default=str)
    queued: list[str] = []
    monkeypatch.setattr(settings, "API_BASE_URL", "https://api.test.bridgeleads.io", raising=False)
    monkeypatch.setattr(delivery.deliver_job_email, "delay", lambda **k: queued.append("EMAIL"))
    monkeypatch.setattr(wd.deliver_job_webhook, "delay", lambda *a, **k: queued.append("WEBHOOK"))
    return job_id, records, queued


@pytest.mark.parametrize("where", ["enriching", "billed_uncommitted"])
def test_killed_before_it_is_done_the_run_is_repeated_and_billed_once(run, monkeypatch, where):
    job_id, records, queued = run
    assert _run_until_killed(job_id, where, records) == []
    dead = _state(job_id)
    assert dead["status"] not in ("done", "failed", "pending")
    assert not dead["billed"]  # nothing it had not committed survives it

    resent: list[str] = []
    monkeypatch.setattr(dispatch, "redeliver", lambda jobs, *a, **k: resent.extend(
        str(j[0]) if isinstance(j, tuple) else str(j) for j in jobs))
    _watchdog_stuck_jobs_impl()
    assert _state(job_id)["status"] == dead["status"], "its worker may still be alive"
    _sql("UPDATE jobs SET last_heartbeat_at = now() - interval '1 hour' WHERE id = :j", j=job_id)
    _watchdog_stuck_jobs_impl()
    assert _state(job_id)["status"] == "pending"
    assert job_id in resent

    assert tasks.run_scrape_job.apply(args=[job_id]).successful()
    assert _state(job_id) == _COMPLETE
    assert queued == ["EMAIL", "WEBHOOK"]


@pytest.mark.parametrize(("where", "sent_before", "sent_after"), [
    ("done", [], ["EMAIL", "WEBHOOK"]),
    # Between queueing the email and recording it: the one point where it goes twice.
    # Losing it would be worse. The leads and the bill are not touched.
    ("email_queued", ["EMAIL"], ["EMAIL", "WEBHOOK"]),
])
def test_killed_after_it_is_done_the_delivery_still_goes_out(run, where, sent_before, sent_after):
    job_id, records, queued = run
    assert _run_until_killed(job_id, where, records) == sent_before
    assert _state(job_id) == _COMPLETE

    assert tasks.queue_missed_deliveries() == 0, "its worker may still be at it"
    _sql("UPDATE jobs SET delivery_due_at = now() WHERE id = :j AND delivery_due_at IS NOT NULL", j=job_id)
    assert tasks.queue_missed_deliveries() == 1
    assert queued == sent_after
    assert tasks.queue_missed_deliveries() == 0
    tasks.run_scrape_job.apply(args=[job_id])  # the broker hands the dead worker's message on
    assert _state(job_id) == _COMPLETE
    assert queued == sent_after
