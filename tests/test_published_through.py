"""A county that has published less than the window asked for: the job's window ends where
the county's did, so the next "since last run" comes back for the rest. The production
task on the real test database; the county portal and R2 are replaced."""
from __future__ import annotations

# ruff: noqa: F811 -- make_job is a fixture imported from the wiring tests
from datetime import datetime, timedelta

from src.db.models import Job
from src.db.session import SyncSessionLocal
from src.scrapers.base_scraper import ScrapedRecord
from src.workers import tasks
from src.workers.tasks_helpers.dates import _resolve_date_range
from tests.test_job_degradations_wiring import _apply, make_job  # noqa: F401 -- fixture


def _run(monkeypatch, make_job, outcome_says: dict) -> Job:
    asked: list = []

    async def portal(_cls, date_from, date_to, *_a, outcome=None, **_k):
        asked.append(date_to)
        outcome.update(outcome_says)
        return [ScrapedRecord(date_recorded=date_from, party_name="ESTATE OF EXAMPLE", doc_type="Probate",
                              parcel_id="555500001", property_address="1 EXAMPLE AVE, SEATTLE, WA 98101",
                              mailing_address="1 EXAMPLE AVE, SEATTLE, WA 98101", raw_html_hash="ab" * 16)]

    job_id = make_job()  # its fixture replaces the portal too, so ours goes in after it
    monkeypatch.setattr(tasks, "_run_scraper", portal)
    _apply(job_id)
    with SyncSessionLocal() as s:
        job = s.get(Job, job_id)
        s.expunge_all()
    job.asked = asked[0]
    return job


def test_the_next_run_starts_after_what_the_county_had_published(make_job, redis_client, monkeypatch):
    published = (datetime.now() - timedelta(days=4)).strftime("%m/%d/%Y")
    job = _run(monkeypatch, make_job, {"complete": False, "covered_to": published})
    assert (job.status, job.records_found, job.date_to) == ("done", 1, published)
    start, _end = _resolve_date_range({"range_mode": "since_last_run"}, config_id=job.scraper_config_id,
                                      job_id=None, user_plan="business", record_type="probate")
    assert datetime.strptime(start, "%m/%d/%Y") == datetime.strptime(published, "%m/%d/%Y") + timedelta(days=1)


def test_a_whole_window_keeps_its_own_end(make_job, redis_client, monkeypatch):
    job = _run(monkeypatch, make_job, {"complete": True, "covered_to": None})
    assert job.status == "done" and job.date_to == job.asked


def test_the_shorter_window_survives_a_retried_progress_write(make_job, redis_client, monkeypatch):
    published = (datetime.now() - timedelta(days=4)).strftime("%m/%d/%Y")
    real, tries = tasks._set_progress, []

    def flaky(db, job, **kw):
        if "records_found" in kw and kw["records_found"] == 1:
            tries.append(1)
            if len(tries) == 1:
                db.rollback()  # what the real one does when its write fails
                return False
        return real(db, job, **kw)

    monkeypatch.setattr(tasks, "_set_progress", flaky)
    job = _run(monkeypatch, make_job, {"complete": False, "covered_to": published})
    assert len(tries) == 2 and (job.status, job.date_to) == ("done", published)
