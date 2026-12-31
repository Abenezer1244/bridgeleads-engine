"""scripts/run_timing_report.sql: the numbers the shared-scraping decision rests on."""
from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

from src.db.models import Job, JobLog, ScraperConfig
from src.db.session import SyncSessionLocal

_SQL = (Path(__file__).parents[1] / "scripts" / "run_timing_report.sql").read_text(encoding="utf-8")


def test_the_report_splits_time_and_counts_repeat_questions():
    from tests.test_workers import _create_sync_user

    county = f"timing-{uuid.uuid4().hex[:8]}"
    # 20:00 UTC yesterday is the same Pacific day for every run below, in any season.
    t = (datetime.now(UTC) - timedelta(days=1)).replace(hour=20, minute=0, second=0, microsecond=0)

    def at(s: float) -> datetime:
        return t + timedelta(seconds=s)

    with SyncSessionLocal() as db:
        a, b = _create_sync_user(db), _create_sync_user(db)

        def run(user, start: float, *, window="09/01/2026", mode="rolling_90", lookup=True,
                doc_types=None):
            cfg = ScraperConfig(id=str(uuid.uuid4()), user_id=user.id, name="t", county=county,
                                state="WA", record_type="probate", doc_types=doc_types,
                                schedule={})
            db.add(cfg)
            db.flush()
            job = Job(id=str(uuid.uuid4()), user_id=user.id, scraper_config_id=cfg.id,
                      status="done", created_at=at(start - 30), started_at=at(start),
                      finished_at=at(start + 400), date_from=window, date_to="11/30/2026",
                      records_found=10, breakdown_already_delivered=8)
            db.add(job)
            db.flush()
            lines = [(-500, "Connecting to county portal..."),   # an earlier attempt's lines
                     (-400, "Looking up property and mailing addresses..."),
                     (-1, "Date range: x (mode: since_last_run)"),
                     (1, f"Date range: x (mode: {mode})"), (0, "Connecting to county portal..."), (100, "Scrape complete: 10 records found")]
            if lookup:
                lines.append((110, "Looking up property and mailing addresses..."))
            for offset, message in lines:
                db.add(JobLog(id=str(uuid.uuid4()), job_id=job.id, level="info", message=message,
                              created_at=at(start + offset)))
            db.flush()

        try:
            run(a, -500, mode="since_last_run")  # never shared, so not a first asker either
            run(a, 0)
            run(a, 500)                          # same customer, same question
            run(b, 1000)                         # another customer, same question
            run(b, 1500, window="10/01/2026")    # a different question
            run(b, 2000, doc_types=["lis_pendens"])   # a different question
            run(a, 2500)                         # a's again, after b asked too
            run(b, 3000, window="10/02/2026", lookup=False)   # cannot be timed

            cur = db.connection().connection.cursor()   # no parameters: the file holds a bare %
            cur.execute(_SQL)
            names = [c[0] for c in cur.description]
            rows = [dict(zip(names, r, strict=True)) for r in cur.fetchall()]
        finally:
            db.rollback()   # nothing here was committed

    (row,) = [r for r in rows if r["county"] == county]
    assert (row["runs"], row["measured"]) == (8, 7)
    assert (row["scrape_s_p50"], row["prepare_s_p50"], row["after_s_p50"]) == (100, 10, 290)
    assert row["wait_s_p95"] == 30
    assert (row["candidate_runs"], row["same_question"], row["same_question_other_customer"]) == (7, 3, 2)
    assert (row["rows_found"], row["rows_already_delivered"]) == (80, 64)
    assert [r for r in rows if r["county"] == "ALL"][0]["runs"] >= 8
