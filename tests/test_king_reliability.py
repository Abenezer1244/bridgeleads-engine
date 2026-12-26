"""King reliability (items 14 to 17): totals reconcile before anything is billed, every
lookup ends, a failed city shows on its batch, and three alerts fire once when a problem
starts. Real Postgres and the real scrape task; only the portal and R2 are replaced.
"""
from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from src.api import lead_qualification as lq
from src.api.run_breakdown import RowPartition, not_reconciled
from src.db.models import Job
from src.db.session import SyncSessionLocal
from src.workers import data_quality as dq
from src.workers import king_lookup_deadline as deadline
from src.workers import king_owner_evidence
from tests.test_batch_force_deadline import _run_with as _batch_run
from tests.test_batch_force_deadline import _state, _sweep
from tests.test_king_strict_qualification import _filing, _pin, county  # noqa: F401 -- fixture
from tests.test_snohomish_strict_run import _USERS, _cleanup, _job  # noqa: F401 -- autouse teardown


def _sql(statement: str, **params):
    with SyncSessionLocal() as s:
        out = s.execute(text(statement), params)
        rows = out.all() if out.returns_rows else None
        s.commit()
        return rows


def _run_with(minutes_running: float, child_statuses: list[str]) -> tuple[str, list[str]]:
    """A batch run whose account `_cleanup` deletes: later files count King rows."""
    run_id, jobs = _batch_run(minutes_running, child_statuses)
    _USERS.append(str(_sql("SELECT user_id AS u FROM batch_runs WHERE id = :r", r=run_id)[0].u))
    return run_id, jobs


# ── 14: totals reconcile ────────────────────────────────────────────────────────────────

def _partition(**over) -> RowPartition:
    return RowPartition(**{"new": 3, **over})


@pytest.mark.parametrize("over, expected, found, retried, ok", [
    ({}, 3, 3, False, True),
    ({}, 3, 5, False, True),                      # the source repeated two records
    ({}, 4, 4, False, False),                     # a row was lost
    ({}, 2, 2, False, False),                     # a row nobody collected
    ({}, 2, 2, True, True),                       # an earlier attempt saved the third
    ({}, 4, 4, True, False),
    ({}, 3, 2, False, False),
    ({}, 3, None, False, False),
    ({"new": 2, "unclassified": 1}, 3, 3, False, False),
])
def test_what_counts_as_reconciled(over, expected, found, retried, ok):
    part = _partition(**over)
    why = not_reconciled(part, expected_rows=expected, present=min(expected, part.persisted),
                         records_found=found, retried=retried)
    assert (why is None) is ok, why


def test_a_row_of_an_earlier_attempt_never_stands_in_for_a_lost_one():
    assert not_reconciled(_partition(), expected_rows=3, present=2, records_found=3, retried=True)


def _lose_a_row(monkeypatch):
    real = king_owner_evidence.prepare_run

    def losing(db, job_id, *a, **k):
        db.execute(text("DELETE FROM results WHERE id = (SELECT id FROM results WHERE job_id = :j LIMIT 1)"),
                   {"j": job_id})
        return real(db, job_id, *a, **k)

    monkeypatch.setattr(king_owner_evidence, "prepare_run", losing)


def _two_leads(county):  # noqa: F811
    pins = [_pin(), _pin()]
    for pin in pins:
        county.answer(pin, "DOE JANE")
    return [_filing(p, "DOE JANE") for p in pins]


def test_a_run_that_lost_a_row_fails_and_bills_nothing(county, monkeypatch):  # noqa: F811
    from src.workers import ops_alerts

    alerts = []
    monkeypatch.setattr(ops_alerts, "send_ops_alert", lambda *a, **k: alerts.append(a) or True)
    records = _two_leads(county)
    _lose_a_row(monkeypatch)
    job = county.run("probate", records)
    row = _sql("SELECT status, billing_applied_at, error_message, user_id FROM jobs WHERE id = :j", j=job)[0]
    assert (row.status, row.billing_applied_at) == ("failed", None)
    assert "you were not charged" in row.error_message
    assert _sql("SELECT records_used AS n FROM users WHERE id = :u", u=row.user_id)[0].n == 0
    assert _sql("SELECT count(*) AS n FROM delivered_records WHERE user_id = :u", u=row.user_id)[0].n == 0
    assert "run_not_reconciled" in [a[0] for a in alerts]


def test_a_run_whose_totals_agree_finishes(county):  # noqa: F811
    records = _two_leads(county)
    assert tuple(_job(county.run("probate", [*records, records[0]]))) == ("done", 2), "a repeat is not a loss"


# ── 16: a failed city shows on its batch ────────────────────────────────────────────────

def test_a_failed_city_makes_the_batch_partial_and_names_it():
    run_id, (whole, short) = _run_with(5, ["done", "done"])
    _sql("INSERT INTO job_degradations (job_id, reason, detail) VALUES (:j, 'sources_missing', 'Bellevue, Burien')",
         j=short)
    _sweep()
    status, jobs, failed = _state(run_id, [whole, short])
    assert (status, jobs) == ("partial", ["done", "done"])
    assert [(f["job_id"], f["code"], f["reason"]) for f in failed] == [
        (short, "sources_missing", "Bellevue, Burien not collected")]


def test_a_retry_that_collects_every_city_clears_the_gap():
    from src.workers.tasks_helpers.degradation import record_missing_sources

    run_id, (child,) = _run_with(5, ["done"])
    with SyncSessionLocal() as s:
        started = s.execute(text("UPDATE jobs SET started_at = now() WHERE id = :j RETURNING started_at"),
                            {"j": child}).scalar()
        s.commit()
        record_missing_sources(s, child, ["Bellevue"], started)
        record_missing_sources(s, child, [], started)
        # an attempt the watchdog replaced says nothing more
        record_missing_sources(s, child, ["Burien"], started - timedelta(minutes=9))
    _sweep()
    assert _state(run_id, [child])[0] == "done"


@pytest.mark.asyncio
async def test_the_connector_reports_the_city_it_could_not_collect(monkeypatch):
    from src.scrapers import king_wa_code_violation as kcv
    from src.scrapers.king_cv_sources import base
    from tests.test_king_cv_sources import _connector

    monkeypatch.setattr(base.time, "sleep", lambda s: None)
    _connector(monkeypatch, fail={"bellevue"})
    scraper = kcv.KingWACodeViolationScraper()
    await scraper.scrape("08/01/2026", "09/14/2026")
    assert scraper.missing_sources == ["Bellevue"]


def test_the_city_a_run_could_not_collect_is_kept_with_the_job(county):  # noqa: F811
    records = [_filing(_pin(), None, source="seattle_sdci_code_violations")]
    job = county.run("code_violation", records, missing=["Bellevue"])
    assert [r.detail for r in _sql("SELECT detail FROM job_degradations WHERE job_id = :j AND "
                                   "reason = 'sources_missing'", j=job)] == ["Bellevue"]


# ── 15: every lookup ends ───────────────────────────────────────────────────────────────

WAITING = {
    "property": ("probate", {"property_lookup_deferred": True}, "property_lookup_outcome"),
    "mailing": ("probate", {"mailing_lookup_deferred": True}, "mailing_recovery_outcome"),
    "tax_owner": ("tax_delinquent", {"owner_lookup_deferred": True}, "owner_recovery_outcome"),
    "case_owner": ("code_violation", {"source": "bellevue_code_enforcement"}, "cv_owner_recovery_outcome"),
    "owner_check": ("probate", {"qualification_policy": "king_strict_v1", "delivery_excluded_reason": "not_qualified",
                                "owner_evidence": {"match": "pending"}}, "owner_recovery_outcome"),
    "case_mailing": ("code_violation", {"source": "sammamish_code_enforcement", "kc_pin_status": "matched",
                                        "qualification_policy": "code_violation_v1"}, "mailing_recovery_outcome"),
}


def _waiting(kind: str, *, county_name="king") -> str:
    record_type, ed, _ = WAITING[kind]
    run_id, (job,) = _run_with(5, ["done"])
    _sql("UPDATE scraper_configs SET county = :c, state = 'WA', record_type = :rt WHERE id = "
         "(SELECT scraper_config_id FROM jobs WHERE id = :j)", c=county_name, rt=record_type, j=job)
    rid = str(uuid.uuid4())
    named = "DOE JANE" if kind in ("mailing", "owner_check", "property", "case_mailing") else None
    _sql("INSERT INTO results (id, job_id, user_id, parcel_id, property_address, mailing_address, party_name, "
         "is_duplicate, enrichment_data) SELECT :r, id, user_id, :p, :a, :m, :n, false, "
         "CAST(:e AS json) FROM jobs WHERE id = :j", r=rid, j=job, p=_pin(),
         a=None if kind == "property" else "1 WAIT ST, SEATTLE, WA",
         m=None if kind in ("mailing", "case_mailing") else "PO BOX 1", n=named, e=json.dumps(ed))
    return rid


def _ed(rid) -> dict:
    return _sql("SELECT enrichment_data AS ed FROM results WHERE id = :r", r=rid)[0].ed


def _age(rid, days):
    _sql("UPDATE results SET enrichment_data = (enrichment_data::jsonb || jsonb_build_object(:k, "
         "now() - make_interval(days => :d)))::json WHERE id = :r", k=deadline.SINCE_KEY, d=days, r=rid)


@pytest.mark.parametrize("kind", list(WAITING))
def test_a_lookup_nobody_reached_ends_after_the_deadline(kind):
    outcome = WAITING[kind][2]
    rid = _waiting(kind)
    deadline.settle_overdue_lookups()
    assert deadline.SINCE_KEY in _ed(rid) and outcome not in _ed(rid), "the first tick only starts the clock"
    _age(rid, deadline.DEADLINE_DAYS - 1)
    deadline.settle_overdue_lookups()
    assert outcome not in _ed(rid)
    _age(rid, deadline.DEADLINE_DAYS + 1)
    assert deadline.settle_overdue_lookups()[kind] >= 1
    assert _ed(rid)[outcome] == "gave_up"
    assert deadline.settle_overdue_lookups()[kind] == 0, "settled once"


def test_another_county_keeps_waiting():
    rid = _waiting("mailing", county_name="pierce")
    deadline.settle_overdue_lookups()
    assert deadline.SINCE_KEY not in _ed(rid)


def test_an_ended_owner_check_no_longer_reads_as_pending():
    row = {"party_name": "DOE JANE", "parcel_id": "0123456789", "property_address": "1 WAIT ST, SEATTLE, WA",
           "mailing_address": "PO BOX 1", "enrichment_data": {"qualification_policy": "king_strict_v1",
                                                              "qualification_record_type": "probate"}}
    assert lq.qualification_state(row) == "enrichment_pending"
    row["enrichment_data"]["owner_recovery_outcome"] = "gave_up"
    assert lq.qualification_state(row) == "not_qualified"


def test_the_deadline_task_is_scheduled_and_registered():
    from src.workers.scheduler import app

    entry = app.conf.beat_schedule["settle-overdue-king-lookups"]["task"]
    assert entry in app.tasks and "src.workers.king_lookup_deadline" in app.conf.include


# ── 17: alerts when a problem starts ────────────────────────────────────────────────────

class History:
    """One config's finished King runs, oldest first."""

    def __init__(self, record_type):
        self.record_type = record_type
        _, (job,) = _run_with(5, ["done"])
        self.config, self.user = _sql("SELECT scraper_config_id AS c, user_id AS u FROM jobs WHERE id = :j", j=job)[0]
        _sql("DELETE FROM jobs WHERE id = :j", j=job)
        _sql("UPDATE scraper_configs SET county = 'king', state = 'WA', record_type = :rt WHERE id = :c",
             rt=record_type, c=self.config)

    def run(self, hours_ago, *, rows=0, unnamed=0, doc_type="DEATH CERTIFICATE", source="king_landmark_json",
            new=None, repeats=None) -> str:
        job = str(uuid.uuid4())
        with SyncSessionLocal() as s:
            s.add(Job(id=job, user_id=self.user, scraper_config_id=self.config, status="done", trigger="manual",
                      finished_at=datetime.now(UTC) - timedelta(hours=hours_ago),
                      breakdown_new=new, breakdown_already_delivered=repeats))
            s.commit()
        if rows:
            _sql("INSERT INTO results (id, job_id, user_id, party_name, doc_type, is_duplicate, enrichment_data) "
                 "SELECT gen_random_uuid(), :j, :u, CASE WHEN n > :un THEN 'DOE JANE' END, :d, false, "
                 "json_build_object('source', CAST(:s AS text)) FROM generate_series(1, :n) n",
                 j=job, u=self.user, un=unnamed, d=doc_type, s=source, n=rows)
        return job

    def kinds(self, job) -> list[str]:
        with SyncSessionLocal() as s:
            row = s.execute(text(dq._JOB_SQL), {"job_id": job}).mappings().one()
            return [w["kind"] for w in dq.king_checks(s, row)]


def test_missing_owners_alert_once_when_they_start():
    h = History("probate")
    for age in (72, 60, 48):
        h.run(age, rows=30)
    first, second = h.run(24, rows=20, unnamed=18), h.run(12, rows=20, unnamed=18)
    assert h.kinds(first) == ["king_missing_owner"]
    assert h.kinds(second) == [], "the same problem is not a second alert"


def test_an_owner_a_sweep_found_later_was_still_missing_when_the_run_finished():
    """King tax names arrive after the run, so a normal run is not worse than its past."""
    h = History("tax_delinquent")
    for age in (72, 60, 48):
        old = h.run(age, rows=30, source="king_county_delinquent_taxes")
        _sql("UPDATE results SET enrichment_data = (enrichment_data::jsonb || "
             "'{\"owner_recovery_outcome\": \"found\"}')::json WHERE job_id = :j", j=old)
    assert "king_missing_owner" not in h.kinds(h.run(1, rows=20, unnamed=20, source="king_county_delinquent_taxes"))


@pytest.mark.parametrize("record_type, doc_type, source, wrong", [
    ("probate", "DEATH CERTIFICATE", "king_landmark_json", False),
    ("probate", "LETTERS OF GUARDIANSHIP", "king_landmark_json", True),
    ("death_certificate", "QUIT CLAIM DEED", "king_landmark_json", True),
    ("divorce", "DECREE OF DISSOLUTION", "king_landmark_json", False),
    ("trustee_sale", "Notice of Trustee Sale", "queen_anne_news", False),
    ("trustee_sale", "Certificate of Delinquency", "king_opendata", True),
    ("code_violation", "NOTICE OF VIOLATION", "bellevue_code_enforcement", False),
    ("code_violation", "NOTICE OF VIOLATION", "some_other_city", True),
])
def test_rows_of_another_type_alert(record_type, doc_type, source, wrong):
    h = History(record_type)
    assert ("king_wrong_type_saved" in h.kinds(h.run(1, rows=2, doc_type=doc_type, source=source))) is wrong


def test_all_duplicate_runs_alert_on_the_third_and_not_again():
    h = History("probate")
    h.run(50, new=4, repeats=20)
    runs = [h.run(age, new=0, repeats=20) for age in (40, 30, 20, 10)]
    assert [h.kinds(j) for j in runs] == [[], [], ["king_all_duplicates"], []]


def test_an_empty_run_is_not_an_all_duplicate_run():
    h = History("probate")
    runs = [h.run(age, new=0, repeats=0) for age in (30, 20, 10)]
    assert h.kinds(runs[-1]) == []


def test_the_alert_carries_counts_only(monkeypatch):
    from src.workers import ops_alerts

    sent = []
    monkeypatch.setattr(ops_alerts, "send_ops_alert", lambda *a, **k: sent.append(a) or True)
    h = History("probate")
    job = h.run(1, rows=2, doc_type="LETTERS OF GUARDIANSHIP")
    with SyncSessionLocal() as s:
        dq.check_job(s, job)
    assert [(a[0], a[1]) for a in sent] == [("king_wrong_type_saved", "king/WA/probate")]
    assert "DOE" not in " ".join(sent[0])
