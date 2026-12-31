"""Clark strict qualification, clark_strict_v1: a probate, death-certificate, pre-foreclosure
or auction lead is delivered and billed only with an owner the county's Fact Sheet names for its
own parcel, a property address and a mailing address.

Real Postgres, Redis and scrape task. Replaced: the recorder's result rows (real row shape, names
invented), and the county's HTTP answers (the live page markup, tests/test_clark_pic.py).
"""
from __future__ import annotations

import csv
import io
import json
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from kombu.exceptions import OperationalError
from sqlalchemy import text

from src.api import lead_qualification as lq
from src.api.lead_actionability import withheld_sql
from src.api.lead_qualification import CLARK_STRICT_TYPES, POLICY_CLARK_STRICT
from src.config import settings
from src.db.models import BatchRun, CountyConnector, Job, NtsNotice, ScraperBatch, ScraperConfig
from src.db.session import SyncSessionLocal
from src.scrapers.clark_wa import ClarkWAScraper
from src.scrapers.enrichment import clark_pic as cp
from src.utils.data_exporter import DataExporter
from src.workers import clark_owner_evidence as evidence
from src.workers import cv_late_delivery as late
from src.workers import mailing_recovery, tasks
from src.workers.batch_export import render_combined_csv
from tests.test_clark_pic import (  # noqa: F401 -- autouse: Clark on, no pacing, clean source state
    _clark_enabled_and_fast,
    _clean_source_state,
    _page,
    _Resp,
)
from tests.test_snohomish_strict_run import (  # noqa: F401 -- autouse teardown
    _cleanup,
    _new_user,
)

_DOC = {"probate": "LACK OF PROBATE AFFIDAVIT", "death_certificate": "DEATH CERTIFICATE",
        "pre_foreclosure": "LIS PENDENS"}
_MAIL = ["PO BOX 9", "VANCOUVER WA , 98660"]
TOD = "TRANSFER ON DEATH DEED"


def _pid() -> str:
    return str(100_000_000 + uuid.uuid4().int % 800_000_000)


class County:
    """``owner[pid]``: the page's owner. ``mail[pid]``: its mailing lines ([] = none printed)."""

    def __init__(self, monkeypatch):
        self.mp = monkeypatch
        self.files: list[bytes] = []
        self.pages: dict[str, object] = {}
        self.asked: list[str] = []
        self.notices: list[str] = []
        monkeypatch.setattr(cp, "safe_get", self._get)
        build = DataExporter.export

        def _export(exporter, *args, **kwargs):
            path = build(exporter, *args, **kwargs)
            self.files.append(Path(path).read_bytes())
            return path

        monkeypatch.setattr(DataExporter, "export", _export)

    def _get(self, _url, *, params=None, **_kw):
        self.asked.append(params["account"])
        answer = self.pages.get(params["account"], 404)
        return _Resp(answer) if isinstance(answer, int) else _Resp(200, answer)

    def answer(self, pid, owner, mail=_MAIL):
        self.pages[pid.lstrip("0")] = _page(pid, mail, owner=owner)

    def records(self, record_type, filings):
        """The live connector's own rows-to-leads step; an auction lead as its cache reader builds it."""
        source = "pre_foreclosure" if record_type == "trustee_sale" else record_type
        out = ClarkWAScraper(source)._records_from_rows([
            {"docId": str(n), "grantor": f[1], "grantee": "QUALITY LOAN SERVICE CORPORATION",
             "date": "12/01/2026", "docType": f[2] if len(f) > 2 else _DOC[source],
             "legal": f"LOT: 1 PID: {f[0]}", "recNum": str(uuid.uuid4().int % 10**7)}
            for n, f in enumerate(filings, 1)])
        for rec in out:
            rec.raw_html_hash = uuid.uuid4().hex
            if record_type == "trustee_sale":
                rec.enrichment_data["nts_source"] = self.notice()
        return out

    def notice(self, **over):
        sale = date.today() + timedelta(days=40)
        n = NtsNotice(id=str(uuid.uuid4()), source="columbian", ts_number=uuid.uuid4().hex[:12],
                      **{"auction_date": sale, "county": "clark", "state": "WA", **over})
        self.notices.append(n.id)
        with SyncSessionLocal() as s:
            s.add(n)
            s.commit()
            return {"notice_id": n.id, "ts_number": n.ts_number, "auction_date": sale.isoformat()}

    def user(self) -> str:
        with SyncSessionLocal() as s:
            uid = _new_user(s, "clark", datetime.now(UTC) - timedelta(days=10)).id
            s.commit()
        return uid

    def config(self, s, uid, record_type, *, county="clark", batch_id=None, tod=True):
        cfg = ScraperConfig(id=str(uuid.uuid4()), user_id=uid, name="Clark", county=county, state="WA",
                            record_type=record_type, fields=["party_name"], enrichment=[], active=True,
                            schedule={"frequency": "manual"}, deliver={"format": "csv", "emails": []},
                            batch_id=batch_id, include_living_owner_tod=tod)
        s.add(cfg)
        s.flush()
        return cfg.id

    def run(self, record_type, filings, *, uid=None, county="clark", tod=True):
        uid = uid or self.user()
        self.portal(record_type, filings)
        with SyncSessionLocal() as s:
            job = Job(id=str(uuid.uuid4()), user_id=uid, status="pending", trigger="manual",
                      scraper_config_id=self.config(s, uid, record_type, county=county, tod=tod))
            s.add(job)
            s.commit()
            job_id = job.id
        tasks.run_scrape_job.apply(args=[job_id])
        return Run(job_id)

    def portal(self, record_type, filings):
        async def _portal(*_a, **_k):
            if isinstance(filings, Exception):
                raise filings
            return self.records(record_type, filings)

        self.mp.setattr(tasks, "_run_scraper", _portal)


class Run:
    def __init__(self, job_id):
        self.id = job_id
        with SyncSessionLocal() as s:
            job = s.execute(text(
                "SELECT j.status, COALESCE(j.billed_count, 0) AS billed, u.records_used, u.id AS uid "
                "FROM jobs j JOIN users u ON u.id = j.user_id WHERE j.id = :j"), {"j": job_id}).one()
            self.status, self.billed, self.used, self.uid = job
            self.rows = {r.parcel_id: r for r in s.execute(text(
                f"SELECT r.*, r.enrichment_data::text AS ed, {withheld_sql('r')} AS withheld "  # noqa: S608
                "FROM results r WHERE r.job_id = :j"), {"j": job_id})}
            self.log = " | ".join(s.execute(text(
                "SELECT message FROM job_logs WHERE job_id = :j"), {"j": job_id}).scalars())

    def ed(self, pid):
        return json.loads(self.rows[pid].ed)

    def reasons(self, pid):
        return (self.ed(pid).get("qualification_hold") or {}).get("reasons")


def _csv(raw: bytes) -> list[dict]:
    return list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))


@pytest.fixture
def county(monkeypatch):
    monkeypatch.setattr(settings, "CLARK_STRICT_QUALIFICATION", True)
    monkeypatch.setattr(late, "_after_delivery", dict)
    c = County(monkeypatch)
    # The recorder connector as production has it; the migrations create only the auction one.
    connector = str(uuid.uuid4())
    with SyncSessionLocal() as s:
        s.add(CountyConnector(
            id=connector, county="clark", state="WA", scraper_mode="manual", active=True,
            record_types=["probate", "pre_foreclosure", "death_certificate"], health_status="healthy",
            scraper_class="src.scrapers.clark_wa.ClarkWAScraper", render_mode="javascript",
            base_url="https://e-docs.clark.wa.gov/LandmarkWeb"))
        s.commit()
    yield c
    with SyncSessionLocal() as s:
        s.execute(text("DELETE FROM county_connectors WHERE id = :c"), {"c": connector})
        s.execute(text("UPDATE results SET nts_notice_id = NULL WHERE nts_notice_id::text = ANY(:n)"),
                  {"n": c.notices})
        s.execute(text("DELETE FROM nts_notices WHERE id::text = ANY(:n)"), {"n": c.notices})
        s.commit()


# ── delivered, held, billed ─────────────────────────────────────────────────

@pytest.mark.parametrize("record_type", CLARK_STRICT_TYPES)
def test_only_the_verified_complete_lead_is_delivered_and_billed(county, record_type):
    good, nobody, no_mail, down = pids = [_pid() for _ in range(4)]
    county.answer(good, "DOE JANE & DOE JOHN")
    county.answer(nobody, "")
    county.answer(no_mail, "POE ANN", mail=[])
    county.pages[down] = "<html><body>maintenance</body></html>"
    run = county.run(record_type, list(zip(pids, ("DOE JANE", "ROE MARY", "POE ANN", "OLD ANN"), strict=True)))
    assert (run.status, run.billed, run.used) == ("done", 1, 1)
    assert run.ed(good)["qualification_policy"] == POLICY_CLARK_STRICT and not run.rows[good].withheld
    assert run.reasons(nobody) == ["owner_not_on_record"]
    assert run.reasons(no_mail) == run.reasons(down) == ["owner_pending", "mailing_unresolved"]
    assert all(run.rows[p].withheld for p in (nobody, no_mail, down))
    assert [r["party_name"] for r in _csv(county.files[-1])] == ["DOE JANE"]
    assert "3 records held back: not delivered and not billed" in run.log
    # The county's owner is judged, never kept: the co-owner exists only on its page.
    assert "DOE JOHN" not in json.dumps([dict(r._mapping) for r in run.rows.values()], default=str)
    assert run.rows[good].phone is None      # a phone is never required


@pytest.mark.parametrize("record_type, doc, billed", [
    ("pre_foreclosure", "LIS PENDENS", 0), ("trustee_sale", "LIS PENDENS", 0),
    ("probate", TOD, 0), ("probate", "LACK OF PROBATE AFFIDAVIT", 1),
    ("probate", "DEATH CERTIFICATE", 1), ("death_certificate", "DEATH CERTIFICATE", 1)])
def test_a_property_somebody_else_owns(county, record_type, doc, billed):
    """A foreclosed borrower or a living owner must still hold title; an heir may hold a
    deceased person's."""
    pid = _pid()
    county.answer(pid, "BUYER BRENDA")
    run = county.run(record_type, [(pid, "DOE JANE", doc)])
    assert (run.status, run.billed) == ("done", billed)
    assert run.reasons(pid) == (None if billed else ["owner_conflict"])


def test_a_living_owner_deed_naming_its_owner_qualifies_and_the_default_leaves_it_out(county):
    pid = _pid()
    county.answer(pid, "DOE JANE")
    assert county.run("probate", [(pid, "DOE JANE", TOD)]).billed == 1
    off = county.run("probate", [(pid, "DOE JANE", TOD)], tod=False)
    assert (off.status, off.billed, off.rows) == ("done", 0, {})


def test_a_parcel_the_county_does_not_know_is_never_verified(county):
    pid = _pid()
    county.pages[pid] = _page("0", [", 0"], owner="DOE JANE")
    other = _pid()
    county.pages[other] = _page(_pid(), _MAIL, owner="DOE JANE")     # a page about another parcel
    run = county.run("probate", [(pid, "DOE JANE"), (other, "DOE JANE")])
    assert run.billed == 0 and all("owner_evidence" not in run.ed(p) for p in (pid, other))


def test_a_leading_zero_parcel_is_the_countys_own_number(county):
    pid = "0" + _pid()[1:]
    county.answer(pid, "DOE JANE")
    run = county.run("probate", [(pid, "DOE JANE")])
    assert run.billed == 1 and run.rows[pid].parcel_id == pid
    assert run.ed(pid)["owner_evidence"]["pin"] == pid.lstrip("0")


def test_a_page_with_two_owner_rows_is_a_changed_layout_and_verifies_nobody(county):
    pid = _pid()
    county.pages[pid] = _page(pid, _MAIL, owner="DOE JANE").replace(
        "Tax Status", "Owner", 1)
    run = county.run("probate", [(pid, "DOE JANE")])
    assert run.billed == 0 and run.reasons(pid) == ["owner_pending"]


def test_no_heir_is_claimed_for_the_other_party_on_a_filing(county):
    pid = _pid()
    county.answer(pid, "DOE JANE")
    run = county.run("probate", [(pid, "DOE JANE")])
    assert run.rows[pid].heirs is None and _csv(county.files[-1])[0].get("heirs", "") == ""


def test_with_the_switches_off_nothing_changes_and_no_owner_is_read(county, monkeypatch):
    monkeypatch.setattr(settings, "CLARK_STRICT_QUALIFICATION", False)
    pid = _pid()
    county.answer(pid, "BUYER BRENDA")
    run = county.run("pre_foreclosure", [(pid, "DOE JANE")])
    assert run.billed == 1
    assert not {"qualification_policy", "owner_evidence", "assessor_current_owner"} & run.ed(pid).keys()
    assert cp.parse_page(county.pages[pid], pid).owner_of_record is None


def test_the_late_delivery_switch_alone_stores_no_verdict_on_a_new_run(county, monkeypatch):
    monkeypatch.setattr(settings, "CLARK_STRICT_QUALIFICATION", False)
    monkeypatch.setattr(settings, "CLARK_STRICT_LATE_DELIVERY_ENABLED", True)
    pid = _pid()
    county.answer(pid, "DOE JANE")
    run = county.run("pre_foreclosure", [(pid, "DOE JANE")])
    assert run.billed == 1
    assert "owner_evidence" not in run.ed(pid) and "qualification_policy" not in run.ed(pid)


def test_the_same_property_again_is_a_copy_never_a_second_charge(county):
    pid, uid = _pid(), county.user()
    county.answer(pid, "DOE JANE")
    assert county.run("probate", [(pid, "DOE JANE")], uid=uid).used == 1
    again = county.run("probate", [(pid, "DOE JANE")], uid=uid)
    assert (again.billed, again.used, again.rows[pid].is_duplicate) == (0, 1, True)
    # Another account is another customer: its own lead, its own charge.
    other = county.run("probate", [(pid, "DOE JANE")])
    assert other.uid != uid and (other.billed, other.used) == (1, 1)


def test_a_copy_of_a_held_lead_is_held_not_already_delivered(county):
    pid, uid = _pid(), county.user()
    county.answer(pid, "BUYER BRENDA")
    county.run("pre_foreclosure", [(pid, "DOE JANE")], uid=uid)
    again = county.run("pre_foreclosure", [(pid, "DOE JANE")], uid=uid)
    assert again.used == 0 and again.ed(pid)["delivery_excluded_reason"] == "not_qualified"


def test_an_account_out_of_quota_is_not_billed_past_it(county):
    uid, pids = county.user(), [_pid() for _ in range(2)]
    with SyncSessionLocal() as s:
        s.execute(text("UPDATE users SET plan = 'starter', records_limit = 1 WHERE id = :u"), {"u": uid})
        s.commit()
    for p in pids:
        county.answer(p, "DOE JANE")
    run = county.run("probate", [(p, "DOE JANE") for p in pids], uid=uid)
    assert run.billed <= 1 and run.used == run.billed


def test_a_failed_check_fails_the_run_unbilled(county, monkeypatch):
    def broken(*_a, **_k):
        raise OSError("unreadable")

    monkeypatch.setattr(evidence, "prepare_run", broken)
    run = county.run("probate", [(_pid(), "DOE JANE")])
    assert (run.status, run.billed, run.used) == ("failed", 0, 0)


def test_a_formula_in_a_scraped_name_is_inert_in_the_csv(county):
    pid = _pid()
    county.answer(pid, "DOE ADA")
    county.run("probate", [(pid, '=HYPERLINK("http://evil.example","DOE ADA")')])
    [lead] = _csv(county.files[-1])
    cells = [v for v in lead.values() if v and "HYPERLINK" in v.upper()]
    assert cells and all(v[0] not in "=+-@" for v in cells)


# ── a later completion ──────────────────────────────────────────────────────

def _held_for_the_page(county, monkeypatch, record_type="pre_foreclosure"):
    monkeypatch.setattr(settings, "CLARK_STRICT_LATE_DELIVERY_ENABLED", True)
    pid = _pid()
    county.pages[pid] = "<html><body>maintenance</body></html>"
    run = county.run(record_type, [(pid, "DOE JANE")])
    assert run.billed == 0 and lq.qualification_state(
        {**run.rows[pid]._mapping, "enrichment_data": run.ed(pid)}) == "enrichment_pending"
    return pid, run.id


@pytest.mark.parametrize("owner, delivered", [("DOE JANE", 1), ("BUYER BRENDA", 0)])
def test_the_sweep_brings_the_verdict_and_it_is_delivered_and_billed_once(
        county, monkeypatch, owner, delivered):
    pid, job = _held_for_the_page(county, monkeypatch)
    county.answer(pid, owner)
    mailing_recovery.recover_deferred_gis_mailing()
    assert Run(job).rows[pid].mailing_address
    assert late.deliver_completed_held_rows()["delivered"] == delivered
    after = Run(job)
    assert after.used == delivered and after.rows[pid].withheld is (not delivered)
    if delivered:
        assert after.ed(pid)["late_delivery"]["policy"] == POLICY_CLARK_STRICT
    assert late.deliver_completed_held_rows()["delivered"] == 0 and Run(job).used == delivered


def test_late_delivery_answers_to_its_own_switch(county, monkeypatch):
    pid, job = _held_for_the_page(county, monkeypatch)
    county.answer(pid, "DOE JANE")
    mailing_recovery.recover_deferred_gis_mailing()
    monkeypatch.setattr(settings, "CLARK_STRICT_LATE_DELIVERY_ENABLED", False)
    monkeypatch.setattr(settings, "NO_ADDRESS_LATE_DELIVERY_ENABLED", True)
    assert late.deliver_completed_held_rows()["delivered"] == 0 and Run(job).used == 0


@pytest.mark.parametrize("how", ["expired", "no verdict", "renamed"])
def test_an_unusable_verdict_is_never_charged_and_is_asked_again(county, monkeypatch, how):
    pid, job = _held_for_the_page(county, monkeypatch)
    county.answer(pid, "DOE JANE")
    mailing_recovery.recover_deferred_gis_mailing()
    old = (datetime.now(UTC) - timedelta(days=31)).isoformat(timespec="seconds")
    change = {
        "expired": "enrichment_data = jsonb_set(enrichment_data::jsonb, '{owner_evidence,observed_at}', "
                   "to_jsonb(CAST(:old AS text)))::json",
        "no verdict": "enrichment_data = (enrichment_data::jsonb - 'owner_evidence')::json",
        "renamed": "party_name = 'DOE JANE A'"}[how]
    with SyncSessionLocal() as s:
        s.execute(text(f"UPDATE results SET {change} WHERE job_id = :j"),  # noqa: S608
                  {"j": job, **({"old": old} if how == "expired" else {})})
        s.commit()
    assert late.deliver_completed_held_rows()["delivered"] == 0
    assert evidence.recheck_waiting() == 1
    assert late.deliver_completed_held_rows()["delivered"] == 1 and Run(job).used == 1
    asked = len(county.asked)
    assert evidence.recheck_waiting() == 0 and len(county.asked) == asked, "settled: not asked again"


def test_a_page_that_stays_unreadable_is_asked_five_times_at_most(county, monkeypatch):
    pid, job = _held_for_the_page(county, monkeypatch)
    county.answer(pid, "DOE JANE")
    mailing_recovery.recover_deferred_gis_mailing()
    with SyncSessionLocal() as s:
        s.execute(text("UPDATE results SET enrichment_data = (enrichment_data::jsonb - 'owner_evidence')::json "
                       "WHERE job_id = :j"), {"j": job})
        s.commit()
    county.pages[pid] = "<html><body>maintenance</body></html>"
    asked = len(county.asked)
    for _ in range(8):
        evidence.recheck_waiting()
    assert len(county.asked) - asked == 5 and Run(job).used == 0


def test_a_run_stamped_before_the_switch_went_off_stays_under_it(county):
    run = county.run("probate", [(_pid(), "DOE JANE")])
    with SyncSessionLocal() as s:
        assert evidence.prepare_run(s, run.id, str(run.uid), county="clark", record_type="probate",
                                    enabled=False)
        s.rollback()


# ── sale date and amount come only from a matching notice ───────────────────

@pytest.mark.parametrize("amount, basis", [(None, None), ("214350.77", "principal")])
def test_a_foreclosure_shows_a_sale_and_an_amount_only_as_its_notice_states_them(county, amount, basis):
    with_notice, without = _pid(), _pid()
    for p in (with_notice, without):
        county.answer(p, "DOE JANE")
    found = county.notice(parcel=with_notice, grantor="DOE JANE", principal_owing=amount,
                          principal_owing_basis=basis)
    county.notice(parcel=without, county="pierce", grantor="DOE JANE", principal_owing="1.00")
    run = county.run("pre_foreclosure", [(with_notice, "DOE JANE"), (without, "DOE JANE")])
    row, blank = run.rows[with_notice], run.rows[without]
    assert (str(row.auction_date), str(row.nts_notice_id)) == (found["auction_date"], found["notice_id"])
    assert (row.default_amount and str(row.default_amount)) == amount
    assert run.ed(with_notice)["nts"]["amount_basis"] == basis
    assert blank.auction_date is None and blank.default_amount is None and "nts" not in run.ed(without)


def test_a_cancelled_sale_is_never_attached(county):
    pid = _pid()
    county.answer(pid, "DOE JANE")
    county.notice(parcel=pid, grantor="DOE JANE", cancelled_at=datetime.now(UTC))
    assert county.run("pre_foreclosure", [(pid, "DOE JANE")]).rows[pid].auction_date is None


# ── a batch with one failed child ───────────────────────────────────────────

def test_a_batch_with_a_failed_child_delivers_and_bills_only_the_others(county):
    from src.workers.batch_tasks import dispatch_batch_run

    uid = county.user()
    pids = {t: _pid() for t in CLARK_STRICT_TYPES}
    for p in pids.values():
        county.answer(p, "DOE JANE")
    with SyncSessionLocal() as s:
        batch = ScraperBatch(id=str(uuid.uuid4()), user_id=uid, name="Clark", state="WA", fields=[],
                             enrichment=[], schedule={}, deliver={}, status="active")
        s.add(batch)
        s.flush()
        for t in CLARK_STRICT_TYPES:
            county.config(s, uid, t, batch_id=batch.id)
        run = BatchRun(id=str(uuid.uuid4()), batch_id=batch.id, user_id=uid, status="pending")
        s.add(run)
        s.commit()
        ids = {"run": run.id, "batch": batch.id}
    try:
        try:
            dispatch_batch_run(ids["run"])
        except OperationalError:
            pass                                 # the committed jobs are what is run below
        with SyncSessionLocal() as s:
            jobs = {r.record_type: str(r.id) for r in s.execute(text(
                "SELECT j.id, c.record_type FROM jobs j JOIN scraper_configs c ON c.id = j.scraper_config_id "
                "WHERE j.user_id = :u"), {"u": uid})}
        assert set(jobs) == set(CLARK_STRICT_TYPES)
        for t, job in jobs.items():
            county.portal(t, ValueError("the recorder's page changed") if t == "trustee_sale"
                          else [(pids[t], "DOE JANE")])
            tasks.run_scrape_job.apply(args=[job])
        done = {t: Run(j) for t, j in jobs.items()}
        assert done["trustee_sale"].status != "done" and done["trustee_sale"].billed == 0
        assert {t for t, r in done.items() if r.billed == 1} == set(CLARK_STRICT_TYPES) - {"trustee_sale"}
        assert done["probate"].used == 3
        chunks: list[bytes] = []
        render_combined_csv(uid, list(jobs.values()), chunks.append)
        assert len(_csv(b"".join(chunks))) == 3
    finally:
        with SyncSessionLocal() as s:
            s.execute(text("UPDATE scraper_configs SET batch_id = NULL WHERE user_id = :u"), {"u": uid})
            s.execute(text("DELETE FROM batch_runs WHERE user_id = :u"), {"u": uid})
            s.execute(text("DELETE FROM scraper_batches WHERE user_id = :u"), {"u": uid})
            s.commit()


# ── the rule itself ─────────────────────────────────────────────────────────

PID = "196948000"


def _row(**over):
    party = over.get("party_name", "DOE JANE")
    ed = {lq.POLICY_KEY: POLICY_CLARK_STRICT, "owner_evidence": {
        "source": "clark_pic", "pin": PID, "match": "verified",
        "party_fp": lq.party_fingerprint(party)}, **over.pop("ed", {})}
    return {"party_name": party, "parcel_id": PID, "property_address": "1 STRICT AVE, VANCOUVER, WA",
            "mailing_address": "PO BOX 1, VANCOUVER, WA", "enrichment_data": ed, **over}


def _ev(**over):
    return {"owner_evidence": {**_row()["enrichment_data"]["owner_evidence"], **over}}


CASES = [
    (_row(), [], "qualified"),
    (_row(parcel_id=" 0196948-000 "), [], "qualified"),
    (_row(parcel_id="R196948000"), ["parcel_unresolved"], "not_qualified"),
    (_row(parcel_id="000"), ["parcel_unresolved"], "not_qualified"),
    (_row(parcel_id=None), ["parcel_unresolved"], "not_qualified"),
    (_row(parcel_id="196948001"), ["owner_pending"], "enrichment_pending"),
    (_row(ed={"owner_evidence": None}), ["owner_pending"], "enrichment_pending"),
    (_row(ed=_ev(match="different")), ["owner_conflict"], "needs_review"),
    (_row(ed=_ev(match="absent")), ["owner_not_on_record"], "not_qualified"),
    (_row(ed=_ev(party_fp=lq.party_fingerprint("SOMEBODY ELSE"))), ["owner_pending"], "enrichment_pending"),
    (_row(ed=_ev(source="king_parcel_owners")), ["owner_pending"], "enrichment_pending"),
    (_row(party_name=None), ["missing_owner"], "not_qualified"),
    (_row(property_address="UNKNOWN"), ["missing_property_address"], "not_qualified"),
    (_row(mailing_address=""), ["mailing_unresolved"], "enrichment_pending"),
    (_row(mailing_address=None, ed={"mailing_recovery_outcome": "none"}), ["mailing_unresolved"], "not_qualified"),
]


@pytest.mark.parametrize("row, reasons, state", CASES)
def test_each_reason_and_its_state(row, reasons, state):
    assert lq.qualification_reasons(row) == reasons
    assert lq.qualification_state(row) == state


def test_the_sql_and_python_rules_agree():
    values = [r for r, _, _ in CASES]
    with SyncSessionLocal() as s:
        got = s.execute(text(
            "SELECT t.n, " + lq.qualified_sql("t") + " AS ok, " + lq.clark_pin_sql("t") + " AS pin FROM (SELECT x.*, "
            "NULL::numeric AS delinquent_amount, NULL::int AS delinquent_bill_year, NULL::date AS auction_date, "
            "NULL::text AS date_recorded FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(n int, party_name text, "
            "parcel_id text, property_address text, mailing_address text, enrichment_data json)) t ORDER BY t.n"),
            {"rows": json.dumps([{**r, "n": i} for i, r in enumerate(values)])}).all()
    assert [r.ok for r in got] == [lq.is_qualified(r) for r in values]
    assert [r.pin for r in got] == [lq.clark_pin(r["parcel_id"]) for r in values]


def test_the_policy_is_clarks_alone():
    assert all(evidence.applies(" Clark ", t, "wa") for t in CLARK_STRICT_TYPES)
    assert not any(evidence.applies(c, "probate", st) for c, st in (("king", "WA"), ("clark", "NV"), (None, "WA")))
    assert not any(evidence.applies("clark", t) for t in ("tax_delinquent", "divorce", "code_violation"))


def test_an_unrecognised_probate_filing_is_held_to_the_owner_match():
    args = {"parcel_id": PID, "record_type": "probate", "owner": "BUYER BRENDA", "party_name": "DOE JANE"}
    for subtype, match in (("unknown_probate", "different"), (None, "different"),
                           ("probate_death_inheritance", "verified"), ("nonprobate_transfer", "verified")):
        got = evidence.judge(**args, enrichment_data={"lead_subtype": subtype})
        assert got["owner_evidence"]["match"] == match
