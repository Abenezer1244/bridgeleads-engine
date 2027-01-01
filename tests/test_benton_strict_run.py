"""Benton's five record types through the real run_scrape_job (benton_strict_v1).

The whole production task runs against the real test DB and Redis. Only the network edges
are replaced: what the recorder, the notice cache or the Treasurer handed the run (the
scraped records), the statewide parcel layer and the assessor's PACS answer, which comes
from the saved, redacted Benton page.

A lead is delivered and billed only with a county reference, a parcel the assessor's current
roll carries, an owner, a property address and a mailing address. Everything else is held.
"""
from __future__ import annotations

import csv
import dataclasses
import io
import json
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from kombu.exceptions import OperationalError
from sqlalchemy import text

from src.api.auth import hash_password
from src.api.lead_actionability import withheld_sql
from src.api.lead_qualification import (
    BENTON_LOOKUP_SOURCE,
    BENTON_STRICT_TYPES,
    POLICY_BENTON_STRICT,
    benton_strict_applies,
    is_qualified,
    qualification_reasons,
    qualification_state,
    qualified_sql,
    stamp,
)
from src.config import settings
from src.db.models import (
    BatchRun,
    CountyConnector,
    Job,
    NtsNotice,
    Result,
    ScraperBatch,
    ScraperConfig,
    User,
)
from src.db.session import SyncSessionLocal, system_sync_session
from src.scrapers.base_scraper import ScrapedRecord
from src.scrapers.benton_wa_tax_delinquent import SOURCE as TAX_SOURCE
from src.scrapers.enrichment import county_gis, pacs_parcel
from src.scrapers.enrichment.snohomish_assessor_roll import MailingAnswer
from src.scrapers.reliability import ScraperExecutionError
from src.scrapers.trustee_sale import _record_from_notice
from src.utils.data_exporter import DataExporter
from src.workers import cv_late_delivery, tasks
from src.workers.batch_export import render_combined_csv
from src.workers.mailing_recovery import recover_deferred_gis_mailing

_FIX = Path(__file__).parent / "fixtures"
_PAGE_PARCEL = "131073011125003"          # the parcel of the saved Benton page
_TYPES = BENTON_STRICT_TYPES
_PARCEL = {t: f"13107301112500{n}" for n, t in enumerate(_TYPES, 4)}
_RECORDED = ("probate", "death_certificate", "pre_foreclosure")   # read off the recorder
_USERS: list[str] = []


@pytest.fixture(autouse=True)
def _cleanup(monkeypatch):
    monkeypatch.setattr(settings, "BENTON_STRICT_QUALIFICATION", True)
    monkeypatch.setattr(settings, "BENTON_STRICT_LATE_DELIVERY_ENABLED", False)
    with system_sync_session() as s:
        on = [str(i) for i in s.execute(text(
            "UPDATE county_connectors SET active = true WHERE county = 'benton' AND NOT active "
            "AND scraper_class <> '' RETURNING id")).scalars()]
        # Production's recorder connector (a template row, created by an operator, no migration).
        recorder = CountyConnector(
            id=str(uuid.uuid4()), county="benton", state="WA", record_types=list(_RECORDED),
            scraper_class="", base_url="https://erecording.co.benton.wa.us/recorder/web/", active=True)
        s.add(recorder)
        s.commit()
        recorder_id = recorder.id
    yield
    ids, _USERS[:] = list(_USERS), []
    with system_sync_session() as s:
        s.execute(text("UPDATE county_connectors SET active = false "
                       "WHERE id = ANY(CAST(:ids AS uuid[]))"), {"ids": on})
        s.execute(text("DELETE FROM county_connectors WHERE id = :i"), {"i": recorder_id})
        s.execute(text("DELETE FROM nts_notices WHERE ts_number LIKE 'REC-2026-02_485'"))
        s.commit()
    with SyncSessionLocal() as s:
        s.execute(text("DELETE FROM job_logs WHERE job_id IN (SELECT id FROM jobs "
                       "WHERE user_id = ANY(CAST(:ids AS uuid[])))"), {"ids": ids})
        for table in ("results", "property_list_membership", "delivered_records", "jobs",
                      "batch_runs", "scraper_configs", "scraper_batches", "users"):
            key = "id" if table == "users" else "user_id"
            s.execute(text(f"DELETE FROM {table} WHERE {key} = ANY(CAST(:ids AS uuid[]))"),  # noqa: S608
                      {"ids": ids})
        s.commit()


def _user(*, limit: int = 5000, plan: str = "business") -> str:
    start = datetime.now(UTC) - timedelta(days=10)
    uid = str(uuid.uuid4())
    with SyncSessionLocal() as s:
        s.add(User(
            id=uid, email=f"benton_{uid[:8]}@test.bridgeleads.io",
            password_hash=hash_password("TestPass123!"), plan=plan, records_limit=limit,
            records_used=0, subscription_status="active", quota_anchor_at=start,
            quota_period_start=start, quota_period_end=start + timedelta(days=30),
            records_period_start=start))
        s.commit()
    _USERS.append(uid)
    return uid


def _config(s, uid: str, record_type: str, batch_id: str | None = None) -> str:
    cfg = ScraperConfig(
        id=str(uuid.uuid4()), user_id=uid, name=f"Benton {record_type}", county="benton",
        state="WA", record_type=record_type, fields=["party_name", "property_address"],
        enrichment=[], schedule={"frequency": "manual", "date_range_mode": "rolling_90"},
        deliver={"format": "csv", "emails": []}, active=True, batch_id=batch_id)
    s.add(cfg)
    s.flush()
    return cfg.id


class County:
    """What Benton's sources answer in one test. ``missing`` names what no source has."""

    def __init__(self, monkeypatch):
        self.missing: str | None = None
        self.party = "DOE, ADA M"
        self.outcome: str | None = None      # the assessor's answer, when not "found"
        self.owner = "DOE ADA M"             # the assessor's current owner
        self.mailing: str | None = None      # overrides the page's mailing address
        self.parcels: dict[str, str] = dict(_PARCEL)
        self.copies = 1                      # different properties in the run
        self.down = self.empty = False
        self.days_ago = 5                    # when the filings were recorded
        self.files: list[bytes] = []
        page = (_FIX / "benton_pacs_detail_58808.html").read_text(encoding="utf-8")
        self._answer = pacs_parcel.parse_detail(page, _PAGE_PARCEL)
        assert self._answer.outcome == "found" and self._answer.mailing_address
        monkeypatch.setattr(pacs_parcel, "resolve_mailing", self._mailing)
        monkeypatch.setattr(county_gis, "safe_get", self._layer)

        async def _scrape(*_a, record_type, **_k):
            if self.empty:
                return []
            if self.down:
                raise ScraperExecutionError("benton", "EagleWeb", "the portal refused the search")
            return self._records(record_type)

        monkeypatch.setattr(tasks, "_run_scraper", _scrape)
        build = DataExporter.export

        def _export(exporter, *args, **kwargs):
            path = build(exporter, *args, **kwargs)
            self.files.append(Path(path).read_bytes())
            return path

        monkeypatch.setattr(DataExporter, "export", _export)

    def _records(self, record_type: str) -> list[ScrapedRecord]:
        out = []
        for n in range(self.copies):
            rec = ScrapedRecord()
            parcel = self.parcels[record_type]
            rec.parcel_id = parcel if n == 0 else f"{int(parcel) + 100 * n:015d}"
            rec.party_name = self.party
            ref = f"02{n}485"
            rec.date_recorded = (date.today() - timedelta(days=self.days_ago)).strftime("%m/%d/%Y")
            rec.enrichment_data = {"instrument_number": ref}
            rec.raw_html_hash = f"benton-{ref}-{self.days_ago}"
            if record_type == "trustee_sale":
                rec = _record_from_notice(self._notice(rec, f"2026-{ref}", 831 + n))
            if record_type == "tax_delinquent":
                rec.date_recorded = None
                rec.property_address = f"{831 + n} 18TH AVE, KENNEWICK, WA 99336"
                rec.mailing_address = self._answer.mailing_address
                rec.enrichment_data = {
                    "source": TAX_SOURCE, "delinquent_amount": "1240.55",
                    "bill_year": date.today().year - 1, "account_number": rec.parcel_id,
                    "owner_verified": True, "county": "benton", "state": "WA",
                    "assessor_lookup": {"source": BENTON_LOOKUP_SOURCE, "parcel": rec.parcel_id,
                                        "outcome": "found", "checked_at": "2026-12-31"}}
            if self.missing == "reference":
                for key in ("instrument_number", "account_number"):
                    rec.enrichment_data.pop(key, None)
                rec.enrichment_data.get("nts_source", {})["ts_number"] = None
            elif self.missing in ("party_name", "parcel_id"):
                setattr(rec, self.missing, None)
            elif self.missing == "mailing_address":
                rec.mailing_address = None
            elif self.missing == "property_address":
                rec.property_address = None
            out.append(rec)
        return out

    def _notice(self, rec: ScrapedRecord, instrument: str, house: int) -> NtsNotice:
        """The cached recorded notice the real trustee-sale reader turns into a lead."""
        with system_sync_session() as s:
            s.expire_on_commit = False
            notice = s.query(NtsNotice).filter_by(
                source="benton_recorder", ts_number=f"REC-{instrument}").one_or_none()
            if notice is None:
                notice = NtsNotice(source="benton_recorder", ts_number=f"REC-{instrument}")
                s.add(notice)
            notice.county, notice.state, notice.is_active = "benton", "WA", True
            notice.parcel, notice.grantor = rec.parcel_id, rec.party_name
            notice.property_address = f"{house} 18TH AVE, KENNEWICK, WA 99336"
            notice.auction_date = date.today() + timedelta(days=20)
            s.commit()
            s.refresh(notice)
            s.expunge(notice)
        return notice

    def _mailing(self, county, parcel_ids, **_kw):
        assert county == "benton"
        if self.missing == "mailing_address":
            return dict.fromkeys(parcel_ids, MailingAnswer("none"))
        if self.outcome:
            return dict.fromkeys(parcel_ids, MailingAnswer(self.outcome))
        found = dataclasses.replace(self._answer, owner_name=self.owner,
                                    mailing_address=self.mailing or self._answer.mailing_address)
        return dict.fromkeys(parcel_ids, found)

    def _layer(self, _url, params=None, **_kw):
        where = (params or {}).get("where", "")
        wanted = [] if self.missing == "property_address" else [
            f"{int(p) + 100 * n:015d}" for p in self.parcels.values() for n in range(self.copies)]
        body = {"features": [
            {"attributes": {"ORIG_PARCEL_ID": p, "SITUS_ADDRESS": f"{n} 18TH AVE",
                            "SITUS_CITY_NM": "KENNEWICK", "SITUS_ZIP_NR": "99336"}}
            for n, p in enumerate(wanted, 831) if p in where]}
        return SimpleNamespace(status_code=200, json=lambda: body, text=json.dumps(body))


@pytest.fixture
def county(monkeypatch):
    return County(monkeypatch)


def _run(uid: str, record_type: str):
    with SyncSessionLocal() as s:
        job = Job(id=str(uuid.uuid4()), user_id=uid, scraper_config_id=_config(s, uid, record_type),
                  status="pending", trigger="manual")
        s.add(job)
        s.commit()
        job_id = job.id
    tasks.run_scrape_job.apply(args=[job_id])
    return _read(job_id)


def _read(job_id: str):
    with SyncSessionLocal() as s:
        job = s.execute(text("SELECT id, status, billed_count, error_message, user_id FROM jobs "
                             "WHERE id = :j"), {"j": job_id}).one()
        rows = s.execute(text(
            "SELECT r.party_name, r.parcel_id, r.property_address, r.mailing_address, "  # noqa: S608
            "r.is_duplicate, r.duplicate_reason, r.enrichment_data::text AS ed, "
            f"{withheld_sql('r')} AS withheld FROM results r WHERE r.job_id = :j"),
            {"j": job_id}).all()
        used = s.execute(text("SELECT records_used FROM users WHERE id = :u"),
                         {"u": job.user_id}).scalar_one()
    return SimpleNamespace(id=str(job.id), status=job.status, billed=job.billed_count or 0,
                           error=job.error_message, rows=rows, used=used)


def _csv(raw: bytes) -> list[dict]:
    return list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))


def _held_lines(job_id: str) -> int:
    with SyncSessionLocal() as s:
        return s.execute(text("SELECT count(*) FROM job_logs WHERE job_id = :j AND message LIKE "
                              "'% held back: %'"), {"j": job_id}).scalar_one()


# ── delivered and billed once ───────────────────────────────────────────────

@pytest.mark.parametrize("record_type", _TYPES)
def test_a_complete_lead_is_delivered_and_billed_once(county, record_type):
    uid = _user()
    first = _run(uid, record_type)
    assert (first.status, first.billed, first.used) == ("done", 1, 1), first
    [row] = first.rows
    assert row.parcel_id == _PARCEL[record_type]
    assert row.property_address and row.mailing_address and not row.withheld
    ed = json.loads(row.ed)
    assert ed["qualification_policy"] == POLICY_BENTON_STRICT
    assert ed["assessor_lookup"]["outcome"] == "found"
    assert ed["assessor_lookup"]["parcel"] == row.parcel_id
    assert len(_csv(county.files[-1])) == 1

    again = _run(uid, record_type)          # the same property, the same account
    assert (again.status, again.billed, again.used) == ("done", 0, 1), again
    assert again.rows[0].is_duplicate and _csv(county.files[-1]) == []


@pytest.mark.parametrize("record_type", ("probate", "death_certificate", "pre_foreclosure", "trustee_sale"))
def test_the_assessors_owner_is_kept_apart_from_the_recordings_party(county, record_type):
    """A different current owner is a flag, never a hold, and never replaces the party."""
    county.owner = "ROE BEN T"
    run = _run(_user(), record_type)
    assert run.billed == 1, run
    [row] = run.rows
    ed = json.loads(row.ed)
    assert row.party_name == "DOE, ADA M" and ed["assessor_current_owner"] == "ROE BEN T"
    expected = "current_owner_name_differs" if record_type in ("probate", "death_certificate") else None
    assert ed.get("title_status") == expected


def test_a_po_box_mailing_address_qualifies(county):
    county.mailing = "PO BOX 1, KENNEWICK, WA 99336"
    run = _run(_user(), "probate")
    assert run.billed == 1 and run.rows[0].mailing_address == "PO BOX 1, KENNEWICK, WA 99336"


def test_a_parcel_that_starts_with_zero_keeps_it(county):
    county.parcels["probate"] = "001073011125003"
    run = _run(_user(), "probate")
    assert run.billed == 1, run
    assert run.rows[0].parcel_id == "001073011125003"
    assert json.loads(run.rows[0].ed)["assessor_lookup"]["parcel"] == "001073011125003"


# ── held, never delivered or billed ─────────────────────────────────────────

_FIELD_REASON = {"party_name": "missing_owner", "parcel_id": "parcel_unresolved",
                 "property_address": "missing_property_address",
                 "mailing_address": "mailing_unresolved", "reference": "invalid_case_data"}


@pytest.mark.parametrize("record_type", _TYPES)
@pytest.mark.parametrize("missing", list(_FIELD_REASON))
def test_a_lead_missing_a_required_detail_is_held(county, record_type, missing):
    county.missing = missing
    run = _run(_user(), record_type)
    assert (run.status, run.billed, run.used) == ("done", 0, 0), run
    [row] = run.rows
    assert row.withheld and _csv(county.files[-1]) == []
    ed = json.loads(row.ed)
    assert ed["delivery_excluded_reason"] in ("not_qualified", "no_address")
    assert _FIELD_REASON[missing] in qualification_reasons({**row._mapping, "enrichment_data": ed})
    assert _held_lines(run.id) >= 1


@pytest.mark.parametrize("record_type", _RECORDED)
@pytest.mark.parametrize("outcome", ("parcel_not_found", "parcel_mismatch"))
def test_a_parcel_off_the_current_roll_is_held_and_says_so(county, record_type, outcome):
    county.outcome = outcome
    run = _run(_user(), record_type)
    assert (run.status, run.billed) == ("done", 0), run
    row = run.rows[0]
    ed = json.loads(row.ed)
    assert ed["mailing_recovery_outcome"] == ed["assessor_lookup"]["outcome"] == outcome
    full = {**row._mapping, "enrichment_data": ed}
    assert qualification_reasons(full) == ["parcel_unresolved", "mailing_unresolved"]
    assert qualification_state(full) == "not_qualified"


def test_with_the_switch_off_nothing_changes(county, monkeypatch):
    monkeypatch.setattr(settings, "BENTON_STRICT_QUALIFICATION", False)
    county.outcome = "parcel_not_found"
    run = _run(_user(), "probate")
    assert run.billed == 1, run              # delivered on its property address, as before
    assert "qualification_policy" not in json.loads(run.rows[0].ed)


# ── the assessor is down, then answers ──────────────────────────────────────

@pytest.mark.parametrize("record_type", ("probate", "pre_foreclosure", "trustee_sale"))
@pytest.mark.parametrize("outage", ("source_unavailable", "request_failed"))
def test_an_assessor_outage_holds_the_lead_and_recovery_bills_it_once(county, monkeypatch,
                                                                    record_type, outage):
    county.outcome = outage                  # access refused, or a timeout
    uid = _user()
    held = _run(uid, record_type)
    assert (held.status, held.billed, held.used) == ("done", 0, 0), held
    ed = json.loads(held.rows[0].ed)
    assert ed["mailing_lookup_deferred"] is True
    assert ed.get("assessor_lookup", {}).get("outcome") not in ("found", "none", "parcel_not_found")
    assert qualification_state({**held.rows[0]._mapping, "enrichment_data": ed}) == "enrichment_pending"

    county.outcome = None
    recover_deferred_gis_mailing()
    ed = json.loads(_read(held.id).rows[0].ed)
    assert ed["assessor_lookup"]["outcome"] == "found" and ed["assessor_current_owner"] == "DOE ADA M"

    cv_late_delivery.deliver_completed_held_rows()        # its switch is off
    assert _read(held.id).used == 0 and _read(held.id).rows[0].withheld
    monkeypatch.setattr(settings, "BENTON_STRICT_LATE_DELIVERY_ENABLED", True)
    for _ in range(2):                                    # a repeated tick changes nothing
        recover_deferred_gis_mailing()
        cv_late_delivery.deliver_completed_held_rows()
    done = _read(held.id)
    assert done.used == 1 and not done.rows[0].withheld
    assert json.loads(done.rows[0].ed)["late_delivery"]["policy"] == POLICY_BENTON_STRICT
    assert _run(uid, record_type).used == 1               # nor does a later run


def test_a_failed_lookup_save_keeps_the_assessors_answer(county, monkeypatch):
    """A row that already has a mailing address is not queued for recovery, so the evidence
    lost with a rolled-back batch has to be written again."""
    from sqlalchemy.orm import Session

    real, failed = Session.commit, []

    def _flaky(self_):
        if not failed and any(isinstance(o, Result) and
                              "assessor_lookup" in (o.__dict__.get("enrichment_data") or {})
                              for o in list(self_.identity_map.values())):
            failed.append(1)
            raise RuntimeError("simulated commit failure")
        return real(self_)

    build = county._records

    def _with_mailing(record_type):
        out = build(record_type)
        out[0].mailing_address = "PO BOX 9, PROSSER, WA 99350"
        return out

    monkeypatch.setattr(county, "_records", _with_mailing)
    monkeypatch.setattr(Session, "commit", _flaky)
    [row] = _run(_user(), "probate").rows
    assert failed
    assert json.loads(row.ed)["assessor_lookup"]["outcome"] == "found"


def test_a_later_complete_run_delivers_a_held_lead_once(county):
    county.outcome = "source_unavailable"
    uid = _user()
    held = _run(uid, "probate")
    county.outcome = None
    later = _run(uid, "probate")
    assert (later.billed, later.used) == (1, 1), later
    assert _read(held.id).rows[0].withheld and _read(held.id).billed == 0


def test_the_same_recording_never_bills_twice_under_another_parcel(county):
    uid = _user()
    assert _run(uid, "probate").used == 1
    first = county.parcels["probate"]
    county.missing = "parcel_id"                          # now read as naming several parcels
    several = _run(uid, "probate")
    assert (several.billed, several.used) == (0, 1), several
    county.missing = None
    county.parcels["probate"] = f"{int(first) + 7:015d}"  # an operator approved another one
    other = _run(uid, "probate")
    assert (other.billed, other.used) == (0, 1), other
    assert other.rows[0].is_duplicate

    county.days_ago = 40                 # recording numbers restart yearly: another date, a new lead
    assert _run(uid, "probate").used == 2


def test_a_lead_delivered_before_the_switch_stays_delivered(county, monkeypatch):
    monkeypatch.setattr(settings, "BENTON_STRICT_QUALIFICATION", False)
    county.missing = "mailing_address"                    # would be held today
    uid = _user()
    old = _run(uid, "pre_foreclosure")
    assert (old.billed, old.used) == (1, 1), old

    monkeypatch.setattr(settings, "BENTON_STRICT_QUALIFICATION", True)
    monkeypatch.setattr(settings, "BENTON_STRICT_LATE_DELIVERY_ENABLED", True)
    county.missing = None
    recover_deferred_gis_mailing()
    cv_late_delivery.deliver_completed_held_rows()
    again = _run(uid, "pre_foreclosure")
    assert (again.billed, again.used) == (0, 1), again
    kept = _read(old.id)
    assert kept.billed == 1 and not kept.rows[0].withheld and not kept.rows[0].is_duplicate


def test_a_retry_after_the_switch_came_on_judges_the_rows_already_saved(county, monkeypatch):
    county.outcome = "parcel_not_found"
    uid = _user()
    [rec] = county._records("probate")
    with SyncSessionLocal() as s:
        job = Job(id=str(uuid.uuid4()), user_id=uid, scraper_config_id=_config(s, uid, "probate"),
                  status="pending", trigger="manual")
        s.add(job)
        s.flush()
        s.add(Result(          # what the first attempt left, with the switch off
            id=str(uuid.uuid4()), job_id=job.id, user_id=uid, party_name=rec.party_name,
            parcel_id=rec.parcel_id, date_recorded=rec.date_recorded,
            enrichment_data=dict(rec.enrichment_data), is_duplicate=False,
            source_fingerprint=rec.raw_html_hash, dedup_hash=uuid.uuid4().hex))
        s.commit()
        job_id = job.id
    tasks.run_scrape_job.apply(args=[job_id])
    run = _read(job_id)
    assert (run.status, run.billed, len(run.rows)) == ("done", 0, 1), run
    assert run.rows[0].withheld


def test_a_window_with_no_filings_is_a_finished_run_with_nothing_billed(county):
    county.empty = True
    run = _run(_user(), "probate")
    assert (run.status, run.billed, run.used, run.rows) == ("done", 0, 0, []), run


@pytest.mark.parametrize("record_type", _TYPES)
def test_a_source_that_is_down_never_reads_as_zero(county, record_type):
    county.down = True
    run = _run(_user(), record_type)
    assert run.status != "done", run
    assert (run.billed, run.used, run.rows) == (0, 0, [])


# ── quota, tenants, files and batches ───────────────────────────────────────

def test_a_held_lead_uses_no_quota_and_the_cap_counts_qualified_leads_only(county):
    county.copies = 3
    uid = _user(limit=2, plan="starter")
    run = _run(uid, "probate")
    assert (run.billed, run.used) == (2, 2), run
    assert len(_csv(county.files[-1])) == 2
    county.missing, county.parcels["probate"] = "mailing_address", "131073011125999"
    other = _user(limit=2, plan="starter")
    held = _run(other, "probate")
    assert (held.billed, held.used) == (0, 0), held


def test_one_accounts_delivery_never_hides_or_bills_anothers(county):
    a, b = _user(), _user()
    assert _run(a, "probate").used == 1
    second = _run(b, "probate")
    assert (second.billed, second.used) == (1, 1) and not second.rows[0].is_duplicate
    chunks: list[bytes] = []
    render_combined_csv(b, [_run(a, "death_certificate").id], chunks.append)
    assert _csv(b"".join(chunks)) == []      # another account's run gives this one nothing


@pytest.mark.parametrize("record_type", _TYPES)
def test_a_formula_in_a_scraped_name_is_inert_in_the_csv(county, record_type):
    county.party = '=HYPERLINK("http://evil.example","DOE ADA")'
    assert _run(_user(), record_type).billed == 1
    [lead] = _csv(county.files[-1])
    cells = [v for v in lead.values() if v and "HYPERLINK" in v.upper()]
    assert cells and all(not v.lstrip().startswith(("=", "+", "-", "@")) for v in cells)


def test_a_batch_delivers_the_complete_types_and_holds_the_incomplete_one(county):
    from src.workers.batch_tasks import dispatch_batch_run

    uid = _user()
    with SyncSessionLocal() as s:
        batch = ScraperBatch(id=str(uuid.uuid4()), user_id=uid, name="Benton", state="WA",
                             fields=[], enrichment=[], schedule={}, deliver={}, status="active")
        s.add(batch)
        s.flush()
        for record_type in _TYPES:
            _config(s, uid, record_type, batch_id=batch.id)
        run = BatchRun(id=str(uuid.uuid4()), batch_id=batch.id, user_id=uid, status="pending")
        s.add(run)
        s.commit()
        run_id = run.id
    try:
        dispatch_batch_run(run_id)
    except OperationalError:
        pass                     # the committed jobs are what is run below
    with SyncSessionLocal() as s:
        jobs = {r.record_type: str(r.id) for r in s.execute(text(
            "SELECT j.id, c.record_type FROM jobs j JOIN scraper_configs c "
            "ON c.id = j.scraper_config_id WHERE j.user_id = :u"), {"u": uid})}
    assert set(jobs) == set(_TYPES)
    for record_type, job_id in jobs.items():
        county.missing = "mailing_address" if record_type == "trustee_sale" else None
        tasks.run_scrape_job.apply(args=[job_id])
    billed = {t: _read(j).billed for t, j in jobs.items()}
    assert billed == {t: int(t != "trustee_sale") for t in _TYPES}
    chunks: list[bytes] = []
    render_combined_csv(uid, list(jobs.values()), chunks.append)
    rows = _csv(b"".join(chunks))
    everything = " ".join(str(v) for r in rows for v in r.values())
    assert len(rows) == len(_TYPES) - 1
    assert {t for t, p in _PARCEL.items() if p in everything} == set(_TYPES) - {"trustee_sale"}


# ── the rule itself ─────────────────────────────────────────────────────────

def test_the_policy_is_bentons_alone():
    for record_type in _TYPES:
        assert benton_strict_applies(" Benton ", record_type, "wa")
        assert not benton_strict_applies("benton", record_type, "OR")     # Benton County, Oregon
        for other in ("franklin", "asotin", "", None):
            assert not benton_strict_applies(other, record_type, "WA")
    for other in ("code_violation", "divorce", None):
        assert not benton_strict_applies("benton", other, "WA")


_GOOD = {"party_name": "DOE, ADA M", "parcel_id": _PAGE_PARCEL,
         "property_address": "831 18TH AVE", "mailing_address": "PO BOX 1, KENNEWICK, WA 99336"}
_LOOKUP = {"source": BENTON_LOOKUP_SOURCE, "parcel": _PAGE_PARCEL, "outcome": "found"}
_ED = {"instrument_number": "021485", "assessor_lookup": _LOOKUP}


def test_python_and_sql_judge_every_row_alike():
    cases = [(_GOOD, _ED, True)]
    for field in _GOOD:
        cases += [({**_GOOD, field: bad}, _ED, False)
                  for bad in (None, "", "  ", "(enrichment unavailable)", "\u00a0", "--")]
    for field in ("property_address", "mailing_address"):
        cases.append(({**_GOOD, field: "UNKNOWN UNKNOWN"}, _ED, False))
    for parcel in ("13107301112500", "1310730111250033", "13107301112500X", "131073011125004"):
        cases.append(({**_GOOD, "parcel_id": parcel}, _ED, False))
    for lookup, ok in ((None, False), ([], False), ("found", False), ({}, False),
                       ({**_LOOKUP, "outcome": "none"}, True),
                       ({**_LOOKUP, "outcome": "parcel_not_found"}, False),
                       ({**_LOOKUP, "outcome": "error"}, False),
                       ({**_LOOKUP, "outcome": None}, False),
                       ({**_LOOKUP, "source": "pacs_franklin"}, False),      # another county
                       ({**_LOOKUP, "parcel": int(_PAGE_PARCEL)}, False)):
        cases.append((_GOOD, {**_ED, "assessor_lookup": lookup}, ok))
    for ref, ok in (({}, False), ({"instrument_number": ""}, False), ({"instrument_number": None}, False),
                    ({"instrument_number": True}, False), ({"instrument_number": {"a": 1}}, False),
                    ({"instrument_number": 21485}, True), ({"account_number": _PAGE_PARCEL}, True),
                    ({"nts_source": {"ts_number": "REC-1"}}, True), ({"nts_source": {}}, False),
                    ({"nts_source": "REC-1"}, False), ({"nts_source": {"ts_number": " "}}, False)):
        cases.append((_GOOD, {"assessor_lookup": _LOOKUP, **ref}, ok))
    uid = _user()
    with SyncSessionLocal() as s:
        job = Job(id=str(uuid.uuid4()), user_id=uid, scraper_config_id=_config(s, uid, "probate"),
                  status="done", trigger="manual")
        s.add(job)
        s.flush()
        want = {}
        for row, ed, ok in cases:
            rid, doc = str(uuid.uuid4()), stamp(ed, POLICY_BENTON_STRICT)
            assert is_qualified({**row, "enrichment_data": doc}) is ok, (row, ed)
            s.add(Result(id=rid, job_id=job.id, user_id=uid, source_fingerprint=rid,
                         enrichment_data=doc, **row))
            want[rid] = (ok, row, ed)
        s.commit()
        got = {str(r.id): r.ok for r in s.execute(text(
            f"SELECT r.id, {qualified_sql('r')} AS ok FROM results r WHERE r.job_id = :j"),  # noqa: S608
            {"j": job.id})}
    assert [w for rid, w in want.items() if got[rid] is not w[0]] == []


def test_the_state_says_whether_the_sweep_can_still_complete_it():
    def state(row=None, **ed):
        return qualification_state({**_GOOD, **(row or {}), "enrichment_data": stamp(
            {"instrument_number": "1", **ed}, POLICY_BENTON_STRICT)})

    waiting = {"mailing_address": None}
    assert state(assessor_lookup=_LOOKUP) == "qualified"
    assert state(waiting) == "enrichment_pending"
    assert state(waiting, assessor_lookup={**_LOOKUP, "outcome": "none"},
                 mailing_recovery_outcome="none") == "not_qualified"
    assert state(waiting, assessor_lookup={**_LOOKUP, "outcome": "parcel_not_found"}) == "not_qualified"
    assert state({**waiting, "party_name": None}) == "not_qualified"
    assert state({**waiting, "parcel_id": None}) == "not_qualified"
