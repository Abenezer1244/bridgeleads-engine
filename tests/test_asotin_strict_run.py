"""Asotin's four live record types through the real run_scrape_job (asotin_strict_v1).

The whole production task runs against the real test DB and Redis, with the real scraper
classes. Only network edges are replaced: the recorder portal's search, the statewide
parcel layer and the county's PACS pages. What they answer comes from the redacted real
fixtures (the PACS page of parcel 2712, MTC trustee-sale notice 155936, probate notice a);
the lis pendens page copies the portal's structure with invented parties.

A lead is delivered and billed only with an owner, a parcel, a property address and a
mailing address, judged after enrichment; every other row is held.
"""
from __future__ import annotations

import csv
import io
import json
import uuid
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from kombu.exceptions import OperationalError
from sqlalchemy import text

from src.api.auth import hash_password
from src.api.lead_actionability import withheld_sql
from src.api.lead_qualification import (
    ASOTIN_STRICT_TYPES,
    POLICY_ASOTIN_STRICT,
    four_field_policy,
    is_qualified,
    qualification_reasons,
    qualification_state,
    qualified_sql,
    stamp,
)
from src.db.models import (
    BatchRun,
    Job,
    NtsNotice,
    PacsTaxStatus,
    Result,
    ScraperBatch,
    ScraperConfig,
    User,
)
from src.db.session import SyncSessionLocal, system_sync_session
from src.scrapers import asotin_wa_recorder as recorder
from src.scrapers.enrichment import county_gis, pacs_parcel
from src.scrapers.enrichment.source_health import mark_source_healthy
from src.scrapers.reliability import ScraperExecutionError
from src.scrapers.sources import nts_nwmarket, nts_pdf
from src.scrapers.sources import nts_tacoma_index as nts
from src.scrapers.trustee_sale import nts_crawl_heartbeat_key
from src.utils.data_exporter import DataExporter
from src.workers import nts_crawler, probate_ingest, tasks
from src.workers.batch_export import render_combined_csv
from src.workers.pacs_tax_crawler import INVENTORY_KEY
from tests.test_asotin_recorder import _detail

_FIX = Path(__file__).parent / "fixtures"
_PACS_PARCEL = "10040300100010000"      # the parcel of the saved PACS page
_PARCEL = {"tax_delinquent": _PACS_PARCEL, "pre_foreclosure": "10510000400000000",
           "trustee_sale": "10040300800020000", "probate": "10412300600050000"}
_TYPES = ASOTIN_STRICT_TYPES
# The types whose reader delivers what the document printed and leaves the rest to enrichment.
_DOCUMENT_TYPES = ("pre_foreclosure", "trustee_sale")
_HEARTBEAT = nts_crawl_heartbeat_key("asotin")
_INVENTORY = INVENTORY_KEY("asotin")
_CLEAN = ("DELETE FROM pacs_tax_status WHERE county = 'asotin'",
          "DELETE FROM probate_notices WHERE county = 'asotin'",
          "DELETE FROM nts_notices WHERE county = 'asotin'",
          f"DELETE FROM external_source_health WHERE source_key IN ('{_HEARTBEAT}', '{_INVENTORY}')")
_USERS: list[str] = []


@pytest.fixture(autouse=True)
def _cleanup():
    """Asotin's caches start empty, its connectors are on for the test, and the accounts
    these tests made are deleted, children first."""
    with system_sync_session() as s:
        for sql in _CLEAN:
            s.execute(text(sql))
        on = [str(i) for i in s.execute(text(
            "UPDATE county_connectors SET active = true WHERE county = 'asotin' AND NOT active "
            "AND scraper_class <> '' RETURNING id")).scalars()]
        s.commit()
    yield
    ids, _USERS[:] = list(_USERS), []
    with system_sync_session() as s:
        for sql in _CLEAN:
            s.execute(text(sql))
        s.execute(text("UPDATE county_connectors SET active = false "
                       "WHERE id = ANY(CAST(:ids AS uuid[]))"), {"ids": on})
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


def _user() -> str:
    start = datetime.now(UTC) - timedelta(days=10)
    uid = str(uuid.uuid4())
    with SyncSessionLocal() as s:
        s.add(User(
            id=uid, email=f"asotin_{uid[:8]}@test.bridgeleads.io",
            password_hash=hash_password("TestPass123!"), plan="business", records_limit=5000,
            records_used=0, subscription_status="active", quota_anchor_at=start,
            quota_period_start=start, quota_period_end=start + timedelta(days=30),
            records_period_start=start))
        s.commit()
    _USERS.append(uid)
    return uid


def _config(s, uid: str, record_type: str, batch_id: str | None = None) -> str:
    cfg = ScraperConfig(
        id=str(uuid.uuid4()), user_id=uid, name=f"Asotin {record_type}", county="asotin",
        state="WA", record_type=record_type, fields=["party_name", "property_address"],
        enrichment=[], schedule={"frequency": "manual", "date_range_mode": "rolling_90"},
        deliver={"format": "csv", "emails": []}, active=True, batch_id=batch_id)
    s.add(cfg)
    s.flush()
    return cfg.id


class County:
    """What Asotin's sources answer in one test: ``missing`` names a field no source has."""

    def __init__(self, monkeypatch, tmp_path):
        self.missing: str | None = None
        self.owner: str | None = None        # overrides the owner name, for the export test
        self.empty = self.down = self.changed = False
        self.years_back = 1                  # the oldest unpaid tax year, before this one
        self.files: list[bytes] = []
        mp = monkeypatch
        page = (_FIX / "asotin_pacs_detail_2712.html").read_text(encoding="utf-8")
        self._answer = pacs_parcel.parse_detail(page, _PACS_PARCEL)
        assert self._answer.outcome == "found" and self._answer.mailing_address
        mp.setattr(pacs_parcel, "resolve_mailing", self._mailing)
        mp.setattr(county_gis, "safe_get", self._layer)
        mp.setattr(recorder.AsotinWARecorderScraper, "_search_with_unlock", self._search)
        real_scrape = tasks._run_scraper

        async def _scrape(*args, **kwargs):
            """The real scraper; a field the source did not print is blank on its record."""
            records = await real_scrape(*args, **kwargs)
            for rec in records:
                if self.owner:
                    rec.party_name = self.owner
                if self.missing == "owner":
                    rec.party_name = None
                elif self.missing:
                    setattr(rec, self.missing, None)
            return records

        mp.setattr(tasks, "_run_scraper", _scrape)
        build = DataExporter.export

        def _export(exporter, *args, **kwargs):
            path = build(exporter, *args, **kwargs)
            self.files.append(Path(path).read_bytes())
            return path

        mp.setattr(DataExporter, "export", _export)

    # ── network edges ──
    def _mailing(self, county, parcel_ids, **_kw):
        assert county == "asotin"
        none = pacs_parcel.MailingAnswer("none")
        return dict.fromkeys(parcel_ids, none if self.missing == "mailing_address" else self._answer)

    def _layer(self, _url, params=None, **_kw):
        where = (params or {}).get("where", "")
        found = [] if self.missing == "property_address" else [
            {"attributes": {"ORIG_PARCEL_ID": p, "SITUS_ADDRESS": f"{n} 18TH AVE",
                            "SITUS_CITY_NM": "CLARKSTON", "SITUS_ZIP_NR": "99403"}}
            for n, p in enumerate(_PARCEL.values(), 831) if p in where]
        body = {"features": found}
        return SimpleNamespace(status_code=200, json=lambda: body, text=json.dumps(body))

    async def _search(self, start, end):
        if self.down:
            raise ScraperExecutionError("asotin recorder: the portal refused the search")
        if self.empty:
            return []
        page = recorder.parse_page(
            _detail(recorded=f"{start:%m/%d/%Y} 02:15:09 PM", parcels=(_PARCEL["pre_foreclosure"],),
                    doc_type="Deed" if self.changed else "Lis Penden"))
        recorder.check_page(page, expected_first=1, start=start, end=end, subtype_label="Lis Penden")
        return list(page.cards)

    # ── the caches the DB-backed readers read ──
    def seed(self, record_type: str) -> None:
        today = date.today()
        with system_sync_session() as s:
            if record_type in ("trustee_sale", "probate") and not self.down:
                mark_source_healthy(s, _HEARTBEAT)
            if record_type == "tax_delinquent" and not self.down:
                mark_source_healthy(s, _INVENTORY)
                owing = not self.empty
                s.add(PacsTaxStatus(
                    county="asotin", state="WA", parcel_id=_PACS_PARCEL, outcome="found",
                    owner_name="OWNER REDACTED", property_address=self._answer.mailing_address,
                    mailing_address=self._answer.mailing_address,
                    delinquent_amount=Decimal("1240.55") if owing else Decimal("0"),
                    oldest_delinquent_year=today.year - self.years_back if owing else None,
                    years_owing=[today.year - self.years_back] if owing else [], as_of=today, checked_at=datetime.now(UTC)))
            if record_type == "trustee_sale" and not self.empty:
                block = nts_pdf.normalize_pdf_text(nts_pdf.extract_pdf_text(
                    (_FIX / "nts_nwmarket_asotin_155936.pdf").read_bytes()))
                assert nts_crawler._ingest_pdf_blocks(
                    s, NtsNotice, [block], pdf_url="https://www.nwmarket.com/155936_pdf.pdf",
                    source=nts_nwmarket.SOURCE, county="asotin", parse_fn=nts.parse_tacoma_notice,
                    today=date(2026, 9, 1), summary={"skipped": 0, "errored": 0}) == 1
                # The real notice's sale has passed: the same notice with its sale ahead.
                s.execute(text("UPDATE nts_notices SET auction_date = :d, is_active = true "
                               "WHERE county = 'asotin'"), {"d": today + timedelta(days=20)})
            if record_type == "probate" and not self.empty:
                rows = [f["attributes"] for f in json.loads(
                    (_FIX / "asotin_parcel_layer_owners.json").read_text())["features"]]
                assert probate_ingest.ingest_text(
                    s, (_FIX / "asotin_probate_notice_a.txt").read_text(encoding="utf-8"),
                    advert_id="2267", pdf_url="https://x/2267.pdf", now=datetime.now(UTC),
                    lookup=lambda surname: [r for r in rows if surname in r["NAME"]],
                    gate=lambda *_a: None) == "matched"
                s.execute(text("UPDATE probate_notices SET first_published = :d "
                               "WHERE county = 'asotin'"), {"d": today - timedelta(days=5)})
            s.commit()


@pytest.fixture
def county(monkeypatch, tmp_path):
    return County(monkeypatch, tmp_path)


def _run(uid: str, record_type: str):
    with SyncSessionLocal() as s:
        cfg = _config(s, uid, record_type)
        job = Job(id=str(uuid.uuid4()), user_id=uid, scraper_config_id=cfg,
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
            "r.is_duplicate, r.duplicate_reason, r.phone, r.enrichment_data::text AS ed, "
            f"{withheld_sql('r')} AS withheld FROM results r WHERE r.job_id = :j"),
            {"j": job_id}).all()
        used = s.execute(text("SELECT records_used FROM users WHERE id = :u"),
                         {"u": job.user_id}).scalar_one()
    return SimpleNamespace(id=str(job.id), status=job.status, billed=job.billed_count or 0,
                           error=job.error_message, rows=rows, used=used)


def _held_lines(job_id: str) -> list[str]:
    with SyncSessionLocal() as s:
        return list(s.execute(text("SELECT message FROM job_logs WHERE job_id = :j AND message LIKE "
                                   "'% held back: %'"), {"j": job_id}).scalars())


def _csv(raw: bytes) -> list[dict]:
    return list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))


# ── delivered and billed once ───────────────────────────────────────────────

@pytest.mark.parametrize("record_type", _TYPES)
def test_a_complete_lead_is_delivered_and_billed_once(county, record_type):
    county.seed(record_type)
    uid = _user()
    first = _run(uid, record_type)
    assert (first.status, first.billed, first.used) == ("done", 1, 1), first
    [row] = first.rows
    assert row.party_name and row.parcel_id == _PARCEL[record_type]
    assert row.property_address and row.mailing_address
    ed = json.loads(row.ed)
    assert ed["qualification_policy"] == POLICY_ASOTIN_STRICT
    assert "delivery_excluded_reason" not in ed and not row.withheld
    assert row.phone is None                 # skip trace is off: a phone is never required
    assert len(_csv(county.files[-1])) == 1

    # The same property again, for the same account: a copy, never a second charge.
    again = _run(uid, record_type)
    assert (again.status, again.billed, again.used) == ("done", 0, 1), again
    [copy] = again.rows
    assert copy.is_duplicate and (copy.duplicate_reason or "prior_run") == "prior_run"
    assert _csv(county.files[-1]) == []


# ── held, never delivered or billed ─────────────────────────────────────────

_FIELD_REASON = {"owner": "missing_owner", "parcel_id": "parcel_unresolved",
                 "property_address": "missing_property_address",
                 "mailing_address": "mailing_unresolved"}


@pytest.mark.parametrize("record_type", _TYPES)
@pytest.mark.parametrize("missing", list(_FIELD_REASON))
def test_a_lead_missing_a_required_field_after_enrichment_is_held(county, record_type, missing):
    county.missing = missing
    county.seed(record_type)
    run = _run(_user(), record_type)
    assert (run.status, run.billed, run.used) == ("done", 0, 0), run
    [row] = run.rows
    assert row.withheld                       # nothing may deliver it or buy contact data for it
    ed = json.loads(row.ed)
    assert ed["delivery_excluded_reason"] in ("not_qualified", "no_address")
    assert _FIELD_REASON[missing] in qualification_reasons({**row._mapping, "enrichment_data": ed})
    assert _csv(county.files[-1]) == []
    assert _held_lines(run.id) == ["1 record held back: not delivered and not billed, because the "
                                   "owner, the parcel, the property address or the mailing address "
                                   "is missing."]


@pytest.mark.parametrize("record_type", _DOCUMENT_TYPES)
def test_a_lead_with_no_address_at_all_is_held_and_reported(county, monkeypatch, record_type):
    county.missing = "property_address"
    monkeypatch.setattr(pacs_parcel, "resolve_mailing", lambda _c, ids, **_k: dict.fromkeys(
        ids, pacs_parcel.MailingAnswer("none")))
    county.seed(record_type)
    run = _run(_user(), record_type)
    assert (run.status, run.billed, run.used) == ("done", 0, 0), run
    assert run.rows[0].withheld and len(_held_lines(run.id)) == 1


@pytest.mark.parametrize("record_type", _DOCUMENT_TYPES)
def test_a_held_lead_is_delivered_and_billed_once_by_a_later_complete_run(county, record_type):
    county.missing = "mailing_address"
    county.seed(record_type)
    uid = _user()
    held = _run(uid, record_type)
    assert (held.billed, held.used) == (0, 0)
    county.missing = None
    later = _run(uid, record_type)
    assert (later.status, later.billed, later.used) == ("done", 1, 1), later
    assert len(_csv(county.files[-1])) == 1
    # The first run stays as it was: its row is still held, still unbilled.
    assert _read(held.id).rows[0].withheld and _read(held.id).billed == 0


@pytest.mark.parametrize("record_type", _DOCUMENT_TYPES)
def test_a_copy_of_a_held_lead_is_held_not_already_delivered(county, record_type):
    county.missing = "mailing_address"
    county.seed(record_type)
    uid = _user()
    _run(uid, record_type)
    again = _run(uid, record_type)
    assert (again.billed, again.used) == (0, 0)
    assert json.loads(again.rows[0].ed)["delivery_excluded_reason"] in ("not_qualified", "no_address")


def test_an_old_tax_debt_is_billed_once_and_the_customer_can_see_it(county):
    """Asotin is exempt from the 18-month cap (owner decision 2026-12-31). What is billed
    must also pass both forms of the cap that the lists, files and dialer apply."""
    from src.api.tax_filters import TAX_CAP_BIND, tax_cap_condition, tax_cap_min_year, tax_cap_sql

    county.years_back = 4
    county.seed("tax_delinquent")
    uid = _user()
    run = _run(uid, "tax_delinquent")
    assert (run.status, run.billed, run.used) == ("done", 1, 1), run
    assert len(_csv(county.files[-1])) == 1
    today = datetime.now(UTC).date()
    with SyncSessionLocal() as s:
        seen = s.query(Result).filter(Result.job_id == run.id, tax_cap_condition(today)).all()
        assert [r.delinquent_bill_year < tax_cap_min_year(today) for r in seen] == [True]
        assert s.execute(text(f"SELECT count(*) FROM results r WHERE r.job_id = :j AND {tax_cap_sql('r')}"),
                         {"j": run.id, TAX_CAP_BIND: tax_cap_min_year(today)}).scalar_one() == 1
    again = _run(uid, "tax_delinquent")
    assert (again.billed, again.used) == (0, 1), again


# ── the file ────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("record_type", _TYPES)
def test_a_formula_in_a_scraped_name_is_inert_in_the_csv(county, record_type):
    county.owner = '=HYPERLINK("http://evil.example","DOE ADA")'
    county.seed(record_type)
    run = _run(_user(), record_type)
    assert run.billed == 1
    [lead] = _csv(county.files[-1])
    cells = [v for v in lead.values() if v and "HYPERLINK" in v.upper()]
    assert cells and all(not v.lstrip().startswith(("=", "+", "-", "@")) for v in cells)


# ── nothing found, and a source that is down ────────────────────────────────

@pytest.mark.parametrize("record_type", _TYPES)
def test_a_proven_empty_window_is_a_finished_run_with_nothing_billed(county, record_type):
    county.empty = True
    county.seed(record_type)
    run = _run(_user(), record_type)
    assert (run.status, run.billed, run.used, run.rows) == ("done", 0, 0, []), run


@pytest.mark.parametrize("record_type", _TYPES)
def test_a_source_that_is_down_never_reads_as_zero(county, record_type):
    county.down = county.empty = True
    county.seed(record_type)
    run = _run(_user(), record_type)
    assert run.status != "done", run
    assert (run.billed, run.used, run.rows) == (0, 0, [])


def test_a_changed_recorder_page_fails_the_run_instead_of_reading_as_zero(county):
    county.changed = True
    run = _run(_user(), "pre_foreclosure")
    assert run.status != "done", run
    assert (run.billed, run.used, run.rows) == (0, 0, [])


# ── a batch of all four ─────────────────────────────────────────────────────

def test_a_batch_delivers_the_complete_types_and_holds_the_incomplete_one(county):
    from src.workers.batch_tasks import dispatch_batch_run

    for record_type in _TYPES:
        county.seed(record_type)
    uid = _user()
    with SyncSessionLocal() as s:
        batch = ScraperBatch(id=str(uuid.uuid4()), user_id=uid, name="Asotin", state="WA",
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
    done = {}
    for record_type, job_id in jobs.items():
        county.missing = "mailing_address" if record_type == "trustee_sale" else None
        tasks.run_scrape_job.apply(args=[job_id])
        done[record_type] = _read(job_id)
    assert {t: (r.status, r.billed) for t, r in done.items()} == {
        "probate": ("done", 1), "pre_foreclosure": ("done", 1),
        "tax_delinquent": ("done", 1), "trustee_sale": ("done", 0)}
    assert _read(jobs["probate"]).used == 3
    # The combined file the customer downloads: the three billed leads, never the held one.
    chunks: list[bytes] = []
    render_combined_csv(uid, list(jobs.values()), chunks.append)
    rows = _csv(b"".join(chunks))
    everything = " ".join(str(v) for r in rows for v in r.values())
    assert len(rows) == 3
    assert {t for t, p in _PARCEL.items() if p in everything} == set(_TYPES) - {"trustee_sale"}


# ── the rule itself ─────────────────────────────────────────────────────────

def test_the_policy_is_asotins_alone():
    for record_type in _TYPES:
        assert four_field_policy("asotin", record_type, "WA") == POLICY_ASOTIN_STRICT
        assert four_field_policy(" Asotin ", record_type, "wa") == POLICY_ASOTIN_STRICT
        for other in ("king", "columbia", "garfield", "", None):
            assert four_field_policy(other, record_type, "WA") != POLICY_ASOTIN_STRICT
        assert four_field_policy("asotin", record_type, "ID") is None
    for other in ("code_violation", "divorce", "death_certificate"):
        assert four_field_policy("asotin", other, "WA") is None


_GOOD = {"party_name": "DOE, ADA M", "parcel_id": _PACS_PARCEL,
         "property_address": "831 18TH AVE", "mailing_address": "PO BOX 1, CLARKSTON, WA 99403"}
_BAD = (None, "", "  ", "(enrichment unavailable)", "\u00a0", "--")


def test_python_and_sql_judge_every_row_alike():
    cases = [(dict(_GOOD), True)]
    for field in _GOOD:
        cases += [({**_GOOD, field: bad}, False) for bad in _BAD]
    for field in ("property_address", "mailing_address"):
        cases += [({**_GOOD, field: "UNKNOWN UNKNOWN"}, False)]
    ed = stamp({"source": "x"}, POLICY_ASOTIN_STRICT)
    uid = _user()
    with SyncSessionLocal() as s:
        cfg = _config(s, uid, "trustee_sale")
        job = Job(id=str(uuid.uuid4()), user_id=uid, scraper_config_id=cfg, status="done",
                  trigger="manual")
        s.add(job)
        s.flush()
        want = {}
        for row, ok in cases:
            rid = str(uuid.uuid4())
            assert is_qualified({**row, "enrichment_data": ed}) is ok, row
            s.add(Result(id=rid, job_id=job.id, user_id=uid, source_fingerprint=rid,
                         enrichment_data=ed, **row))
            want[rid] = ok
        s.commit()
        got = {str(r.id): r.ok for r in s.execute(text(
            f"SELECT r.id, {qualified_sql('r')} AS ok FROM results r WHERE r.job_id = :j"),  # noqa: S608
            {"j": job.id})}
    assert got == want


def test_only_a_missing_mailing_address_is_still_pending():
    ed = stamp({}, POLICY_ASOTIN_STRICT)
    assert qualification_state({**_GOOD, "enrichment_data": ed}) == "qualified"
    row = {**_GOOD, "mailing_address": None}
    assert qualification_state({**row, "enrichment_data": ed}) == "enrichment_pending"
    settled = {**ed, "mailing_recovery_outcome": "none"}
    assert qualification_state({**row, "enrichment_data": settled}) == "not_qualified"
    assert qualification_state({**_GOOD, "party_name": None, "enrichment_data": ed}) == "not_qualified"
