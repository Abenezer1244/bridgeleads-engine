"""Columbia's four built record types through the real run_scrape_job (columbia_strict_v1).

The whole production task runs on the real test DB and Redis, with the real scraper
classes; the recorder types run the real iDocMarket template in real Chromium. Only network
edges are replaced: the portal's pages (the live card markup with invented names, from
test_idocmarket), the statewide parcel layer and the county's PACS pages (saved, redacted).

The recorder connector is OFF in production (iDocMarket's terms bar automated access) and its
index prints no parcel, so today every recorder row would be held. The complete-lead tests
give the row the parcel a permitted source would have to supply.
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

from src.api import lead_qualification as lq
from src.api.auth import create_secure_token, hash_password
from src.api.lead_actionability import actionable_condition
from src.db.models import (
    BatchRun,
    CountyConnector,
    Job,
    PacsTaxStatus,
    Result,
    ScraperBatch,
    ScraperConfig,
    User,
)
from src.db.session import SyncSessionLocal, system_sync_session
from src.scrapers.enrichment import county_gis, pacs_parcel
from src.scrapers.enrichment.source_health import mark_source_healthy
from src.scrapers.templates import idocmarket
from src.utils.data_exporter import DataExporter
from src.workers import tasks
from src.workers.batch_export import finalize_batch_run, render_combined_csv
from src.workers.pacs_tax_crawler import INVENTORY_KEY
from tests.test_asotin_strict_run import _FIELD_REASON, _csv, _held_lines, _read
from tests.test_idocmarket import _FORM, _card, _page_html

_FIX = Path(__file__).parent / "fixtures"
_PARCEL = "1180050890000"               # the parcel of the saved PACS page
_TYPES = lq.COLUMBIA_STRICT_TYPES
_RECORDER = tuple(t for t in _TYPES if t != "tax_delinquent")
_DOC = {"probate": "LACK OF PROBATE AFFIDAVIT", "death_certificate": "CERTIFICATE OF DEATH",
        "pre_foreclosure": "NOTICE OF TRUSTEE'S SALE"}
_INVENTORY = INVENTORY_KEY("columbia")

pytestmark = pytest.mark.usefixtures("db", "connectors")  # db: its teardown deletes the accounts


def _wipe(s) -> None:
    s.execute(text("DELETE FROM pacs_tax_status WHERE county = 'columbia'"))
    s.execute(text("DELETE FROM external_source_health WHERE source_key = :k"), {"k": _INVENTORY})


@pytest.fixture
def connectors():
    """Both Columbia connectors on for the test, cache empty. Production's recorder row was
    seeded outside the migrations and is off, so a migrated test database has none: the test
    adds the same template row and removes it."""
    recorder = str(uuid.uuid4())
    with system_sync_session() as s:
        _wipe(s)
        on = [str(i) for i in s.execute(text(
            "UPDATE county_connectors SET active = true WHERE county = 'columbia' "
            "AND NOT active RETURNING id")).scalars()]
        s.add(CountyConnector(
            id=recorder, county="columbia", state="WA", record_types=list(_RECORDER),
            scraper_class="", scraper_mode="template", render_mode="playwright",
            base_url="https://www.idocmarket.com/COLWA1/Document/Search", active=True))
        s.commit()
    yield
    with system_sync_session() as s:
        _wipe(s)
        s.execute(text("DELETE FROM county_connectors WHERE id = :i"), {"i": recorder})
        s.execute(text("UPDATE county_connectors SET active = false "
                       "WHERE id = ANY(CAST(:ids AS uuid[]))"), {"ids": on})
        s.commit()


def _user() -> str:
    start = datetime.now(UTC) - timedelta(days=10)
    uid = str(uuid.uuid4())
    with SyncSessionLocal() as s:
        s.add(User(
            id=uid, email=f"columbia_{uid[:8]}@test.bridgeleads.io",
            password_hash=hash_password("TestPass123!"), plan="business", records_limit=5000,
            records_used=0, subscription_status="active", quota_anchor_at=start,
            quota_period_start=start, quota_period_end=start + timedelta(days=30),
            records_period_start=start))
        s.commit()
    return uid


def _config(s, uid: str, record_type: str, batch_id: str | None = None) -> str:
    cfg = ScraperConfig(
        id=str(uuid.uuid4()), user_id=uid, name=f"Columbia {record_type}", county="columbia",
        state="WA", record_type=record_type, fields=["party_name", "property_address"],
        enrichment=[], schedule={"frequency": "manual", "date_range_mode": "rolling_7"},
        deliver={"format": "csv", "emails": []}, active=True, batch_id=batch_id)
    s.add(cfg)
    s.flush()
    return cfg.id


class County:
    """What Columbia's sources answer in one test: ``missing`` names a field no source has."""

    def __init__(self, monkeypatch):
        self.missing: str | None = None
        self.empty = self.down = False
        self.formula = False
        self.files: list[bytes] = []
        mp = monkeypatch
        page = (_FIX / f"columbia_pacs_detail_{_PARCEL}.html").read_text(encoding="utf-8")
        self._answer = pacs_parcel.parse_detail(page, _PARCEL)
        assert self._answer.outcome == "found" and self._answer.mailing_address
        mp.setattr(pacs_parcel, "resolve_mailing", self._mailing)
        mp.setattr(county_gis, "safe_get", self._layer)
        mp.setattr(idocmarket.IDocMarketScraper, "navigate", self._navigator())
        mp.setattr(idocmarket, "_SEARCH_PAUSE_MS", 0)
        real_scrape = tasks._run_scraper

        async def _scrape(*args, **kwargs):
            """The real scraper, plus the parcel (see the module docstring); a field no
            source has is blank on its record."""
            records = await real_scrape(*args, **kwargs)
            for rec in records:
                rec.parcel_id = rec.parcel_id or _PARCEL
                if self.formula:
                    rec.party_name = '=HYPERLINK("http://evil.example","DOE ADA")'
                if self.missing:
                    setattr(rec, {"owner": "party_name"}.get(self.missing, self.missing), None)
            return records

        mp.setattr(tasks, "_run_scraper", _scrape)
        build = DataExporter.export

        def _export(exporter, *args, **kwargs):
            path = build(exporter, *args, **kwargs)
            self.files.append(Path(path).read_bytes())
            return path

        mp.setattr(DataExporter, "export", _export)

    # ── network edges ──
    def _navigator(self):
        county = self

        async def navigate(scraper, url, wait_until="domcontentloaded"):
            """The portal: GET serves the search form, the form POSTs back to the same URL."""
            async def serve(route):
                if route.request.method != "POST":
                    form = _FORM.replace("<form>", f'<form method="post" action="{url}">').replace(
                        "</form>", '<input type="submit" value="Search"></form>')
                    await route.fulfill(status=200, content_type="text/html", body=form)
                elif county.down:
                    await route.fulfill(status=403, content_type="text/html", body="403 Forbidden")
                else:
                    await route.fulfill(status=200, content_type="text/html",
                                        body=county._results(scraper.active_record_type))

            await scraper.page.unroute_all()
            await scraper.page.route("**/*", serve)
            await scraper.page.goto(url, wait_until=wait_until)

        return navigate

    def _results(self, record_type: str) -> str:
        if self.empty:
            return _page_html([])
        yesterday = date.today() - timedelta(days=1)
        return _page_html([_card(
            _DOC[record_type], "90031", f"{yesterday.month}/{yesterday.day}/{yesterday.year}",
            ["DOE, ADA M"], ["SAMPLE TRUSTEE SERVICES INC" if record_type == "pre_foreclosure"
                             else "THE PUBLIC"], "SAMPLE ADD 9 5")])

    def _mailing(self, county, parcel_ids, **_kw):
        assert county == "columbia"
        none = pacs_parcel.MailingAnswer("none")
        return dict.fromkeys(parcel_ids, none if self.missing == "mailing_address" else self._answer)

    def _layer(self, _url, params=None, **_kw):
        found = [] if self.missing == "property_address" else [
            {"attributes": {"ORIG_PARCEL_ID": _PARCEL, "SITUS_ADDRESS": "500 S 5TH ST",
                            "SITUS_CITY_NM": "DAYTON", "SITUS_ZIP_NR": "99328"}}]
        body = {"features": found}
        return SimpleNamespace(status_code=200, json=lambda: body, text=json.dumps(body))

    def seed_tax(self) -> None:
        """The tax crawl's cache: fresh, or never refreshed when the source is down."""
        if self.down:
            return
        today, owing = date.today(), not self.empty
        with system_sync_session() as s:
            mark_source_healthy(s, _INVENTORY)
            s.add(PacsTaxStatus(
                county="columbia", state="WA", parcel_id=_PARCEL, outcome="found",
                owner_name="OWNER REDACTED", property_address="500 S 5TH ST, DAYTON, WA 99328",
                mailing_address=self._answer.mailing_address,
                delinquent_amount=Decimal("812.40") if owing else Decimal("0"),
                oldest_delinquent_year=today.year - 1 if owing else None,
                years_owing=[today.year - 1] if owing else [], as_of=today,
                checked_at=datetime.now(UTC)))
            s.commit()


@pytest.fixture
def county(monkeypatch):
    return County(monkeypatch)


def _run(county: County, uid: str, record_type: str):
    if record_type == "tax_delinquent":
        with system_sync_session() as s:
            _wipe(s)
            s.commit()
        county.seed_tax()
    with SyncSessionLocal() as s:
        job = Job(id=str(uuid.uuid4()), user_id=uid, scraper_config_id=_config(s, uid, record_type),
                  status="pending", trigger="manual")
        s.add(job)
        s.commit()
        job_id = job.id
    tasks.run_scrape_job.apply(args=[job_id])
    return _read(job_id)


# ── delivered and billed once ───────────────────────────────────────────────

@pytest.mark.parametrize("record_type", _TYPES)
def test_a_complete_lead_is_delivered_and_billed_once(county, record_type):
    uid = _user()
    first = _run(county, uid, record_type)
    assert (first.status, first.billed, first.used) == ("done", 1, 1), first
    [row] = first.rows
    assert row.party_name and row.parcel_id == _PARCEL
    assert row.property_address and row.mailing_address
    ed = json.loads(row.ed)
    assert ed["qualification_policy"] == lq.POLICY_COLUMBIA_STRICT
    assert "delivery_excluded_reason" not in ed and not row.withheld
    assert row.phone is None                 # skip trace is off: a phone is never required
    assert len(_csv(county.files[-1])) == 1

    again = _run(county, uid, record_type)   # the same property, the same account
    assert (again.status, again.billed, again.used) == ("done", 0, 1), again
    [copy] = again.rows
    assert copy.is_duplicate and (copy.duplicate_reason or "prior_run") == "prior_run"
    assert _csv(county.files[-1]) == []


# ── held, never delivered or billed ─────────────────────────────────────────

@pytest.mark.parametrize("record_type", _TYPES)
@pytest.mark.parametrize("missing", list(_FIELD_REASON))
def test_a_lead_missing_a_required_field_is_held(county, record_type, missing):
    county.missing = missing
    run = _run(county, _user(), record_type)
    assert (run.status, run.billed, run.used) == ("done", 0, 0), run
    [row] = run.rows
    assert row.withheld
    with SyncSessionLocal() as s:            # what the dialer and webhook senders select from
        assert s.query(Result).filter(Result.job_id == run.id, actionable_condition()).count() == 0
    ed = json.loads(row.ed)
    assert ed["delivery_excluded_reason"] in ("not_qualified", "no_address")
    assert _FIELD_REASON[missing] in lq.qualification_reasons(
        {**row._mapping, "enrichment_data": ed})
    assert _csv(county.files[-1]) == []
    assert len(_held_lines(run.id)) == 1


@pytest.mark.parametrize("record_type", _RECORDER)
def test_a_held_lead_waits_for_a_later_complete_run(county, record_type):
    county.missing = "mailing_address"
    uid = _user()
    held = _run(county, uid, record_type)
    copy = _run(county, uid, record_type)    # still incomplete: held again, never "delivered"
    assert (held.billed, copy.billed, copy.used) == (0, 0, 0)
    assert json.loads(copy.rows[0].ed)["delivery_excluded_reason"] in ("not_qualified", "no_address")
    county.missing = None
    later = _run(county, uid, record_type)
    assert (later.status, later.billed, later.used) == ("done", 1, 1), later
    assert _read(held.id).rows[0].withheld and _read(held.id).billed == 0


# ── the file, a true zero, a source that is down ────────────────────────────

@pytest.mark.parametrize("record_type", _TYPES)
def test_a_formula_in_a_scraped_name_is_inert_in_the_csv(county, record_type):
    county.formula = True
    assert _run(county, _user(), record_type).billed == 1
    [lead] = _csv(county.files[-1])
    cells = [v for v in lead.values() if v and "HYPERLINK" in v.upper()]
    assert cells and all(not v.lstrip().startswith(("=", "+", "-", "@")) for v in cells)


@pytest.mark.parametrize("record_type", _TYPES)
def test_a_proven_empty_answer_is_a_finished_run_with_nothing_billed(county, record_type):
    county.empty = True
    run = _run(county, _user(), record_type)
    assert (run.status, run.billed, run.used, run.rows) == ("done", 0, 0, []), run


@pytest.mark.parametrize("record_type", _TYPES)
def test_a_source_that_is_down_never_reads_as_zero(county, record_type):
    county.down = True
    run = _run(county, _user(), record_type)
    assert run.status != "done", run
    assert (run.billed, run.used, run.rows) == (0, 0, [])


# ── a batch, and other accounts ─────────────────────────────────────────────

def test_a_batch_with_a_failed_child_is_not_reported_complete(county):
    from src.workers.batch_tasks import dispatch_batch_run

    uid = _user()
    with SyncSessionLocal() as s:
        batch = ScraperBatch(id=str(uuid.uuid4()), user_id=uid, name="Columbia", state="WA",
                             fields=[], enrichment=[], schedule={}, deliver={}, status="active")
        s.add(batch)
        s.flush()
        for record_type in ("tax_delinquent", "probate"):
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
    assert set(jobs) == {"tax_delinquent", "probate"}
    county.seed_tax()
    tasks.run_scrape_job.apply(args=[jobs["tax_delinquent"]])
    county.down = True
    tasks.run_scrape_job.apply(args=[jobs["probate"]])
    with SyncSessionLocal() as s:    # its retries are spent
        s.execute(text("UPDATE jobs SET status = 'failed', finished_at = now() WHERE id = :j"),
                  {"j": jobs["probate"]})
        s.commit()
        finalize_batch_run(s, s.get(BatchRun, run_id))
        s.commit()
        status = s.execute(text("SELECT status FROM batch_runs WHERE id = :i"), {"i": run_id}).scalar_one()
    assert status == "partial"
    chunks: list[bytes] = []
    render_combined_csv(uid, list(jobs.values()), chunks.append)
    assert len(_csv(b"".join(chunks))) == 1  # the lead that was delivered, nothing for the failure


async def test_another_account_sees_and_is_charged_nothing(county, client):
    import asyncio

    owner, other = _user(), _user()
    run = await asyncio.to_thread(_run, county, owner, "tax_delinquent")
    assert run.billed == 1
    for uid, status in ((owner, 200), (other, 404)):
        headers = {"Authorization": f"Bearer {create_secure_token(uid)}"}
        for path in ("results", "download"):
            got = await client.get(f"/jobs/{run.id}/{path}", headers=headers)
            assert got.status_code == status, (path, got.text[:200])
    chunks: list[bytes] = []
    render_combined_csv(other, [run.id], chunks.append)
    assert list(csv.DictReader(io.StringIO(b"".join(chunks).decode("utf-8-sig")))) == []
    theirs = await asyncio.to_thread(_run, county, other, "tax_delinquent")
    assert (theirs.billed, theirs.used) == (1, 1)  # one account's lead never dedupes another's


# ── the turn of the year ────────────────────────────────────────────────────

async def test_a_2026_debt_becomes_a_lead_when_the_county_page_reaches_2027():
    """The real crawl and reader over one parcel owing only its 2026 tax: this year's tax on
    December 31, prior-year debt from the first page read in 2027. No parcel is dropped from
    coverage on the way, and a page still dated 2026 is not promoted early."""
    from src.scrapers.columbia_wa_tax_delinquent import ColumbiaWATaxDelinquentScraper
    from src.scrapers.enrichment.pacs_tax import Statement, TaxAnswer
    from src.workers.pacs_tax_crawler import crawl_county

    def page(as_of: date):
        return lambda _county, parcels, **_kw: {p: TaxAnswer(
            "found", as_of=as_of,
            statements=[Statement(2026, "S1", Decimal("300.00"), Decimal("0"), Decimal("0"))],
            owner_name="OWNER REDACTED", property_address="500 S 5TH ST, DAYTON, WA 99328",
            mailing_address="PO BOX 1, DAYTON, WA 99328") for p in parcels}

    def layer(url):
        return {"count": 1} if "returnCountOnly" in url else {
            "features": [{"attributes": {"ORIG_PARCEL_ID": _PARCEL}}]}

    async def leads(as_of: date):
        with system_sync_session() as s:
            done = crawl_county("columbia", s, fetch=layer, resolve=page(as_of),
                                now=datetime(as_of.year, as_of.month, as_of.day, 1, tzinfo=UTC))
            assert done["settled"] == 1
            # the reader's freshness and coverage gates run on the real clock
            s.execute(text("UPDATE pacs_tax_status SET checked_at = now() WHERE county = 'columbia'"))
            mark_source_healthy(s, _INVENTORY)
            s.commit()
        return await ColumbiaWATaxDelinquentScraper().scrape("12/01/2026", "01/02/2027")

    assert await leads(date(2026, 12, 31)) == []
    [lead] = await leads(date(2027, 1, 1))
    assert (lead.parcel_id, lead.enrichment_data["bill_year"]) == (_PARCEL, 2026)


# ── the rule itself ─────────────────────────────────────────────────────────

def test_the_policy_covers_columbias_built_types_only():
    for record_type in _TYPES:
        assert lq.four_field_policy(" Columbia ", record_type, "wa") == lq.POLICY_COLUMBIA_STRICT
        assert lq.four_field_policy("columbia", record_type, "OR") is None
        for other in ("king", "ferry", "garfield", "", None):
            assert lq.four_field_policy(other, record_type, "WA") is None
    for other in ("code_violation", "divorce", "trustee_sale"):
        assert lq.four_field_policy("columbia", other, "WA") is None


def test_python_and_sql_judge_every_row_alike():
    good = {"party_name": "DOE, ADA M", "parcel_id": _PARCEL,
            "property_address": "500 S 5TH ST", "mailing_address": "PO BOX 1, DAYTON, WA 99328"}
    cases = [(good, True)] + [({**good, f: bad}, False) for f in good
                              for bad in (None, "", "  ", "(enrichment unavailable)", "--")]
    ed = json.dumps(lq.stamp({}, lq.POLICY_COLUMBIA_STRICT))
    with SyncSessionLocal() as s:
        for row, ok in cases:
            assert lq.is_qualified({**row, "enrichment_data": json.loads(ed)}) is ok, row
            assert s.execute(text(
                f"SELECT {lq.qualified_sql('r')} FROM (SELECT CAST(:party_name AS text) party_name, "  # noqa: S608
                "CAST(:parcel_id AS text) parcel_id, CAST(:property_address AS text) property_address, "
                "CAST(:mailing_address AS text) mailing_address, CAST(NULL AS text) date_recorded, "
                "CAST(NULL AS date) auction_date, CAST(NULL AS numeric) delinquent_amount, "
                "CAST(NULL AS integer) delinquent_bill_year, "
                "CAST(:ed AS json) enrichment_data) r"), {**row, "ed": ed}).scalar_one() is ok, row
