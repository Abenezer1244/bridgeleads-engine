"""Counties that reported zero leads, or crashed, while the county had filings.

Measured on the live portals 2026-12-29 (read-only): Whatcom, Skagit, Grant, Island,
Jefferson and Whitman. Labels, parcel layouts and page wording below are the portals' own;
every name and recording number is invented. Pages are parsed by the real scrapers in real
Chromium; only the HTTP boundary (county pages, the statewide layer, PACS) is substituted.
"""
import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
import requests
from sqlalchemy import update

from src.db.models import DeliveredRecord, Job, Result, ScraperConfig
from src.scrapers.base_scraper import ScrapedRecord
from src.scrapers.doc_types import availability_for, normalize_doc_type
from src.scrapers.enrichment import county_gis
from src.scrapers.preforeclosure import is_cancellation_or_admin
from src.scrapers.reliability import TransientScrapeError
from src.scrapers.templates import eagleweb
from src.scrapers.templates.eagleweb import EagleWebScraper
from src.scrapers.templates.skagit_recording import SkagitRecordingScraper
from src.scrapers.whatcom_wa import WhatcomWAScraper
from src.workers import tasks
from src.workers.tasks_helpers import claim_scope
from tests.test_job_degradations_wiring import make_job  # noqa: F401 -- fixture

# ── Releases are never leads; active notices are ──────────────────────────────


@pytest.mark.parametrize("label", [
    "Rel/lis Pendens", "Part Rel/lis Pe", "Rel Lis Pendens", "Disc Tstee Sale",
    "Notice Of Discon. Of Trustees Sale", "Release-Cancel of Lis Pendens",
    "Release Of Lis-pend", "Partial Release of Lis Pendens", "Discontinuance Trustees Sale",
])
def test_a_release_is_recognised(label):
    assert is_cancellation_or_admin(label)


@pytest.mark.parametrize("label", [
    "Lis Pendens", "Amend Lis Pendens", "Not/trustee Sa", "Am/not/foreclos", "Notice Tr. Sale",
    "Notice/default", "Trustees Sale", "Trustees Sale Commercial", "Trustee Sale - Residential",
    "Notice Of Trustees Sale", "Notice Of Continuance Of Trustees Sale",
    "LAUREL LIS PENDENS", "Lis Pendens PLAT OF RELIANCE",
])
def test_an_active_notice_is_not_taken_for_a_release(label):
    assert not is_cancellation_or_admin(label)


# ── Each county's own labels, and only the types the customer chose ───────────

_LABELS = [
    ("grant", "Not/trustee Sa", "notice_of_trustee_sale"),
    ("grant", "Am/not/foreclos", "foreclosure"),
    ("grant", "Amend Lis Pend", "lis_pendens"),
    ("island", "Notice Of Trustees Sale", "notice_of_trustee_sale"),
    ("island", "Notice of Trustees Sale - Commericial", "notice_of_trustee_sale"),
    ("island", "Notice Of Continuance Of Trustees Sale", "notice_of_trustee_sale"),
    ("jefferson", "Trustees Sale", "notice_of_trustee_sale"),
    ("jefferson", "Trustees Sale Commercial", "notice_of_trustee_sale"),
    ("whitman", "Notice Tr. Sale", "notice_of_trustee_sale"),
    ("whitman", "Notice/default", "notice_of_default"),
]


def _eagle(county, record_type="pre_foreclosure", doc_types=None) -> EagleWebScraper:
    return EagleWebScraper(f"https://{county}.example.gov/recorder/web/", county, "WA",
                           [record_type], record_type=record_type, doc_types=doc_types)


def _results_page(rows, link_cell=0) -> str:
    """An EagleWeb results table. rows = (label, number, summary html). The detail link sits
    in the first cell (Grant) or the second (Island)."""
    out = []
    for label, number, summary in rows:
        first, second = f"{label} {number}", summary
        if link_cell == 0:
            first = f"<a href='/recorder/eagleweb/viewDoc.jsp?node={number}'>{first}</a>"
        else:
            second = f"<a href='/recorder/eagleweb/viewDoc.jsp?node={number}'>{second}</a>"
        out.append(f"<tr><td>{first}</td><td>{second}</td></tr>")
    return ("<html><head><base href='https://portal.example.gov/recorder/eagleweb/'></head><body>"
            f"{len(rows)} items found<table><tr><th>Description</th><th>Summary</th></tr>"
            f"{''.join(out)}</table></body></html>")


def _summary(parcel="") -> str:
    return f"11/04/2026 08:19:50 AM Grantor: DOE JANE Q Grantee: EXAMPLE BANK NA {parcel}"


async def _extract(scraper, html):
    async with scraper:
        await scraper.page.set_content(html)
        return await scraper._extract_page()


@pytest.mark.parametrize("county,label,canonical", _LABELS)
async def test_the_countys_own_label_is_collected_and_follows_the_selection(county, label, canonical):
    page = _results_page([(label, "4600001", _summary())])
    assert len(await _extract(_eagle(county), page)) == 1
    assert len(await _extract(_eagle(county, doc_types=[canonical]), page)) == 1
    others = [t for t in availability_for(county, "wa")["available"] if t != canonical]
    assert await _extract(_eagle(county, doc_types=others), page) == []


def test_the_plural_label_has_a_canonical_type():
    assert normalize_doc_type("Trustees Sale Commercial") == "notice_of_trustee_sale"


async def test_a_release_on_the_page_never_becomes_a_lead():
    rows = [("Rel/lis Pendens", "4600001", _summary()), ("Part Rel/lis Pe", "4600002", _summary()),
            ("Disc Tstee Sale", "4600003", _summary()), ("Lis Pendens", "4600004", _summary())]
    assert [r.enrichment_data["instrument_number"] for r in await _extract(_eagle("grant"), _results_page(rows))] \
        == ["4600004"]


@pytest.mark.parametrize("county", ["benton", "clallam", "kitsap", "thurston", "lewis", "pacific", "spokane"])
def test_no_other_eagleweb_county_gains_a_label(county):
    from src.scrapers.doc_types import _EAGLEWEB_TEMPLATE

    assert availability_for(county, "wa") == _EAGLEWEB_TEMPLATE
    assert _eagle(county)._county_keywords == []


# ── Grant: parcels in the index ───────────────────────────────────────────────

@pytest.mark.parametrize("record_type,label", [("pre_foreclosure", "Not/trustee Sa"), ("probate", "Death Certificate")])
async def test_grant_reads_its_parcel_spellings(record_type, label):
    rows = [(label, f"460000{i}", _summary(f"Parcel: {p}")) for i, p in
            enumerate(["09-9325-947", "12-9796", "11-9671-00", "09-9325...", "31-9392-000 Parcel: 31-9393-000"])]
    got = await _extract(_eagle("grant", record_type), _results_page(rows))
    assert [(r.parcel_id, getattr(r, "_short_parcel", None)) for r in got] == [
        ("099325947", None), (None, "129796"), (None, "11967100"), (None, None), ("319392000", None)]


async def test_two_filings_that_differ_only_by_number_and_short_parcel_are_both_kept():
    """The short parcel is not in the row's fingerprint yet; the recording number is."""
    page = _results_page([("Not/trustee Sa", "4600001", _summary("Parcel: 12-9796")),
                          ("Not/trustee Sa", "4600002", _summary("Parcel: 12-9797"))])
    async with _eagle("grant") as s:
        await s.page.set_content(page)
        kept = []
        assert s.dedupe_extend(await s._extract_page(), set(), kept) == 2
    assert [r._short_parcel for r in kept] == ["129796", "129797"]


async def test_another_countys_index_is_not_read_with_grants_format():
    got = await _extract(_eagle("kitsap", "probate"),
                         _results_page([("Death Certificate", "4600001", _summary("Parcel: 09-9325-947"))]))
    assert got[0].parcel_id is None


class _Resp:
    def __init__(self, body=None, status=200, text=""):
        self._body, self.status_code, self.text = body, status, text

    def json(self):
        return self._body


def _layer(ids, **extra):
    """The statewide layer holding `ids`, answering the LIKE prefixes it is asked for."""
    import re

    def get(url, params=None, **kw):
        assert "FIPS_NR='025'" in params["where"]
        asked = re.findall(r"LIKE '(\d+)%'", params["where"])
        return _Resp({"features": [{"attributes": {"ORIG_PARCEL_ID": i}} for i in ids
                                   if any(i.startswith(a) for a in asked)], **extra})
    return get


def _short(*parcels):
    out = []
    for p in parcels:
        r = ScrapedRecord()
        r._short_parcel = p
        out.append(r)
    return out


async def test_a_short_grant_parcel_is_completed_only_when_it_names_one_property(monkeypatch):
    monkeypatch.setattr(county_gis, "safe_get", _layer(["129796000", "159980000", "159980001"]))
    s = _eagle("grant")
    s.scrape_warnings = []
    one, several, none = records = _short("129796", "159980", "999999")
    await s._complete_short_grant_parcels(records)
    assert (one.parcel_id, several.parcel_id, none.parcel_id) == ("129796000", None, None)
    assert len(s.scrape_warnings) == 1 and s.scrape_warnings[0].startswith("2 Grant County filing(s)")


@pytest.mark.parametrize("answer", ["timeout", "capped", "http"])
async def test_an_unreachable_layer_fails_the_grant_run_instead_of_dropping_the_parcel(monkeypatch, answer):
    def get(url, params=None, **kw):
        if answer == "timeout":
            raise requests.Timeout()
        if answer == "http":
            return _Resp(status=503)
        return _layer(["129796000"], exceededTransferLimit=True)(url, params)

    monkeypatch.setattr(county_gis, "safe_get", get)
    s = _eagle("grant")
    s.scrape_warnings = []
    with pytest.raises(TransientScrapeError):
        await s._complete_short_grant_parcels(_short("129796"))


# ── Detail pages: Island prints the parcel only there, Grant sometimes ────────

async def _with_details(scraper, monkeypatch, rows, details, link_cell):
    calls = []

    def get(href, **kw):
        number = href.split("node=")[1]
        calls.append(number)
        page = details[number]
        if isinstance(page, Exception):
            raise page
        return _Resp(text=page)

    monkeypatch.setattr(eagleweb, "safe_get", get)
    async with scraper:
        await scraper.page.set_content(_results_page(rows, link_cell))
        return await scraper._extract_all_pages(), calls


@pytest.mark.parametrize("record_type,label", [("pre_foreclosure", "Lis Pendens"), ("probate", "Certificate Of Death")])
async def test_island_reads_its_lettered_parcel_off_the_detail_page(monkeypatch, record_type, label):
    rows = [(label, "4600001", _summary()), (label, "4600002", _summary()), (label, "4600003", _summary())]
    details = {"4600001": "Range: 1e Parcel: R19999-123-4560 PTN LOT 2", "4600002": "Recording Date <b>Parcel:</b> none",
               "4600003": "Lot 1 Parcel: S9999-00-00001-0 </span> Parcel: </span>"}
    got, _ = await _with_details(_eagle("island", record_type), monkeypatch, rows, details, link_cell=1)
    assert [r.parcel_id for r in got] == ["R19999-123-4560", None, "S9999-00-00001-0"]


async def test_grant_falls_back_to_the_detail_page(monkeypatch):
    got, calls = await _with_details(
        _eagle("grant"), monkeypatch,
        [("Not/trustee Sa", "4600001", _summary()), ("Lis Pendens", "4600002", _summary("Parcel: 12-9796"))],
        {"4600001": "Parcel: 03-9283 Parcel: 03-9288"}, link_cell=0)
    assert [r._short_parcel for r in got] == ["039283", "129796"]
    assert calls == ["4600001"]  # the short one waits for the statewide layer, not a page


@pytest.mark.parametrize("answer", [requests.Timeout(), "<html>Please log in to continue</html>"],
                         ids=["timeout", "login page"])
async def test_a_detail_page_that_is_never_read_fails_the_run(monkeypatch, answer):
    with pytest.raises(TransientScrapeError, match="1 of 1 detail pages"):
        await _with_details(_eagle("island"), monkeypatch, [("Lis Pendens", "4600001", _summary())],
                            {"4600001": answer}, link_cell=1)


# ── Island trustee-sale notices: the recorded document names the parcel ───────

def _pdf(text: str) -> bytes:
    """A one-page PDF with a text layer."""
    from io import BytesIO

    from pypdf import PdfWriter
    from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject

    w = PdfWriter()
    page = w.add_blank_page(612, 792)
    font = w._add_object(DictionaryObject({
        NameObject("/Type"): NameObject("/Font"), NameObject("/Subtype"): NameObject("/Type1"),
        NameObject("/BaseFont"): NameObject("/Helvetica")}))
    page[NameObject("/Resources")] = DictionaryObject(
        {NameObject("/Font"): DictionaryObject({NameObject("/F1"): font})})
    stream = DecodedStreamObject()
    lines = [text[i:i + 80] for i in range(0, len(text), 80)]
    stream.set_data(("BT /F1 9 Tf 40 750 Td " + " ".join(f"({ln}) Tj 0 -12 Td" for ln in lines) + " ET").encode())
    page[NameObject("/Contents")] = w._add_object(stream)
    buf = BytesIO()
    w.write(buf)
    return buf.getvalue()


_NOTICE = "NOTICE OF TRUSTEE'S SALE " + "The undersigned trustee will sell at public auction. " * 6


async def test_island_takes_a_notices_parcel_only_when_it_names_exactly_one(monkeypatch):
    docs = {
        "one": _pdf("Parcel Number(s): 750001/S9998-00-00012-0 ".ljust(80) + _NOTICE),
        "two": _pdf("Parcel Number(s): 1,S9997-00-00020-0,2,S9997-00-00022-0 ".ljust(80) + _NOTICE),
        "none": _pdf(_NOTICE),
        "scan": _pdf(""),
    }
    s = _eagle("island")
    s.base_url = "https://portal.example.gov/recorder/web/"
    s.scrape_warnings = []

    async def fetch(url):
        return docs[url.rsplit("/", 1)[-1].split(".pdf")[0]]

    async def no_wait():
        return None

    monkeypatch.setattr(s, "_fetch_document", fetch)
    monkeypatch.setattr(s, "polite_delay", no_wait)
    records = []
    for name in docs:
        r = ScrapedRecord()
        r._document_href = ("https://portal.example.gov/recorder/eagleweb/viewAttachment.jsp"
                            f"?docName={name}&id=DOC1.A0&parent=DOC1")
        records.append(r)
    await s._fill_parcels_from_recorded_documents(records)
    assert [r.parcel_id for r in records] == ["S9998-00-00012-0", None, None, None]
    assert s.scrape_warnings and s.scrape_warnings[0].startswith("3 Island County foreclosure filing(s)")


# ── A window with no filing at all is a zero, not a crash ─────────────────────

async def test_an_empty_weekend_is_a_real_zero():
    page = ("<html><body>Recent Searches Search 1: *0 results<p>You searched for: RecDateID &gt;= Sat Oct 31 "
            "00:00:00 PDT 2026 and &lt;= Sun Nov 01 00:00:00 PDT 2026</p><p>No results found</p></body></html>")
    s = _eagle("whitman")
    assert await _extract(s, page) == [] and s._page_rows_seen == 0


async def test_the_words_alone_are_not_an_answer():
    with pytest.raises(RuntimeError, match="results table missing"):
        await _extract(_eagle("whitman"), "<html><body>Site map: No results found</body></html>")


# ── Whatcom ───────────────────────────────────────────────────────────────────

_APN = "4001234567890000"


def _card(label, apn, refs=""):
    return (f"<div class='search-result'>2026-1200001 Date Recorded: 12/02/2026 GRANTOR: DOE JANE Q "
            f"GRANTEE: EXAMPLE BANK NA Doc Type: {label}{refs} {apn}</div>")


async def _whatcom(cards, doc_types=None, record_type="pre_foreclosure"):
    async with WhatcomWAScraper(record_type, doc_types=doc_types) as s:
        await s.page.set_content("<html><body>" + "".join(cards) + "</body></html>")
        return (await s._extract_page())[0]


@pytest.mark.parametrize("apn", [f"APN# {_APN}", f"APN# Assessor Parcel # {_APN}"])
async def test_whatcom_reads_both_parcel_layouts(apn):
    got = await _whatcom([_card("Trustee Sale - Residential", apn)])
    assert [(r.parcel_id, r.doc_type) for r in got] == [(_APN, "Trustee Sale - Residential")]


async def test_whatcom_labels_references_and_selection():
    apn = f"APN# Assessor Parcel # {_APN}"
    cards = [_card(label, apn, " References: 2026-0100001") for label in (
        "Amended Trustee Sale", "Trustee Sale - Commercial", "Amended Lis Pendens",
        "Discontinuance of Trustee Sale", "Release-Cancel of Lis Pendens", "Partial Release of Lis Pendens")]
    active = ["Amended Trustee Sale", "Trustee Sale - Commercial", "Amended Lis Pendens"]
    assert [r.doc_type for r in await _whatcom(cards)] == active
    assert [r.doc_type for r in await _whatcom(cards, ["notice_of_trustee_sale"])] == active[:2]
    assert [r.doc_type for r in await _whatcom(cards, ["lis_pendens"])] == active[2:]


async def test_whatcom_fails_loud_when_no_printed_parcel_can_be_read():
    with pytest.raises(RuntimeError, match="cannot read"):
        await _whatcom([_card("Lis Pendens", f"APN# New Layout: {_APN}")])


async def test_whatcom_says_so_when_one_printed_parcel_cannot_be_read():
    async with WhatcomWAScraper("pre_foreclosure") as s:
        await s.page.set_content("<html><body>" + _card("Lis Pendens", f"APN# {_APN}")
                                 + _card("Lis Pendens", f"APN# New Layout: {_APN}") + "</body></html>")
        got = (await s._extract_page())[0]
    assert len(got) == 1 and len(s.scrape_warnings) == 1


async def test_whatcom_fails_when_a_search_window_cannot_be_read(monkeypatch):
    """The window was skipped, so a timeout on a one-window run reported 0 leads."""
    from playwright.async_api import TimeoutError as PlaywrightTimeout

    async def done(*_a, **_k):
        return None

    async def timeout(*_a, **_k):
        raise PlaywrightTimeout("Timeout 30000ms exceeded")

    s = WhatcomWAScraper("pre_foreclosure")
    monkeypatch.setattr(s, "navigate", done)
    monkeypatch.setattr(s, "_accept_disclaimer", done)
    monkeypatch.setattr(s, "_search_chunk_all_pages", timeout)
    with pytest.raises(TransientScrapeError):
        await s.scrape("12/01/2026", "12/12/2026")


async def test_whatcom_page_without_any_parcel_is_not_an_error():
    assert await _whatcom([_card("Lis Pendens", "")]) == []


# ── Skagit ────────────────────────────────────────────────────────────────────

def _skagit(record_type="pre_foreclosure", doc_types=None):
    return SkagitRecordingScraper("https://classic.skagitcountywa.gov/search/Recording/", "skagit", "WA",
                                  [record_type], record_type=record_type, doc_types=doc_types)


# The county prints the map number under the parcel; glued on, no address was ever found.
@pytest.mark.parametrize("cell", ["P999914", "P999914<br>9999-009-009-0099", "P999914<br>999999-9-009-0099"])
async def test_skagit_reads_a_search_with_exactly_one_result(cell):
    cells = ["", "", "", "20261200000112/2/2026NOTICE OF DEFAULT", "DOE JANE Q", "EXAMPLE BANK NA", "", "",
             "LOT 1", cell]
    html = ("<table><tr>" + "".join(f"<th>{h}</th>" for h in ["", "", "", "File", "Grantor", "Grantee", "Filer",
                                                             "Comment", "Legal", "Parcel"])
            + "</tr><tr>" + "".join(f"<td>{c}</td>" for c in cells) + "</tr></table>")
    async with _skagit() as s:
        await s.page.set_content(f"<html><body>{html}</body></html>")
        got = await s._extract_page()
    assert [(r.parcel_id, r.date_recorded, r.doc_type) for r in got] == [("P999914", "12/2/2026", "NOTICE OF DEFAULT")]


def test_skagit_searches_the_amended_types_under_the_type_the_customer_chose():
    assert _skagit(doc_types=["notice_of_trustee_sale"])._server_label_override == [
        "Notice Of Trustees Sale", "Amended Notice Trustees Sale"]
    assert _skagit(doc_types=["lis_pendens"])._server_label_override == ["Lis Pendens", "Amend Lis Pendens"]
    every = [t for ts in availability_for("skagit", "wa")["tokens"].values() for t in ([ts] if isinstance(ts, str) else ts)]
    assert sorted(every) == sorted(SkagitRecordingScraper._SERVER_DOC_TYPES["pre_foreclosure"])
    assert "Decree Of Dissolution Of Marri" in SkagitRecordingScraper._SERVER_DOC_TYPES["divorce"]


@pytest.mark.parametrize("record_type,label", [
    ("pre_foreclosure", "Amended Notice Trustees Sale"), ("pre_foreclosure", "Amend Lis Pendens"),
    ("divorce", "Decree Of Dissolution Of Marri")])
def test_skagit_keeps_the_added_types(record_type, label):
    r = ScrapedRecord()
    r.doc_type, r.party_name, r.heirs = label, "DOE JANE Q", "EXAMPLE BANK NA"
    assert _skagit(record_type)._filter_by_type([r]) == [r]


# ── Address lookups in the new formats ────────────────────────────────────────

def test_the_statewide_layer_is_asked_for_islands_dashed_ids(monkeypatch):
    held = {"R19999-123-4560": "1 FIR LN", "S9999-00-00001-0": "2 ELM ST"}

    def get(url, params=None, **kw):
        return _Resp({"features": [{"attributes": {"ORIG_PARCEL_ID": k, "SITUS_ADDRESS": v}}
                                   for k, v in held.items() if f"'{k}'" in params["where"]]})

    monkeypatch.setattr(county_gis, "safe_get", get)
    out = county_gis._batch_query_wa_statewide(list(held), "island")
    assert {k: v["property_address"] for k, v in out.items()} == held


# ── A filing already delivered without a parcel is not delivered or billed again ──

async def _config(db, user, county="island", record_type="probate"):
    cfg = ScraperConfig(id=str(uuid.uuid4()), user_id=user.id, name="gain parcel", county=county, state="WA",
                        record_type=record_type, fields=["party_name"], enrichment=[],
                        schedule={"frequency": "manual"}, deliver={"format": "csv", "emails": []})
    db.add(cfg)
    await db.commit()
    return cfg


async def _delivered(db, user, cfg, *, instrument, h, parcel=None, claim=True, duplicate=False):
    jid, rid = str(uuid.uuid4()), str(uuid.uuid4())
    db.add(Job(id=jid, user_id=user.id, scraper_config_id=cfg.id, status="done", trigger="manual",
               record_count=1, billed_count=1, created_at=datetime.now(UTC) - timedelta(days=9)))
    await db.commit()
    db.add(Result(id=rid, user_id=user.id, job_id=jid, party_name="DOE JANE Q", parcel_id=parcel, dedup_hash=h,
                  property_address="1 FIR LN", is_duplicate=duplicate, doc_type="Certificate Of Death",
                  enrichment_data={"instrument_number": instrument}, skip_trace_status="not_attempted"))
    await db.commit()
    if claim:
        db.add(DeliveredRecord(id=str(uuid.uuid4()), user_id=user.id, dedup_hash=h, first_result_id=rid,
                               first_job_id=jid, parcel_id=parcel, property_address=None,
                               record_type=cfg.record_type))
        await db.commit()


def _known(user_id, **kw):
    from src.db.session import system_sync_session
    from src.workers.tasks_helpers.claim_scope import parcelless_claims_by_filing

    args = {"county": "Island", "state": "WA", "record_type": "probate", **kw}
    with system_sync_session() as s:
        return parcelless_claims_by_filing(s, user_id=str(user_id), **args)


async def test_only_the_same_delivered_filing_keeps_its_old_claim(db, business_user):
    cfg = await _config(db, business_user)
    await _delivered(db, business_user, cfg, instrument="4600001", h="a" * 64)
    await _delivered(db, business_user, cfg, instrument="4600002", h="b" * 64, claim=False)  # released: never delivered
    await _delivered(db, business_user, cfg, instrument="4600003", h="c" * 64, parcel="R19999-123-4560")
    wanted = ["4600001", "4600002", "4600003", "4600009", None]
    ask = lambda **kw: asyncio.to_thread(_known, kw.pop("user", business_user.id), instruments=wanted, **kw)  # noqa: E731
    assert await ask() == {"4600001": "a" * 64}
    assert await ask(record_type="pre_foreclosure") == {}
    assert await ask(county="grant") == {}
    assert await ask(county="benton") == {}
    assert await ask(user=uuid.uuid4()) == {}
    # A legacy claim ('*') blocks every type, but only its own county and type's filing.
    old = await _config(db, business_user, county="benton")
    await _delivered(db, business_user, old, instrument="4600009", h="f" * 64)
    await db.execute(update(DeliveredRecord).where(DeliveredRecord.dedup_hash.in_(["a" * 64, "f" * 64]))
                     .values(record_type="*"))
    await db.commit()
    assert await ask() == {"4600001": "a" * 64}
    assert await ask(record_type="pre_foreclosure") == {}


def test_a_rerun_that_now_has_the_parcel_is_not_billed_again(make_job, monkeypatch):  # noqa: F811
    """The whole job twice. First run: a filing with no parcel, delivered on its mailing
    address. Second run: the same filing now with its parcel, and one new filing."""
    from sqlalchemy import text

    from src.db.session import SyncSessionLocal

    first = make_job()
    with SyncSessionLocal() as s:
        county = s.execute(text("SELECT c.county FROM scraper_configs c JOIN jobs j ON j.scraper_config_id = c.id "
                                "WHERE j.id = :j"), {"j": first}).scalar_one()
    monkeypatch.setattr(claim_scope, "PARCEL_GAINED_COUNTIES", frozenset({county}))

    def filing(instrument, name, parcel=None, address=None):
        return ScrapedRecord(date_recorded="11/04/2026", party_name=name, doc_type="Certificate Of Death",
                             parcel_id=parcel, property_address=address, mailing_address="9 Pine Rd, Langley, WA 98260",
                             raw_html_hash=uuid.uuid4().hex, enrichment_data={"instrument_number": instrument})

    def run(job_id, records):
        async def portal(*_a, **_k):
            return records
        monkeypatch.setattr(tasks, "_run_scraper", portal)
        tasks.run_scrape_job.apply(args=[job_id])
        with SyncSessionLocal() as s:
            job = s.execute(text("SELECT status, billed_count FROM jobs WHERE id = :j"), {"j": job_id}).one()
            rows = s.execute(text("SELECT enrichment_data->>'instrument_number', is_duplicate, duplicate_reason, "
                                  "duplicate_source_job_id::text FROM results WHERE job_id = :j ORDER BY 1"),
                             {"j": job_id}).all()
        return tuple(job), [tuple(r) for r in rows]

    assert run(first, [filing("4600001", "DOE JANE Q")]) == (("done", 1), [("4600001", False, None, None)])
    job, rows = run(make_job.again(first), [
        filing("4600001", "DOE JANE Q", "S9999-00-00001-0", "1 Fir Ln, Langley, WA 98260"),
        filing("4600002", "DOE JANE Q", "S9999-00-00002-0", "2 Fir Ln, Langley, WA 98260"),  # same name and date
    ])
    assert job == ("done", 1)
    assert rows == [("4600001", True, "prior_run", first), ("4600002", False, None, None)]
