"""Benton's cover-sheet parcel fill: what happens to a row whose document cannot be used.

The read itself (a real recorded image's cover sheet) is covered by
tests/test_recording_cover_sheet.py; these cover the paths decided before any document
is fetched, and how each outcome gates the owner-name fallback.
"""
from types import SimpleNamespace

import pytest

from src.scrapers.base_scraper import ScrapedRecord
from src.scrapers.reliability import ScraperExecutionError, TransientScrapeError
from src.scrapers.templates import eagleweb
from src.scrapers.templates.eagleweb import EagleWebScraper
from src.workers.tasks_helpers.enrich import name_lookup_eligible

_BENTON = "https://erecording.co.benton.wa.us/recorder/web/"


def _scraper(record_type="death_certificate"):
    return EagleWebScraper(_BENTON, "benton", "wa", [record_type], record_type=record_type)


def _row(href=None, parcel=None):
    r = ScrapedRecord()
    r.party_name, r.parcel_id = "DOE, JANE", parcel
    r._document_href = href
    return r


async def test_a_row_without_a_document_link_is_saved_unreadable():
    """No link is the document, not the transport: re-running would meet it again (Codex P2)."""
    row = _row()
    await _scraper()._fill_parcels_from_cover_sheets([row])
    assert row.parcel_id is None
    assert row.enrichment_data["recording_apn_lookup"] == "unreadable"


async def test_a_link_to_another_host_is_never_fetched():
    href = "https://evil.example/recorder/eagleweb/viewAttachment.jsp?docName=2026_028641&id=DOC1.A0&parent=DOC1"
    row = _row(href)
    await _scraper()._fill_parcels_from_cover_sheets([row])
    assert row.enrichment_data["recording_apn_lookup"] == "unreadable"


async def test_too_many_rows_is_a_permanent_error_not_a_retry(monkeypatch):
    """Retrying the same window cannot shrink it (Codex P2)."""
    monkeypatch.setattr(eagleweb, "_RECORDED_DOCUMENT_CAP", 1)
    with pytest.raises(ScraperExecutionError, match="run a shorter date range") as err:
        await _scraper()._fill_parcels_from_cover_sheets([_row(), _row()])
    assert not isinstance(err.value, TransientScrapeError)


async def test_rows_that_already_have_a_parcel_are_not_read():
    row = _row(parcel="101892030007001")
    await _scraper()._fill_parcels_from_cover_sheets([row])
    assert "recording_apn_lookup" not in row.enrichment_data


def test_only_probate_and_death_certificates_use_the_cover_sheet():
    assert eagleweb._COVER_SHEET_PARCEL_TYPES == {"probate", "death_certificate"}


@pytest.mark.parametrize("outcome, eligible", [
    ("none", True), ("found", False), ("unreadable", False), ("ambiguous", False)])
def test_only_a_recording_naming_no_parcel_may_be_looked_up_by_name(outcome, eligible):
    """Codex P1: an unreadable or ambiguous cover sheet must not get some other
    property attached through the owner-name search."""
    res = SimpleNamespace(party_name="DOE, JANE", property_address=None,
                          enrichment_data={"recording_apn_lookup": outcome})
    assert name_lookup_eligible(res) is eligible


def test_attachment_links_benton_names_otherwise_are_read():
    """2026-021430's attachment is named "Deed" (live 2026-11-17)."""
    from src.scrapers.templates.eagleweb import _recorded_document_url

    host = "erecording.co.benton.wa.us"
    base = f"https://{host}/recorder/eagleweb/viewAttachment.jsp?"
    assert _recorded_document_url(host, base + "docName=Deed&id=DOC1824S5607.A0&parent=DOC1824S5607") == (
        f"https://{host}/recorder/eagleweb/downloads/Deed.pdf?id=DOC1824S5607.A0&parent=DOC1824S5607")
    # Only the first attachment is the recording (".A1" may be a supplemental PDF).
    assert _recorded_document_url(host, base + "docName=2026_024579&id=DOC1823S2554.A1&parent=DOC1823S2554") is None
    # Another host, or characters that could change the URL, are never fetched.
    assert _recorded_document_url(host, base.replace(host, "evil.example") + "docName=Deed&id=DOC1.A0&parent=DOC1") is None
    assert _recorded_document_url(host, base + "docName=../x&id=DOC1.A0&parent=DOC1") is None
    assert _recorded_document_url(host, base + "docName=Deed&id=DOC1.A0%26x%3D1&parent=DOC1") is None
    assert _recorded_document_url(host, None) is None


def test_a_malformed_attachment_link_is_rejected_not_raised():
    from src.scrapers.templates.eagleweb import _recorded_document_url

    assert _recorded_document_url("erecording.co.benton.wa.us", "https://[bad/recorder?docName=Deed&id=DOC1.A0&parent=DOC1") is None


def test_prefix_results_need_a_complete_grid_and_one_match():
    """The real Benton results page for one parcel ("1 - 1 of 1"), searched by prefix."""
    from pathlib import Path

    from src.scrapers.enrichment.pacs_parcel import parse_prefix_results

    page = (Path(__file__).parent / "fixtures" / "benton_pacs_results_131073011125003.html").read_text(encoding="utf-8")
    assert parse_prefix_results(page, "1310730111") == ("found", "131073011125003")
    assert parse_prefix_results(page, "1310730112")[0] == "parcel_not_found"   # the row does not start with it
    # More rows than the page shows: never "found", however few match.
    more = page.replace("1 - 1 of 1", "1 - 1 of 25")
    assert parse_prefix_results(more, "1310730111")[0] == "ambiguous"
    assert parse_prefix_results("<html>None found</html>", "131083000001")[0] == "parcel_not_found"
    # A malformed id cell is never turned into a parcel (Codex).
    bad = page.replace(">131073011125003<", ">131073011X125003<")
    assert bad != page and parse_prefix_results(bad, "1310730111")[0] == "unparsed"


# ── an index row that names several parcels ─────────────────────────────────

# The legal text of 2026-024216 as Benton's index prints it: a lis pendens over several parcels.
_SEVERAL = ("Rec: 08/14/2026 Lot GOVT 5 Section: 2 Township: 8 Range: 24  Parcel: 1028...,  Section: 28 "
            "Township: 9 Range: 24  Parcel: 128944000005000 ,  Section: 27 Township: 9 Range: 24  Parcel:  ")


async def _read_index(summary: str, record_type: str):
    async def evaluate(_js):
        return {"results": [{"desc": "Lis Pendens 2026-024216", "summary": summary + " Grantor: DOE, JANE",
                             "summaryHtml": "", "detailHref": "", "parcel": "", "attachHref": ""}],
                "shown": 1, "signature": "x"}

    scraper = _scraper(record_type)
    scraper.page = SimpleNamespace(evaluate=evaluate, url=_BENTON)
    [row] = await scraper._extract_page()
    return scraper, row


@pytest.mark.parametrize("text, named", [
    (_SEVERAL, ["128944000005000", "1028"]),
    ("Lot 1 Parcel: 121804010269001 , Lot 4 Parcel: 121804000020004", ["121804010269001", "121804000020004"]),
    # One parcel printed twice, once cut short, and a second lot with a blank parcel.
    ("Parcel: 1209810..., Lot 8 Parcel: , Parcel: 120981020003007", ["120981020003007"]),
    ("Lot 14 Parcel:  , Lot 15 Parcel: 1018920...", ["1018920"]), ("no parcel here", [])])
def test_the_parcels_an_index_row_names(text, named):
    assert eagleweb._index_parcels(text) == named


async def test_a_foreclosure_over_several_parcels_is_never_pinned_to_the_first(monkeypatch):
    """Row 59e7de86, 2026-10: one of six parcels was taken as the property."""
    scraper, row = await _read_index(_SEVERAL, "pre_foreclosure")
    assert row.parcel_id is None
    _, one = await _read_index(_SEVERAL.replace("1028...", ""), "pre_foreclosure")
    assert one.parcel_id == "128944000005000"          # a single named parcel is still taken

    # The document itself may settle it, but only by naming one of the index's parcels.
    row._document_href = (_BENTON.replace("/web/", "/eagleweb/")
                          + "viewAttachment.jsp?docName=2026_024216&id=DOC1.A0&parent=DOC1")
    from src.scrapers.sources import nts_benton_recorder, nts_pdf

    async def fetch(_url):
        return b"%PDF"

    monkeypatch.setattr(scraper, "_fetch_document", fetch)
    monkeypatch.setattr(eagleweb, "_pdf_page_count", lambda _d: 1)
    monkeypatch.setattr(nts_pdf, "extract_pdf_text", lambda _d, max_pages=None: "x" * 5000)
    for parcel, taken in (("131073011125003", None), ("128944000005000", "128944000005000")):
        row.parcel_id = None
        monkeypatch.setattr(nts_benton_recorder, "parse_recorded_nts", lambda _t, p=parcel: {
            "parcels": [p], "multi_property": False, "property_address": None})
        scraper.scrape_warnings = []
        await scraper._fill_parcels_from_recorded_documents([row])
        assert row.parcel_id == taken
        assert bool(scraper.scrape_warnings) is (taken is None)   # a filing left out is said


async def test_a_death_certificate_over_several_parcels_goes_to_review():
    scraper, row = _scraper(), _row()
    row._index_parcels = ["128944000005000", "1028"]
    await scraper._fill_parcels_from_cover_sheets([row])
    ed = row.enrichment_data
    assert row.parcel_id is None and ed["recording_apn_lookup"] == "ambiguous"
    assert ed["apn_candidates"] == ["128944000005000"] and not name_lookup_eligible(row)
