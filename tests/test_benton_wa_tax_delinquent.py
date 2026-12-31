"""Benton tax foreclosure: the Treasurer's listing joined with each parcel's live account.

Fixtures are the real pages, captured 2026-11-12: the Treasurer's Foreclosure and
Distraint page, its 2026 listing PDF (3 parcels, sale 11/16 + 11/19 on GovEase),
and the county PACS page of each listed parcel. benton_pacs_detail_58808.html is a
real paid-up account (statements at $0.00). Account pages are read by the shared
pacs_tax parser (Asotin), the same reader every PACS county uses.
"""
import gzip
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from src.scrapers.benton_wa_tax_delinquent import (
    SOURCE,
    build_records,
    find_listing_urls,
    parse_listing,
    sale_is_over,
)
from src.scrapers.enrichment import pacs_tax
from src.scrapers.enrichment.pacs_parcel import normalize_pacs_parcel
from src.scrapers.enrichment.pacs_tax import TaxAnswer, parse_tax
from src.scrapers.sources.nts_pdf import extract_pdf_text
from src.workers.tasks_helpers.dedup import _extract_tax_fields, validate_tax_delinquent_records

_DIR = Path(__file__).parent / "fixtures" / "benton_tax"
_PARCELS = ("102892110004002", "110982020264019", "131994020005038")


def _listing_text() -> str:
    return extract_pdf_text((_DIR / "foreclosure_listing_2026.pdf").read_bytes())


def _answers() -> dict:
    return {
        p: parse_tax(gzip.decompress((_DIR / f"pacs_{p}.html.gz").read_bytes()).decode("utf-8"),
                            normalize_pacs_parcel(p))
        for p in _PARCELS
    }


def test_listing_parses_and_reconciles_with_its_own_header():
    listing = parse_listing(_listing_text())
    assert [p.parcel for p in listing.parcels] == list(_PARCELS)
    assert [p.minimum_bid for p in listing.parcels] == [Decimal("11292.00"), Decimal("11612.00"), Decimal("17214.00")]
    assert listing.total == Decimal("40118.00")
    assert listing.sale_dates == ["11/16/2026", "11/19/2026"]
    assert listing.sale_venue == "www.govease.com"
    assert listing.valid_through == "11/13/2026"


def test_a_listing_that_does_not_add_up_is_refused():
    text = _listing_text().replace("3 PARCELS IN TAX FORECLOSURE", "4 PARCELS IN TAX FORECLOSURE")
    with pytest.raises(ValueError, match="lists 4 parcels but 3 rows parsed"):
        parse_listing(text)


def test_the_listing_link_resolves_against_the_site_root():
    html = gzip.decompress((_DIR / "treasurer_page.html.gz").read_bytes()).decode("utf-8")
    (url,) = find_listing_urls(html)
    assert url.startswith("https://www.bentoncountywa.gov/Documents/Government/Elected%20Officials/"
                          "Treasurer/Foreclosure%20and%20Distraint/Current%20Listings/2026%20Web%20Posting")
    assert "Notice%20of%20Sale" not in url


def test_a_page_whose_listing_link_moved_fails_loud_rather_than_reading_as_empty():
    html = gzip.decompress((_DIR / "treasurer_page.html.gz").read_bytes()).decode("utf-8")
    with pytest.raises(RuntimeError, match="links no current foreclosure listing"):
        find_listing_urls(html.replace("Current Listings/", "Archive/"))


def _page(parcel: str) -> str:
    return gzip.decompress((_DIR / f"pacs_{parcel}.html.gz").read_bytes()).decode("utf-8")


def _build_one(parcel: str, answer) -> dict:
    records, skipped = build_records(parse_listing(_listing_text()), {**_answers(), parcel: answer}, "u")
    return skipped


def test_a_statement_table_with_unrecognised_rows_is_unread_not_paid():
    """Codex: changed row markup must not read as a paid account."""
    html = _page("102892110004002").replace('class="rowEnd"', 'class="row"')
    answer = parse_tax(html, normalize_pacs_parcel("102892110004002"))
    assert answer.statements == []
    assert _build_one("102892110004002", answer)["unresolved"] == 1


def test_a_page_without_an_owner_block_is_unread_not_a_mismatch():
    html = _page("102892110004002").replace("<td>Name:</td>", "<td>Holder:</td>")
    answer = parse_tax(html, normalize_pacs_parcel("102892110004002"))
    assert answer.owner_name is None
    assert _build_one("102892110004002", answer)["unresolved"] == 1


def test_account_page_gives_statements_owner_and_mailing():
    a = _answers()["102892110004002"]
    assert a.outcome == pacs_tax.FOUND and a.as_of.isoformat() == "2026-11-12"
    assert {(s.year, s.amount_due) for s in a.statements} == {
        (2026, Decimal("2319.94")), (2025, Decimal("2664.67")),
        (2024, Decimal("2584.41")), (2023, Decimal("5031.34"))}
    assert a.owner_name == "NELSON SHIRLEY L"
    assert a.mailing_address == "2405 W KENNEWICK AVE, KENNEWICK, WA 99336"


def test_a_page_for_another_parcel_is_never_used():
    html = _page("102892110004002")
    assert parse_tax(html, normalize_pacs_parcel("110982020264019")).outcome == pacs_tax.PARCEL_MISMATCH


def test_records_carry_past_due_debt_oldest_year_and_the_sale():
    records, skipped = build_records(parse_listing(_listing_text()), _answers(), "https://x/listing.pdf")
    assert skipped == {"paid_or_redeemed": 0, "owner_not_verified": 0, "unresolved": 0}
    by_parcel = {r.parcel_id: r for r in records}
    r = by_parcel["102892110004002"]
    assert r.party_name == "NELSON SHIRLEY L"
    assert r.mailing_address == "2405 W KENNEWICK AVE, KENNEWICK, WA 99336"
    e = r.enrichment_data
    # Past due per RCW 84.56.020 (pacs_tax, as every PACS county): 2023-2026 on 11/12/2026.
    assert e["delinquent_amount"] == "12600.36"
    assert e["bill_year"] == 2023 and e["delinquent_years"] == [2023, 2024, 2025, 2026]
    assert e["as_of_date"] == "11/12/2026"
    assert e["foreclosure_minimum_bid"] == "11292.00"
    assert e["foreclosure_sale_dates"] == ["11/16/2026", "11/19/2026"]
    assert by_parcel["131994020005038"].party_name == "HELGESON GERALD J & VICKIE L"


def test_a_paid_or_redeemed_account_is_not_a_lead():
    paid_html = (Path(__file__).parent / "fixtures" / "benton_pacs_detail_58808.html").read_text(encoding="utf-8")
    paid = parse_tax(paid_html, normalize_pacs_parcel("131073011125003"))
    assert paid.outcome == pacs_tax.FOUND and paid.statements and not paid.past_due
    assert _build_one("102892110004002", paid)["paid_or_redeemed"] == 1


def test_an_owner_the_listing_does_not_name_is_never_delivered():
    """Sold or transferred since the listing: the live owner is not the taxpayer printed."""
    a = _answers()["110982020264019"]
    moved = TaxAnswer(pacs_tax.FOUND, as_of=a.as_of, statements=a.statements,
                      owner_name="A DIFFERENT OWNER", property_address=a.property_address,
                      mailing_address=a.mailing_address)
    assert _build_one("110982020264019", moved)["owner_not_verified"] == 1


def test_records_pass_the_tax_invariant_once_the_source_is_trusted():
    records, _ = build_records(parse_listing(_listing_text()), _answers(), "u")
    validate_tax_delinquent_records(records, "tax_delinquent")  # raises on an untrusted source
    assert all(_extract_tax_fields(r.enrichment_data, "tax_delinquent")[1] is not None for r in records)
    assert {r.enrichment_data["source"] for r in records} == {SOURCE}


def test_separate_co_owner_cells_still_verify_against_the_listed_taxpayer():
    """pacs_tax joins two owner cells as 'A & B'; the listing prints only A."""
    a = _answers()["102892110004002"]
    co = TaxAnswer(pacs_tax.FOUND, as_of=a.as_of, statements=a.statements,
                   owner_name="NELSON SHIRLEY L & DOE JOHN Q", property_address=a.property_address,
                   mailing_address=a.mailing_address)
    records, skipped = build_records(parse_listing(_listing_text()), {**_answers(), "102892110004002": co}, "u")
    assert skipped["owner_not_verified"] == 0
    assert {r.parcel_id: r.party_name for r in records}["102892110004002"] == "NELSON SHIRLEY L"


# --- after the sale the Treasurer replaces the listing with its results (live 2026-12-26)

_RESULTS = """2026 FORECLOSURE SALE RESULTS
CAUSE NO. 26-2-00000-03
FORECLOSURE SALE WAS HELD NOVEMBER 16, 2026
PARCEL NO. PREVIOUS OWNER(S) CURRENT OWNER(S) SITUS ADDRESS
100000000000001 DOE JANE ROE RICHARD 1 EXAMPLE AVE RICHLAND, WA 99354
$218,030.00 $11,612.00 $156,912.00"""


def test_only_the_results_of_a_past_sale_end_the_cycle():
    assert sale_is_over(_RESULTS, date(2026, 12, 26))
    assert not sale_is_over(_RESULTS, date(2026, 11, 16))         # the day itself is not over
    assert not sale_is_over(_listing_text(), date(2026, 12, 26))  # a listing is a listing
    assert not sale_is_over("FORECLOSURE SALE RESULTS", date(2026, 12, 26))  # no date held
    assert not sale_is_over(_RESULTS + " 3 PARCELS IN TAX FORECLOSURE", date(2026, 12, 26))


class _Answer:
    def __init__(self, text="", content=b""):
        self.text, self.content = text, content

    def raise_for_status(self):
        pass


def _county(monkeypatch, pdfs: dict[str, str]):
    """The Treasurer's page linking these PDFs, each answering with its text."""
    import src.scrapers.benton_wa_tax_delinquent as mod

    links = "".join(f'<a href="Documents/Current Listings/{n}.pdf">x</a>' for n in pdfs)

    def get(url, **_kw):
        if url.endswith(".php"):
            return _Answer(text=f"<base href='/'>Foreclosure {links}")
        return _Answer(content=url.rsplit("/", 1)[-1].removesuffix(".pdf").encode())

    monkeypatch.setattr(mod, "safe_get", get)
    monkeypatch.setattr(mod, "extract_pdf_text", lambda content: pdfs[content.decode()])
    return mod.BentonWATaxDelinquentScraper()


async def test_a_finished_sale_is_a_verified_zero(monkeypatch):
    assert await _county(monkeypatch, {"results": _RESULTS}).scrape("", "") == []


async def test_a_listing_beside_old_results_is_still_read(monkeypatch):
    import src.scrapers.benton_wa_tax_delinquent as mod

    scraper = _county(monkeypatch, {"results": _RESULTS, "listing": _listing_text()})
    monkeypatch.setattr(mod.pacs_parcel, "resolve_tax", lambda _c, _p: _answers())
    assert {r.parcel_id for r in await scraper.scrape("", "")}


async def test_an_unknown_document_is_never_a_zero(monkeypatch):
    with pytest.raises(ValueError, match="PARCELS IN TAX FORECLOSURE"):
        await _county(monkeypatch, {"results": _RESULTS, "new": "2027 SOMETHING ELSE"}).scrape("", "")


def test_a_tax_lead_records_the_account_page_as_its_assessor_lookup():
    records, _ = build_records(parse_listing(_listing_text()), _answers(), "u")
    for r in records:
        e = r.enrichment_data
        assert e["assessor_lookup"] == {"source": "pacs_benton", "parcel": r.parcel_id,
                                        "outcome": "found", "checked_at": "2026-11-12"}
        assert e["assessor_current_owner"] and "title_status" not in e
