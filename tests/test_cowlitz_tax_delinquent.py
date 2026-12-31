"""Cowlitz tax_delinquent: the Treasurer's current tax-foreclosure listing (Phase 4).

Fixture: the live listing text, "Last Update 11/5/2026, Count = 7", cause 26-2-00582-08,
owner names redacted (live 2026-11-15). The 2026 cycle page says: "The tentative auction
date for all parcels, except for parcel number 080980081, is December 7, 2026."
"""
import importlib
import importlib.util
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from src.api.tax_filters import TAX_CAP_EXEMPT_SOURCES
from src.scrapers import cowlitz_wa_tax_delinquent as ctd
from src.scrapers.registry import _ALLOWED_SCRAPER_MODULES
from src.scrapers.sources.nts_pdf import extract_pdf_items
from src.workers.tasks_helpers.dedup import _TRUSTED_TAX_SOURCES

_TEXT = (Path(__file__).parent / "fixtures" / "cowlitz_tax_foreclosure_2026-11-05.txt").read_text(encoding="utf-8")
_PAGE = ("<p>The tentative auction date for all parcels, except for parcel number 080980081, is "
         "<strong>December 7, 2026</strong>.</p>"
         '<a href="/DocumentCenter/View/38707/2026-Foreclosure-Property-Information">here</a>')
_CYCLE = ctd.parse_cycle(_PAGE, 2026, "https://www.co.cowlitz.wa.us/3324/2026-Foreclosure")
# The Assessor layer's DEED_HOLDER_NAME for each listed parcel (as the live layer answered
# 2026-11-15, names redacted the same way as the fixture).
_HOLDERS = {"6204902": "SAMPLE OWNER1", "WL2408005": "SAMPLE OWNER2 ETAL", "09531": "SAMPLE OWNER3",
            "080980081": "SAMPLE OWNER4", "2417301": "LOWER COLUMBIA COMMUNITY ACTION",
            "WK0412001": "SAMPLE OWNER5", "EF2102003": "SAMPLE OWNER6"}
# The bids as the fixture listing printed them (read_bids reads them by position).
_BIDS = {"6204902": Decimal("4388.20"), "WL2408005": Decimal("22912.46"), "09531": Decimal("15862.77"),
         "080980081": Decimal("13305.56"), "2417301": Decimal("4117.49"), "WK0412001": Decimal("2186.16"),
         "EF2102003": Decimal("2045.79")}


def _listing(text: str = _TEXT, bids: dict | None = None) -> ctd.Listing:
    return ctd.parse_listing(text, _BIDS if bids is None else bids)


def test_the_listing_reconciles_with_its_count_and_title_reports():
    listing = _listing()
    assert listing.last_update == date(2026, 11, 5) and listing.cause_number == "26-2-00582-08"
    assert [p.parcel for p in listing.parcels] == [
        "6204902", "WL2408005", "09531", "080980081", "2417301", "WK0412001", "EF2102003"]
    by = {p.parcel: p for p in listing.parcels}
    assert by["09531"].property_id == "3033148"                       # leading zero kept
    assert by["WL2408005"].holder == "SAMPLE OWNER2 ETAL"               # name over two lines
    assert by["WL2408005"].situs == "5228 OCEAN BEACH HWY"
    assert by["09531"].holder == "SAMPLE OWNER3" and by["09531"].situs == "708 WASHINGTON WAY"
    assert by["6204902"].situs is None                                  # "Bare Land"
    assert by["2417301"].holder == "LOWER COLUMBIA COMMUNITY ACTION"
    assert by["WK0412001"].minimum_bid == Decimal("2186.16")
    assert [str(p.minimum_bid) for p in listing.parcels] == [   # as printed, row by row
        "4388.20", "22912.46", "15862.77", "13305.56", "4117.49", "2186.16", "2045.79"]


def test_a_listing_short_of_its_count_fails():
    with pytest.raises(ValueError, match="states 8 parcels"):
        _listing(_TEXT.replace("Count = 7", "Count = 8"))


def test_a_listing_without_its_header_fails():
    with pytest.raises(ValueError, match="no 'Last Update'"):
        _listing(_TEXT.replace("Last Update", "Updated"))


def test_the_cycle_page_gives_the_sale_and_the_excepted_parcel():
    assert _CYCLE.sale_date == date(2026, 12, 7)
    assert _CYCLE.excepted == {"080980081"}
    assert _CYCLE.listing_url.endswith("/DocumentCenter/View/38707/2026-Foreclosure-Property-Information")


def test_a_cycle_page_without_a_sale_date_fails():
    with pytest.raises(RuntimeError, match="no auction date"):
        ctd.parse_cycle(_PAGE.replace("auction date", "date"), 2026, "https://www.co.cowlitz.wa.us/x")


def test_the_newest_cycle_is_found():
    html = '<a href="/3183/2025-Foreclosure">2025</a><a href="/3324/2026-Foreclosure">2026</a>'
    assert ctd.newest_cycle_url(html) == (2026, "https://www.co.cowlitz.wa.us/3324/2026-Foreclosure")


def test_before_the_sale_every_listed_parcel_is_a_lead():
    records, _skipped = ctd.build_records(_CYCLE, _listing(), date(2026, 11, 15), _HOLDERS)
    assert len(records) == 7
    r = {x.parcel_id: x for x in records}
    ed = r["WL2408005"].enrichment_data
    # The minimum bid is not a balance owed: it is never stored as one.
    assert (ed["source"], ed["foreclosure_minimum_bid"]) == ("cowlitz_county_tax_foreclosure", "22912.46")
    assert "delinquent_amount" not in ed and "delinquent_amount_basis" not in ed
    assert ed["bill_year"] is None                       # not published per parcel: never guessed
    assert ed["foreclosure_sale_dates"] == ["12/07/2026"] and ed["as_of_date"] == "11/05/2026"
    assert r["080980081"].enrichment_data["foreclosure_status"] == "tax_foreclosure_sale_date_pending"
    assert ed["foreclosure_status"] == "tax_foreclosure_sale_tentative"   # the county's own word


def test_after_a_tentative_sale_date_the_run_fails_instead_of_a_quiet_zero():
    with pytest.raises(RuntimeError, match="has passed but 6 parcels are still listed"):
        ctd.build_records(_CYCLE, _listing(), date(2026, 12, 8), _HOLDERS)


@pytest.mark.parametrize(("now", "day", "leads"), [
    (datetime(2026, 12, 8, 7, 59, tzinfo=UTC), date(2026, 12, 7), True),   # 11:59 p.m. Pacific, sale day
    (datetime(2026, 12, 8, 8, 0, tzinfo=UTC), date(2026, 12, 8), False),   # midnight Pacific: over
    (datetime(2026, 7, 1, 6, 59, tzinfo=UTC), date(2026, 6, 30), None),    # daylight time
])
def test_the_sale_day_ends_at_midnight_pacific_not_utc(now, day, leads):
    assert ctd.county_today(now) == day
    if leads:
        assert ctd.build_records(_CYCLE, _listing(), day, _HOLDERS)[0]
    elif leads is False:
        with pytest.raises(RuntimeError, match="has passed"):
            ctd.build_records(_CYCLE, _listing(), day, _HOLDERS)


def test_a_future_dated_or_other_cycle_listing_is_refused():
    listing = _listing()
    with pytest.raises(RuntimeError, match="future-dated"):
        ctd.build_records(_CYCLE, listing, date(2026, 11, 1), _HOLDERS)
    next_cycle = ctd.Cycle(year=2027, sale_date=date(2027, 12, 6), listing_url="x")
    with pytest.raises(RuntimeError, match="is for 2026, the page for 2027"):
        ctd.build_records(next_cycle, listing, date(2026, 11, 15), _HOLDERS)


def test_a_holder_the_assessor_does_not_confirm_fails_the_run():
    """A number inside an entity name ("ABC 123 HOLDINGS LLC") must not silently split
    into owner "ABC" and address "123 HOLDINGS LLC" (Codex P1)."""
    text = _TEXT.replace("SAMPLE OWNER3 708 WASHINGTON WAY", "ABC 123 HOLDINGS LLC")
    listing = _listing(text)
    assert {p.parcel: p.holder for p in listing.parcels}["09531"] == "ABC"   # the bad split
    holders = {**_HOLDERS, "09531": "ABC 123 HOLDINGS LLC"}
    with pytest.raises(RuntimeError, match="not confirmed .* 09531"):
        ctd.build_records(_CYCLE, listing, date(2026, 11, 15), holders)


def test_a_duplicate_title_report_link_fails():
    dup = "3033148: https://apps.co.cowlitz.wa.us/Foreclosures/2026/3033148_09531.pdf"
    with pytest.raises(ValueError, match="appears twice"):
        _listing(_TEXT + "\n" + dup.replace("3033148", "3099999", 1).replace("3033148_", "3099999_"))


def test_the_rows_pass_the_real_tax_validator_without_a_year():
    from src.workers.tasks_helpers.dedup import (
        TaxDelinquentInvariantError,
        validate_tax_delinquent_records,
    )

    records, _ = ctd.build_records(_CYCLE, _listing(), date(2026, 11, 15), _HOLDERS)
    validate_tax_delinquent_records(records, "tax_delinquent")   # no raise: year not published
    records[0].enrichment_data = {**records[0].enrichment_data, "source": "benton_county_tax_foreclosure"}
    with pytest.raises(TaxDelinquentInvariantError, match="bill_year=None"):
        validate_tax_delinquent_records(records, "tax_delinquent")   # other sources still need one


def test_a_stale_listing_is_never_read_as_current():
    with pytest.raises(RuntimeError, match="too old"):
        ctd.build_records(_CYCLE, _listing(), date(2026, 12, 21), _HOLDERS)   # 46 days


def test_the_source_is_trusted_cap_exempt_and_allowlisted():
    assert ctd.SOURCE in _TRUSTED_TAX_SOURCES and ctd.SOURCE in TAX_CAP_EXEMPT_SOURCES
    assert "src.scrapers.cowlitz_wa_tax_delinquent" in _ALLOWED_SCRAPER_MODULES


def test_migration_168_seeds_an_inactive_connector_at_this_scraper():
    path = Path(__file__).resolve().parents[1] / "alembic" / "versions" / "168_add_cowlitz_tax_delinquent.py"
    spec = importlib.util.spec_from_file_location("_mig168", path)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    assert (mig.revision, mig.down_revision) == ("168", "167")
    module_path, cls = mig._SCRAPER_CLASS.rsplit(".", 1)
    assert getattr(importlib.import_module(module_path), cls) is ctd.CowlitzWATaxDelinquentScraper
    assert "'unknown',\n            false" in path.read_text(encoding="utf-8")


# ── the minimum bid is never a balance owed (2026-11-17) ──────────────────────────

def test_a_cowlitz_row_has_no_balance_even_if_its_enrichment_carries_one():
    from src.workers.tasks_helpers.dedup import _extract_tax_fields

    stale = {"source": "cowlitz_county_tax_foreclosure", "delinquent_amount": "22912.46",
             "foreclosure_minimum_bid": "22912.46", "bill_year": None}
    assert _extract_tax_fields(stale, "tax_delinquent") == (None, None)
    other = {**stale, "source": "benton_county_tax_foreclosure", "bill_year": 2022}
    assert _extract_tax_fields(other, "tax_delinquent") == (Decimal("22912.46"), 2022)


@pytest.mark.parametrize("bid", [None, "", "not money", "-5", "123456789012", "0", "0.001"],
                         ids=["missing", "blank", "text", "negative", "too-large", "zero", "rounds-to-zero"])
def test_a_cowlitz_row_without_a_clean_bid_fails_the_job(bid):
    from src.workers.tasks_helpers.dedup import (
        TaxDelinquentInvariantError,
        validate_tax_delinquent_records,
    )

    records, _ = ctd.build_records(_CYCLE, _listing(), date(2026, 11, 15), _HOLDERS)
    records[0].enrichment_data = {**records[0].enrichment_data, "foreclosure_minimum_bid": bid}
    with pytest.raises(TaxDelinquentInvariantError, match="delinquent_amount=None"):
        validate_tax_delinquent_records(records, "tax_delinquent")


def test_the_export_puts_the_bid_in_its_own_column_never_under_balance_owed():
    from src.utils.lead_export import (
        CRM_V1_LABELS,
        build_lead_export_row,
        resolve_crm_export_columns,
        resolve_lead_export_columns,
    )

    records, _ = ctd.build_records(_CYCLE, _listing(), date(2026, 11, 15), _HOLDERS)
    rec = next(r for r in records if r.parcel_id == "WL2408005")
    row = build_lead_export_row({"record_type": "tax_delinquent", "parcel_id": rec.parcel_id,
                                 "delinquent_amount": None, "enrichment_data": rec.enrichment_data})
    assert (row["delinquent_amount"], row["foreclosure_minimum_bid"]) == ("", "22912.46")
    assert "foreclosure_minimum_bid" in resolve_lead_export_columns("tax_delinquent")
    assert "foreclosure_minimum_bid" not in resolve_lead_export_columns("probate")
    crm = resolve_crm_export_columns("tax_delinquent")
    assert crm[-7] == "foreclosure_minimum_bid" and CRM_V1_LABELS[crm[-7]] == "Foreclosure Minimum Bid"
    # Another record type never shows a bid, even if its enrichment happens to carry one.
    probate = build_lead_export_row({"record_type": "probate", "enrichment_data": {"foreclosure_minimum_bid": "1"}})
    assert probate["foreclosure_minimum_bid"] == ""
    # A SQL-fed row (segments, batch) passes the projected value instead of enrichment.
    projected = build_lead_export_row({"record_type": "tax_delinquent", "foreclosure_minimum_bid": "5000"})
    assert projected["foreclosure_minimum_bid"] == "5000.00"


# ── the second auction (page and listing as published live 2026-12-31) ────────────

_SECOND_PAGE = ("<p>A tax foreclosure auction was held on December 7, 2026, offering four parcels for "
                "sale. Three parcels were successfully sold.</p><h3>January 11, 2027 Auction</h3>"
                "<p>A second tax foreclosure auction is scheduled for January 11, 2027, and will be "
                'conducted online.</p><a href="/DocumentCenter/View/38707/2026-Foreclosure-Property-'
                'Information">here.</a>')


def _second_items() -> list[tuple[float, float, str]]:
    """The live 12/08 listing's page, owner names redacted, in the order the PDF draws it: the
    bids now start just BELOW their parcel id, one id sits 1.3 left of its column, the link
    list only 5.4 left, and a holder with no street shares a line with "Jurisdiction:"."""
    gis = "https://gis.cowlitzwa.gov/ccportal/apps/x"
    return [
        (52.2, 494.7, "Parcel/Prop ID"), (124.2, 500.8, "Record Title Holder"), (503.5, 500.8, "Minimum Bid"),
        (50.9, 418.2, "EF2102003"), (51.6, 409.2, "5966566"),
        (122.9, 409.2, "SAMPLE OWNER6"), (212.3, 409.2, "Jurisdiction: COWLITZ"),
        (213.6, 397.0, "Acres: 0.2500"),
        (52.1, 477.3, "080980081"), (52.1, 466.3, "3031306"),
        (122.0, 455.0, "SAMPLE OWNER4 4721 MERLIN ST"), (213.7, 442.0, "Jurisdiction: LONGVIEW"),
        (521.0, 473.3, "13830.52"), (530.2, 415.3, "2,054.03"),
        (188.0, 616.0, "Last Update 12/08/2026 4:01 PM Count = 2"), (230.0, 593.0, "Cause Number 26-2-00582-08"),
        (46.8, 343.3, "080980081: " + gis), (92.4, 343.3, ":"), (97.4, 343.3, gis),
        (46.8, 334.0, "0%3APARCNO%3D%27080980081%27&zoom_to_selection=true"),
        (46.8, 314.0, "3031306: https://apps.co.cowlitz.wa.us/Foreclosures/2026/3031306_080980081.pdf"),
        (46.8, 297.0, "EF2102003:"), (96.6, 297.0, gis),
        (46.8, 289.2, "0%3APARCNO%3D%27EF2102003%27&zoom_to_selection=true"),
        (46.8, 273.0, "5966566: https://apps.co.cowlitz.wa.us/Foreclosures/2026/5966566_EF2102003.pdf"),
    ]


# The same page as pypdf's text (live 2026-12-31, names redacted): a holder on its property
# id's line, the office's letterhead between the rows, the bids after them.
_SECOND_TEXT = """Parcel/Prop ID Record Title Holder
Address
Value Approximate Abbreviated Reference Minimum Bid
EF2102003
5966566 SAMPLE OWNER6 Jurisdiction: COWLITZ Acres: 0.2500
Assd Val: 1530
TREASURERForeclosure Department
207 N 4th Ave
Kelso, WA 98626-4124
080980081
3031306
SAMPLE OWNER4 4721 MERLIN ST
LONGVIEW, WA 98632
Jurisdiction: LONGVIEW
Acres: 0.0000
13830.52
2,054.03
Foreclosure Property Information
Last Update 12/08/2026 4:01 PM  -  Count = 2
Cause Number 26-2-00582-08
080980081:  https://gis.cowlitzwa.gov/ccportal/apps/experiencebuilder/experience/?id=x
0%3APARCNO%3D%27080980081%27&zoom_to_selection=true  .
3031306:  https://apps.co.cowlitz.wa.us/Foreclosures/2026/3031306_080980081.pdf
EF2102003:  https://gis.cowlitzwa.gov/ccportal/apps/experiencebuilder/experience/?id=x
0%3APARCNO%3D%27EF2102003%27&zoom_to_selection=true
5966566:  https://apps.co.cowlitz.wa.us/Foreclosures/2026/5966566_EF2102003.pdf
"""


def test_the_second_auction_page_gives_its_scheduled_date():
    cycle = ctd.parse_cycle(_SECOND_PAGE, 2026, "https://www.co.cowlitz.wa.us/3324/2026-Foreclosure")
    assert (cycle.sale_date, cycle.scheduled, cycle.excepted) == (date(2027, 1, 11), True, set())


@pytest.mark.parametrize("extra", [
    "<p>A third tax foreclosure auction is scheduled for February 8, 2027.</p>",
    "<p>The tentative auction date for all parcels, is December 7, 2026.</p>"])
def test_a_page_with_two_auction_dates_is_refused(extra):
    with pytest.raises(RuntimeError, match="more than one auction date"):
        ctd.parse_cycle(_SECOND_PAGE + extra, 2026, "https://www.co.cowlitz.wa.us/3324/2026-Foreclosure")


def test_a_page_with_two_tentative_dates_is_refused():
    line = "<p>The tentative auction date for all parcels, is {}, 2026.</p>"
    page = _SECOND_PAGE.replace("is scheduled for", "was held after")
    once = page + line.format("December 7") * 2                    # the same date twice is one date
    assert ctd.parse_cycle(once, 2026, "https://x/2026").sale_date == date(2026, 12, 7)
    with pytest.raises(RuntimeError, match="more than one auction date"):
        ctd.parse_cycle(page + line.format("December 7") + line.format("December 14"), 2026, "https://x/2026")


def test_the_second_auctions_parcels_are_leads_until_its_sale_day_is_over():
    parcels = {"080980081": "3031306", "EF2102003": "5966566"}
    items = [i for i in _second_items() if not i[2].startswith("080980081: ")] + [(46.8, 343.3, "080980081")]
    bids = ctd.read_bids(extract_pdf_items(_pdf([items])), parcels, set())
    assert bids == {"080980081": Decimal("13830.52"), "EF2102003": Decimal("2054.03")}
    listing = ctd.parse_listing(_SECOND_TEXT, bids)
    assert {p.parcel: (p.holder, p.situs) for p in listing.parcels} == {
        "080980081": ("SAMPLE OWNER4", "4721 MERLIN ST"), "EF2102003": ("SAMPLE OWNER6", None)}
    cycle = ctd.parse_cycle(_SECOND_PAGE, 2026, "https://www.co.cowlitz.wa.us/3324/2026-Foreclosure")
    records, skipped = ctd.build_records(cycle, listing, date(2027, 1, 11), _HOLDERS)
    assert len(records) == 2 and not skipped
    assert {r.enrichment_data["foreclosure_status"] for r in records} == {"tax_foreclosure_sale_scheduled"}
    assert records[0].enrichment_data["foreclosure_sale_dates"] == ["01/11/2027"]
    with pytest.raises(RuntimeError, match="has passed but 2 parcels"):
        ctd.build_records(cycle, listing, date(2027, 1, 12), _HOLDERS)


# ── the bid is read by position (re-issued listing, live 2026-11-24) ──────────────
#
# The Treasurer re-issued the 11/5 listing with accrued amounts. In text order pypdf put
# the first two rows' bids after the page footer, and row 1's bid is printed "4.447.43".
# _live_items() is that page's geometry as pypdf read it (parcel ids, headers, the bid
# column, the TBD note, the link list); _pdf() writes it as a real PDF, bids LAST in the
# content stream, so the production extractor reads it, not a stand-in.

def _pdf(pages: list[list[tuple[float, float, str]]], cm: str = "") -> bytes:
    """A minimal text PDF: each (x, y, text) shown at that position, in list order, under
    the transformation ``cm`` ("a b c d e f") when given."""
    kids = " ".join(f"{4 + 2 * n} 0 R" for n in range(len(pages)))
    objs = ["<< /Type /Catalog /Pages 2 0 R >>",
            f"<< /Type /Pages /Kids [{kids}] /Count {len(pages)} >>",
            "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"]

    def show(x: float, y: float, s: str) -> str:
        s = s.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
        return f"BT /F1 8 Tf 1 0 0 1 {x} {y} Tm ({s}) Tj ET\n"

    for n, page in enumerate(pages):
        ops = "".join(show(x, y, s) for x, y, s in page)
        if cm:
            ops = f"q {cm} cm\n{ops}Q\n"
        objs.append(f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
                    f"/Resources << /Font << /F1 3 0 R >> >> /Contents {5 + 2 * n} 0 R >>")
        objs.append(f"<< /Length {len(ops.encode('latin-1'))} >>\nstream\n{ops}endstream")
    out, offsets = b"%PDF-1.4\n", []
    for i, body in enumerate(objs, 1):
        offsets.append(len(out))
        out += f"{i} 0 obj\n{body}\nendobj\n".encode("latin-1")
    xref = len(out)
    out += f"xref\n0 {len(objs) + 1}\n0000000000 65535 f \n".encode()
    out += "".join(f"{o:010d} 00000 n \n" for o in offsets).encode()
    out += f"trailer\n<< /Size {len(objs) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode()
    return out


_ROWS = [  # parcel, property id, its parcel id's y, bid y, bid x, bid as printed
    ("6204902", "3045710", 465.8, 475.2, 523.7, "4.447.43"),
    ("WL2408005", "3018024", 421.4, 428.2, 519.3, "23,044.76"),
    ("09531", "3033148", 366.0, 376.9, 525.6, "16,143.51"),
    ("080980081", "3031306", 310.5, 321.5, 525.6, "13,371.97"),
    ("2417301", "3038913", 255.1, 266.1, 530.2, "4,179.45"),
    ("WK0412001", "3015484", 210.7, 221.6, 530.2, "2,195.44"),
    ("EF2102003", "5966566", 166.2, 177.2, 530.2, "2,052.01")]
_PARCELS = [r[0] for r in _ROWS]
_PROPS = {r[0]: r[1] for r in _ROWS}


def _live_items(bids: dict[str, str] | None = None) -> list[list[tuple[float, float, str]]]:
    printed = {p: b for p, _q, _y, _by, _bx, b in _ROWS} | (bids or {})
    table = [(503.5, 500.8, "Minimum Bid"), (52.2, 494.7, "Parcel/Prop ID"),
             (124.2, 500.8, "Record Title Holder"), (349.6, 494.7, "Abbreviated Reference")]
    table += [(52.2, y, p) for p, _q, y, _by, _bx, _b in _ROWS]
    table += [(52.2, round(y - 11.0, 1), q) for _p, q, y, _by, _bx, _b in _ROWS]   # property ids
    table += [(489.5, 306.7, "Starting bid TBD"), (374.4, 303.7, "*Sale date TBD"),
              (371.5, 293.0, "this parcel only")]
    links = [(36.0, 105.8, "6204902"), (76.4, 105.8, "https://gis.cowlitzwa.gov/ccportal/apps/x"),
             (36.0, 96.4, "0%3APARCNO%3D%276204902%27&zoom_to_selection=true")]
    footer = [(115.2, 737.7, "TREASURER"), (386.7, 753.1, "County Administration Building")]
    bid_ops = [(bx, by, printed[p]) for p, _q, _y, by, bx, _b in _ROWS]
    page2 = [(36.0, 746.5, "WL2408005"), (89.7, 746.5, "https://gis.cowlitzwa.gov/ccportal/apps/y"),
             (36.0, 737.1, "0%3APARCNO%3D%27WL2408005%27&zoom_to_selection=true")]
    return [footer + table + links + bid_ops, page2]


def _bids_from(pages, cm: str = "") -> dict:
    return ctd.read_bids(extract_pdf_items(_pdf(pages, cm)), _PROPS, _CYCLE.excepted)


def _listing_pdf() -> bytes:
    """The whole redacted listing as one PDF: the fixture's lines in its text order, the
    table's ids, headers and link list where the live page puts them, and the live bids
    drawn last (so text order scatters them, as on the re-issued listing)."""
    def label_items(label: str, url: str, y: float) -> list[tuple[float, float, str]]:
        # The colon right after the label (Helvetica 8pt widths), as the county's PDF
        # sets it: a gap would read "6204902 : https://".
        width = sum(8 * (0.944 if c == "W" else 0.556 if c.isdigit() else 0.667) for c in label)
        return [(36.0, y, label), (round(36.0 + width, 1), y, ":"), (76.4, y, "https://" + url)]

    anchor = {p: y for p, _q, y, _by, _bx, _b in _ROWS}
    prop_y = {q: round(y - 11.0, 1) for _p, q, y, _by, _bx, _b in _ROWS}
    pages: list[list[tuple[float, float, str]]] = [[], []]
    page, y, link_y = 0, 780.0, 105.8
    for line in (ln.strip().replace("●", "-") for ln in _TEXT.splitlines()):   # no bullet in Helvetica
        if not line:
            continue
        label, sep, url = line.partition(": https://")
        if sep and page == 0 and "gis.cowlitzwa.gov" in url:     # the link list starts
            pages[0] += label_items(label, url, link_y)
            link_y = round(link_y - 9.4, 1)
            continue
        if line.startswith("0%3APARCNO") and page == 0 and link_y < 105.8:
            pages[0].append((36.0, link_y, line))
            page, y = 1, 780.0                                     # the rest on page 2
            continue
        if line in anchor:
            pages[0].append((52.2, anchor[line], line))
            continue
        if line in prop_y and page == 0:
            pages[0].append((52.2, prop_y[line], line))
            continue
        if line.startswith("Parcel/Prop ID"):
            pages[0] += [(52.2, 494.7, "Parcel/Prop ID"), (124.2, 494.7, line[len("Parcel/Prop ID "):])]
            continue
        if line.endswith("Minimum Bid"):
            pages[0] += [(214.2, 500.8, line[:-len(" Minimum Bid")]), (503.5, 500.8, "Minimum Bid")]
            continue
        y -= 9.0
        if sep:
            pages[page] += label_items(label, url, y)
        else:
            pages[page].append((124.2, y, line))
    pages[0].append((489.5, 306.7, "Starting bid TBD"))
    pages[0] += [(bx, by, b) for _p, _q, _y, by, bx, b in _ROWS]
    return _pdf(pages)


def test_one_listing_pdf_through_both_production_extractors():
    """Codex: the same bytes feed the text parser and the position reader, as in scrape()."""
    data = _listing_pdf()
    text = ctd.extract_pdf_text(data)
    bids = ctd.read_bids(ctd.extract_pdf_items(data), ctd.listed_parcels(text), _CYCLE.excepted)
    listing = ctd.parse_listing(text, bids)
    by = {p.parcel: p for p in listing.parcels}
    assert list(by) == _PARCELS and by["WL2408005"].holder == "SAMPLE OWNER2 ETAL"
    assert {p: b.minimum_bid for p, b in by.items()} == _bids_from(_live_items())
    records, skipped = ctd.build_records(_CYCLE, listing, date(2026, 11, 15), _HOLDERS)
    assert [r.parcel_id for r in records] == _PARCELS[1:] and skipped == {"minimum_bid_unreadable": 1}


def test_a_second_link_list_below_the_rows_cannot_hide_a_stray_amount():
    pages = _live_items()
    pages[0] += [(36.0, 145.0, "09531"), (76.4, 145.0, "https://gis.cowlitzwa.gov/ccportal/apps/v"),
                 (36.0, 135.6, "0%3APARCNO%3D%2709531%27&zoom_to_selection=true"),
                 (530.2, 125.0, "999.99")]
    with pytest.raises(ValueError, match=r"999.99 at \(530.2, 125.0\) is not in any row's bid position"):
        _bids_from(pages)


def test_bids_are_read_by_position_even_when_the_text_order_scatters_them():
    bids = _bids_from(_live_items())
    assert bids == {"6204902": None,   # printed "4.447.43": held, never read as 4447.43 (Codex)
                    "WL2408005": Decimal("23044.76"), "09531": Decimal("16143.51"),
                    "080980081": Decimal("13371.97"),   # beside its "Starting bid TBD" note
                    "2417301": Decimal("4179.45"), "WK0412001": Decimal("2195.44"),
                    "EF2102003": Decimal("2052.01")}


def test_a_parcel_whose_bid_is_unreadable_is_held_and_counted_not_delivered():
    bids = _bids_from(_live_items())
    records, skipped = ctd.build_records(_CYCLE, _listing(bids=bids), date(2026, 11, 15), _HOLDERS)
    assert [r.parcel_id for r in records] == _PARCELS[1:]
    assert skipped == {"minimum_bid_unreadable": 1}
    by = {r.parcel_id: r.enrichment_data for r in records}
    assert by["080980081"]["foreclosure_minimum_bid"] == "13371.97"
    assert by["080980081"]["foreclosure_status"] == "tax_foreclosure_sale_date_pending"
    # The held parcel is not a lead: the Assessor is not asked for it, nor must it answer.
    unasked = {p: h for p, h in _HOLDERS.items() if p != "6204902"}
    records, _ = ctd.build_records(_CYCLE, _listing(bids=bids), date(2026, 11, 15), unasked)
    assert len(records) == 6


def test_a_listing_whose_every_bid_is_unreadable_fails_instead_of_a_quiet_zero():
    with pytest.raises(RuntimeError, match="every listed minimum bid is unreadable"):
        ctd.build_records(_CYCLE, _listing(bids=dict.fromkeys(_BIDS)), date(2026, 11, 15), _HOLDERS)


def test_positions_follow_the_page_transformation():
    """Rows read the same when the page draws through a shifted, scaled matrix."""
    items = extract_pdf_items(_pdf([[(10.0, 20.0, "X")]], cm="2 0 0 2 30 40"))
    assert [(i.x, i.y, i.text) for i in items] == [(50.0, 80.0, "X")]
    shifted = [[(x - 30.0, y - 40.0, s) for x, y, s in page] for page in _live_items()]
    assert _bids_from(shifted, cm="1 0 0 1 30 40") == _bids_from(_live_items())


@pytest.mark.parametrize("printed,bid", [
    ("4388.20", Decimal("4388.20")), ("22,912.46", Decimal("22912.46")),
    ("1,234,567.89", Decimal("1234567.89")), ("4.447.43", None), ("1,23.45", None),
    ("22912.4", None), ("2,295.44.", None),
], ids=["plain", "grouped", "millions", "dot-groups", "bad-group", "one-decimal", "trailing-dot"])
def test_only_a_well_formed_amount_is_a_bid(printed, bid):
    assert _bids_from(_live_items({"WL2408005": printed}))["WL2408005"] == bid


@pytest.mark.parametrize("extra,match", [
    ((519.3, 431.0, "100.00"), "row WL2408005 has 2 minimum bids"),
    ((519.3, 140.0, "100.00"), r"100.00 at \(519.3, 140.0\) is not in any row's bid position"),
    ((519.3, 400.0, "-5.00"), "unexpected '-5.00' in the Minimum Bid column"),
    ((519.3, 400.0, "SOLD"), "unexpected 'SOLD' in the Minimum Bid column"),
    ((489.5, 417.6, "Starting bid TBD"), "note by no parcel the cycle excepts"),
    ((55.0, 390.0, "09531"), "parcel 09531 is not exactly one row"),
    ((55.0, 360.0, "3033148"), "parcel 09531 is not exactly one row"),
], ids=["two-bids", "no-row", "negative", "text", "note-in-column", "decoy-id", "decoy-prop-id"])
def test_a_bid_column_that_does_not_reconcile_fails_the_run(extra, match):
    pages = _live_items()
    pages[0].append(extra)
    with pytest.raises(ValueError, match=match):
        _bids_from(pages)


def test_a_number_beside_the_bid_position_never_stands_in_for_a_missing_bid():
    """Codex: with the real bid gone, a number just off its position must not pass as it."""
    pages = _live_items()
    pages[0] = [i for i in pages[0] if i[2] != "23,044.76"] + [(505.0, 431.0, "100.00")]
    with pytest.raises(ValueError, match="is not in any row's bid position"):
        _bids_from(pages)


def test_a_gis_link_inside_the_table_does_not_end_it():
    pages = _live_items()
    pages[0].append((100.0, 366.0, "https://gis.cowlitzwa.gov/ccportal/apps/z"))
    assert _bids_from(pages) == _bids_from(_live_items())


def test_a_link_list_whose_continuation_is_not_the_next_line_is_no_boundary():
    pages = _live_items()
    pages[0].append((36.0, 101.0, "unrelated line"))
    with pytest.raises(ValueError, match="no parcel link list after the table"):
        _bids_from(pages)


def test_a_complete_link_entry_inside_the_table_fails_closed():
    """A labelled, continued GIS link above some rows would cut them off: that fails."""
    pages = _live_items()
    pages[0] += [(36.0, 340.0, "09531"), (76.4, 340.0, "https://gis.cowlitzwa.gov/ccportal/apps/w"),
                 (36.0, 330.6, "0%3APARCNO%3D%2709531%27&zoom_to_selection=true")]
    with pytest.raises(ValueError, match="is not exactly one row"):
        _bids_from(pages)


def test_the_text_table_ends_only_at_a_link_naming_a_listed_parcel_after_every_row():
    link = "09531: https://gis.cowlitzwa.gov/ccportal/x"
    for decoy in (link, link + "\n0%3APARCNO%3D%2709531%27&zoom_to_selection=true"):
        text = _TEXT.replace("Acres: 0.2486", "Acres: 0.2486\n" + decoy, 1)
        assert text != _TEXT
        assert [p.parcel for p in _listing(text).parcels] == _PARCELS
    with pytest.raises(ValueError, match="no parcel link list after the table"):
        _listing(_TEXT.replace("PARCNO", "PARCEL"))


def test_a_parcel_listed_in_two_rows_fails_even_when_the_count_agrees():
    lines = _TEXT.splitlines()
    i = lines.index("09531")
    lines[i:i + 2] = ["WL2408005", "3018024"]
    with pytest.raises(ValueError, match="listed in two rows"):
        _listing("\n".join(lines))


def test_a_row_without_a_bid_fails_the_run():
    pages = _live_items()
    pages[0] = [i for i in pages[0] if i[2] != "2,195.44"]
    with pytest.raises(ValueError, match="row WK0412001 has 0 minimum bids"):
        _bids_from(pages)


def test_a_row_carried_onto_another_page_fails_the_run():
    """A page break never pairs a bid with a parcel by guesswork (Codex)."""
    pages = _live_items()
    pages[0] = [i for i in pages[0] if i[2] != "EF2102003"]
    pages[1].append((52.2, 700.0, "EF2102003"))
    with pytest.raises(ValueError, match="parcel EF2102003 is not exactly one row of the table on page 1"):
        _bids_from(pages)


def test_a_link_list_parcel_id_is_never_taken_for_a_table_row():
    pages = _live_items()
    pages[0] = [i for i in pages[0] if not (i[2] == "6204902" and i[0] == 52.2)]
    with pytest.raises(ValueError, match="parcel 6204902 is not exactly one row"):
        _bids_from(pages)


def test_a_row_without_its_property_id_below_it_fails_the_run():
    pages = _live_items()
    pages[0] = [i for i in pages[0] if i[2] != "3033148"]
    with pytest.raises(ValueError, match="parcel 09531 is not exactly one row"):
        _bids_from(pages)


def test_a_table_without_its_link_list_fails_the_run():
    """Without the link list the table has no end: footer text must not join it (Codex)."""
    pages = _live_items()
    pages[0] = [i for i in pages[0] if not i[2].startswith("https://")]
    with pytest.raises(ValueError, match="no parcel link list after the table"):
        _bids_from(pages)


def test_a_listing_without_a_minimum_bid_header_fails_the_run():
    pages = _live_items()
    pages[0] = [i for i in pages[0] if i[2] != "Minimum Bid"]
    with pytest.raises(ValueError, match="no single 'Minimum Bid'"):
        _bids_from(pages)


def test_bids_that_do_not_cover_the_listed_parcels_fail_the_listing():
    with pytest.raises(ValueError, match="do not cover the listed parcels"):
        _listing(bids={p: b for p, b in _BIDS.items() if p != "09531"})


def test_a_reused_amount_is_never_copied_onto_a_bid_only_row():
    import inspect

    from src.workers.tasks_helpers import enrich

    src = inspect.getsource(enrich)
    assert "rn.enrichment_data->>'source' IN ({_bid_only})" in src
    assert "_BID_ONLY_TAX_SOURCES" in src
