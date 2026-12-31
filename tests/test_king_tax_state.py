"""King tax balances: dates, payment status, stale balances, stages (items 10-13).

The county's answers are served at the HTTP boundary in the shape the live dataset has
(read 2026-12-26); everything behind it is the real code.
"""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta

import pytest

from src.scrapers import king_tax_state as tax
from src.scrapers import king_wa_tax_delinquent as king
from src.scrapers.sources import king_tax_foreclosure as fc
from src.utils.lead_export import (
    BATCH_LEAD_COLUMNS,
    CRM_V1_LABELS,
    LEAD_CSV_COLUMNS,
    OVERLAP_LEAD_COLUMNS,
    TAX_BALANCE_COLUMNS,
    build_lead_export_row,
    resolve_crm_export_columns,
    resolve_lead_export_columns,
)

ACCT = "012345678900"
AS_OF = date(2026, 12, 21)


def _line(year, billed, paid=0, *, acct=ACCT, kind="R"):
    return {"account_number": acct, "bill_year": str(year), "receivable_type": kind,
            "billed_amount": f"{billed:010d}", "paid_amount": f"{paid:010d}"}


def _one(rows, *, as_of=AS_OF, action=None, start=2026):
    records, stats = king.aggregate_delinquent_rows(
        rows, start_year=start, effective_end_year=2026, as_of=as_of, foreclosure=action)
    return (records[0].enrichment_data if records else None), stats


# ── Item 13: which years count, and what stage the debt is at ───────────────────────────


def test_a_paid_year_is_never_the_oldest_unpaid_year():
    ed, _ = _one([_line(2022, 100000, 100000), _line(2024, 50000), _line(2026, 50000)])
    assert (ed["bill_year"], ed["oldest_tax_year"]) == (2024, 2024)
    assert ed["delinquent_years"] == [2024, 2026] and ed["delinquent_year_count"] == 2


def test_a_credit_year_is_not_an_unpaid_year():
    ed, _ = _one([_line(2023, 10000, 15000), _line(2026, 50000)])
    assert ed["delinquent_years"] == [2026] and ed["tax_state"] == tax.PAST_DUE


@pytest.mark.parametrize("on, paid, due", [
    (date(2026, 3, 1), 0, False), (date(2026, 4, 30), 0, False), (date(2026, 5, 1), 0, True),
    (date(2026, 7, 1), 50000, False), (date(2026, 10, 31), 50000, False),
    # October 31, 2026 is a Saturday, so the Monday still counts.
    (date(2026, 11, 2), 50000, False), (date(2026, 11, 3), 50000, True),
    (date(2026, 7, 1), 49999, True)])
def test_a_charge_is_past_due_only_after_its_due_date(on, paid, due):
    """RCW 84.56.020: April 30 for the first half, October 31 for the second once the first is paid."""
    assert tax.line_is_due(2026, 100000, paid, on) is due


def test_what_is_not_due_yet_is_not_in_the_balance():
    rows = [_line(2025, 30000), _line(2026, 100000)]
    ed, stats = _one(rows, as_of=date(2026, 3, 2), start=2025)
    assert (ed["delinquent_amount"], ed["not_yet_due_amount"]) == ("300.00", "1000.00")
    assert ed["delinquent_years"] == [2025] and stats["not_yet_due_rows"] == 1
    assert _one([_line(2026, 100000)], as_of=date(2026, 3, 2))[0] is None, "nothing past due: not a lead"


def _action(sale=date(2027, 9, 15), parcels=("0123456789",)):
    return fc.ForeclosureAction(frozenset(parcels), 2026, date(2027, 9, 14), sale, "https://cdn.kingcounty.gov/x")


@pytest.mark.parametrize("rows, action, state", [
    ([_line(2026, 50000)], None, tax.PAST_DUE),
    ([_line(2025, 50000), _line(2026, 50000)], None, tax.MULTI_YEAR),
    # Four unpaid years alone do not put a parcel in foreclosure: the county's filing does.
    ([_line(y, 50000) for y in range(2023, 2027)], None, tax.MULTI_YEAR),
    ([_line(y, 50000) for y in range(2023, 2027)], _action(parcels=("9999999999",)), tax.MULTI_YEAR),
    ([_line(2026, 50000)], _action(sale=None), tax.FORECLOSURE),
    ([_line(2026, 50000)], _action(), tax.AUCTION_SCHEDULED),
    ([_line(2026, 50000)], _action(sale=date(2026, 9, 9)), tax.PAST_SALE)])
def test_each_stage_has_its_own_label(rows, action, state):
    ed, _ = _one(rows, action=action)
    assert ed["tax_state"] == state
    assert ed["foreclosure_checked"] is (action is not None)


def test_no_years_owed_is_paid_or_not_yet_due():
    assert tax.tax_state([], as_of=AS_OF) == tax.PAID
    assert tax.tax_state([], as_of=AS_OF, not_yet_due=True) == tax.NOT_YET_DUE
    assert len(set(tax.TAX_STATE_LABELS.values())) == len(tax.TAX_STATE_LABELS) == 7


# ── Items 10 and 12: the balance carries its date, and says when it is old ──────────────


def _shown(today, **over):
    ed = {**_one([_line(2025, 50000), _line(2026, 50000)], action=_action())[0], **over}
    return tax.shown_fields(ed, today)


def test_the_balance_carries_the_countys_date():
    assert _shown(date(2026, 12, 26)) == {
        "tax_balance_as_of": AS_OF, "tax_balance_status": "Current", "tax_payment_status": "Unpaid",
        "tax_state": "Tax auction scheduled", "tax_sale_date": date(2027, 9, 15)}


def test_an_old_balance_is_never_shown_as_current():
    last = AS_OF + timedelta(days=tax.BALANCE_STALE_DAYS)
    assert _shown(last)["tax_balance_status"] == "Current"
    old = _shown(last + timedelta(days=1))
    assert (old["tax_balance_status"], old["tax_payment_status"]) == ("Out of date", "Not confirmed")


def test_a_balance_stored_before_dates_were_kept_says_so():
    old = tax.shown_fields({"source": tax.SOURCE, "delinquent_amount": "5.00"}, date(2026, 12, 26))
    assert (old["tax_balance_status"], old["tax_payment_status"]) == ("Date not recorded", "Not confirmed")


def test_a_sale_date_that_went_by_reads_as_past():
    assert _shown(date(2027, 9, 15))["tax_state"] == "Tax auction scheduled"
    assert _shown(date(2027, 9, 16))["tax_state"] == "Past tax sale date"


@pytest.mark.parametrize("ed", [None, {}, {"source": "benton_county_tax_foreclosure", "as_of_date": "12/01/2026"},
                                {"source": "king_landmark_json"}])
def test_no_other_row_says_anything_about_a_king_balance(ed):
    assert set(tax.shown_fields(ed, date(2026, 12, 26)).values()) == {None}


# ── Outputs ─────────────────────────────────────────────────────────────────────────────


def _record():
    ed, _ = _one([_line(2026, 50000)])
    return {"record_type": "tax_delinquent", "parcel_id": "0123456789", "delinquent_amount": 500,
            "enrichment_data": ed}


def test_the_csv_shows_date_status_payment_and_stage():
    row = build_lead_export_row(_record(), date(2026, 12, 26))
    assert [row[c] for c in TAX_BALANCE_COLUMNS] == ["2026-12-21", "Current", "Unpaid", "Past due", ""]
    stale = build_lead_export_row(_record(), date(2027, 6, 1))
    assert [row[c] or stale[c] for c in ("tax_sale_date",)] == [""]
    assert (stale["tax_balance_status"], stale["tax_payment_status"]) == ("Out of date", "Not confirmed")


def test_the_columns_are_last_in_every_layout_that_has_tax():
    tail = list(TAX_BALANCE_COLUMNS)
    for cols in (LEAD_CSV_COLUMNS, OVERLAP_LEAD_COLUMNS, BATCH_LEAD_COLUMNS,
                 resolve_lead_export_columns("tax_delinquent"), resolve_crm_export_columns("tax_delinquent"),
                 resolve_crm_export_columns(None)):
        assert cols[-6:-1] == tail
    assert not set(tail) & set(resolve_lead_export_columns("probate"))
    assert CRM_V1_LABELS["tax_balance_as_of"] == "Tax Balance As Of"


def test_a_merged_row_shows_the_tax_rows_facts_not_its_own():
    """A probate row standing for the property: the tax facts come with the tax amount."""
    ed, _ = _one([_line(2026, 50000)])
    row = build_lead_export_row({"record_type": "probate", "enrichment_data": {"source": "king_landmark_json"},
                                 "king_tax": ed}, date(2026, 12, 26))
    assert row["tax_balance_as_of"] == "2026-12-21"


def test_the_api_row_carries_the_same_facts():
    from src.api.schemas import ResultRow

    ed, _ = _one([_line(2026, 50000)], as_of=datetime.now(tax.COUNTY_TZ).date())
    row = ResultRow.model_validate({
        "id": "00000000-0000-0000-0000-000000000001", "date_recorded": None, "party_name": None, "heirs": None,
        "legal_description": None, "parcel_id": "0123456789", "property_address": None,
        "mailing_address": None, "enrichment_data": ed, "created_at": datetime.now(tax.COUNTY_TZ)})
    assert (row.tax_balance_status, row.tax_payment_status, row.tax_state) == ("Current", "Unpaid", "Past due")
    assert row.tax_balance_as_of == datetime.now(tax.COUNTY_TZ).date()
    assert not {"payment_status", "tax_state"} & row.enrichment_data.keys(), "one answer, judged today"


# ── The run and the recheck, over HTTP ──────────────────────────────────────────────────


class _Answer:
    def __init__(self, payload):
        self._payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self._payload


@pytest.fixture
def county(monkeypatch):
    """The county's two endpoints; ``rows`` and ``updated`` are what it publishes."""
    class County:
        rows: list = []
        updated: object = int(datetime(2026, 12, 21, 7, 36, tzinfo=tax.COUNTY_TZ).timestamp())

        def get(self, url, *, params=None, **_kw):
            if url == king._META_URL:
                return _Answer({"rowsUpdatedAt": self.updated})
            asked = set(re.findall(r"'(\d{12})'", params.get("$where", "")))
            return _Answer([r for r in self.rows if not asked or r["account_number"] in asked])

    served = County()
    monkeypatch.setattr(king, "safe_get", served.get)
    return served


async def test_a_run_stores_the_day_the_county_published(county):
    county.rows = [_line(2025, 50000)]
    scraper = king.KingWATaxDelinquentScraper()
    [rec] = await scraper.scrape("01/01/2025", "12/31/2025")
    assert rec.enrichment_data["as_of_date"] == "2026-12-21"
    assert rec.enrichment_data["payment_status"] == "unpaid"


async def test_a_run_says_when_the_countys_data_is_old_or_undated(county):
    county.rows = [_line(2024, 50000)]
    county.updated = int(datetime(2025, 1, 2, tzinfo=tax.COUNTY_TZ).timestamp())
    scraper = king.KingWATaxDelinquentScraper()
    await scraper.scrape("01/01/2024", "12/31/2024")
    assert "January 02, 2025" in scraper.scrape_warnings[0]
    county.updated = None
    scraper = king.KingWATaxDelinquentScraper()
    [rec] = await scraper.scrape("01/01/2024", "12/31/2024")
    assert "as_of_date" not in rec.enrichment_data and "no balance date" in scraper.scrape_warnings[0]


def test_the_recheck_tells_paid_from_owed(county):
    other = "022222222200"
    county.rows = [_line(2025, 70000)]
    got = king.recheck_balances({"0123456789": [ACCT], "0222222222": [other]})
    assert got["0123456789"]["delinquent_amount"] == "700.00" and got["0222222222"] is None


def test_the_recheck_never_calls_an_unreadable_county_paid(county):
    county.rows = []
    with pytest.raises(RuntimeError, match="empty"):
        king.recheck_balances({"0123456789": [ACCT]})
    for updated in (None, int(datetime(2026, 1, 2, tzinfo=tax.COUNTY_TZ).timestamp())):
        county.rows, county.updated = [_line(2025, 70000)], updated     # undated, then months old
        with pytest.raises(RuntimeError, match="balance date"):
            king.recheck_balances({"0123456789": [ACCT]})


def test_the_recheck_sums_a_parcel_whose_accounts_span_two_requests(county):
    """$500 owed on one account and a $500 credit on the other is nothing owed."""
    first, last = "012345678901", "012345678999"
    filler = [f"0000000001{i:02d}" for i in range(99)]
    county.rows = [_line(2025, 50000, acct=first), _line(2025, 0, 50000, acct=last)]
    got = king.recheck_balances({"0123456789": [first, last], "0000000001": filler})
    assert got["0123456789"] is None


def test_a_window_with_only_charges_not_due_yet_is_not_a_broken_source():
    rows = [_line(2026, 100000, acct=f"{i:010d}00") for i in range(king._CANARY_MIN_ROWS + 1)]
    records, stats = king.aggregate_delinquent_rows(
        rows, start_year=2026, effective_end_year=2026, as_of=date(2026, 2, 1))
    assert not records and not king.is_parse_break(stats, 0)


# ── The county's foreclosure filing ─────────────────────────────────────────────────────

_PROCESS = ('<a href="https://cdn.kingcounty.gov/-/media/king-county/treasury/foreclosure/2026-action/'
            'cod.pdf?rev=1&amp;hash=2">Certificate of Delinquency</a>')
_EXHIBIT = """may be redeemed at any time
on or before September 14, 2027, at 4:30 p.m. by payment
002800-0015-01
Tax,Interest,Penalties:
$1.00
004300-0219-06
Tax,Interest,Penalties:
$2.00
"""


def test_the_filing_is_read_from_the_countys_own_page():
    assert fc.certificate_link(_PROCESS) == (
        "https://cdn.kingcounty.gov/-/media/king-county/treasury/foreclosure/2026-action/cod.pdf?rev=1&hash=2", 2026)
    with pytest.raises(fc.ForeclosureListError):
        fc.certificate_link('<a href="https://example.com/foreclosure/cod.pdf">x</a>')


def test_the_exhibit_gives_parcels_and_the_deadline():
    assert fc.parse_exhibit(_EXHIBIT) == (frozenset({"0028000015", "0043000219"}), date(2027, 9, 14))


def test_an_exhibit_read_in_part_is_refused():
    with pytest.raises(fc.ForeclosureListError, match="not read whole"):
        fc.parse_exhibit(_EXHIBIT + "Tax,Interest,Penalties:\n" * 5)


def test_the_sale_date_is_the_one_for_this_cycle():
    page = "<p>September 15, 2027: Sale date for the 2026 foreclosure cycle.</p>"
    assert fc.sale_date_for(page, 2026) == date(2027, 9, 15)
    assert fc.sale_date_for(page, 2025) is None


async def test_the_filing_is_not_read_until_the_owner_allows_it(county, monkeypatch):
    from src.config import settings

    assert settings.KING_TAX_FORECLOSURE_LIST_ENABLED is False
    asked = []
    monkeypatch.setattr(fc, "fetch_action", lambda **kw: asked.append(1) or _action())
    county.rows = [_line(2025, 50000)]
    [rec] = await king.KingWATaxDelinquentScraper().scrape("01/01/2025", "12/31/2025")
    assert not asked and rec.enrichment_data["tax_state"] == tax.PAST_DUE
    monkeypatch.setattr(settings, "KING_TAX_FORECLOSURE_LIST_ENABLED", True)
    [rec] = await king.KingWATaxDelinquentScraper().scrape("01/01/2025", "12/31/2025")
    assert asked and rec.enrichment_data["tax_sale_date"] == "2027-09-15"
