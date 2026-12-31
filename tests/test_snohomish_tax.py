"""Tests for the Snohomish County tax-delinquent scraper parser + link resolver.

No network: the parser and link-selector are pure and tested against real rows
captured from the live Treasurer "Current Tax List" file and the real landing
page structure. (The HTTP download + redirect path is exercised by safe_http's
own tests and the live Railway smoke run.)
"""
from datetime import date, timedelta
from decimal import Decimal

import pytest

from src.api.tax_filters import tax_cap_min_year
from src.scrapers.snohomish_wa_tax_delinquent import (
    _MAX_AS_OF_AGE_DAYS,
    _MAX_AS_OF_FUTURE_DAYS,
    _as_of_date,
    _as_of_year,
    _check_as_of_fresh,
    _select_current_tax_list_url,
    _to_decimal,
    _validate_parsed,
    parse_tax_list,
)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("06/01/2026", 2026),      # v17 format
        ("20260701", 2026),        # v15 format, live since 2026-07-01
        ("19960101", 1996),
        ("", None),
        ("   ", None),
        ("2026", None),            # bare year is not a date
        ("27060100400800", None),  # a 14-digit parcel must never read as a date
        ("20261301", None),        # month 13
        ("20260732", None),        # day 32
        ("2201.34", None),         # an amount must never read as a date
        # Real calendar validation, not a shape check — a corrupt cell must fail
        # closed rather than yield a year that reclassifies delinquency.
        ("99/99/2027", None),      # impossible month/day, valid-looking year
        ("13/01/2026", None),      # month 13 in the slash format
        ("02/30/2026", None),      # Feb 30 never exists
        ("20260229", None),        # 2026 is not a leap year
        ("01/01/1800", None),      # below the accepted year range
        ("01/01/2300", None),      # above the accepted year range
        # strptime's numeric directives are VARIABLE-WIDTH: '%Y%m%d' parses these
        # as 2026-07-01 unless the shape is gated first. A truncated or shifted
        # cell must not be read as a valid as-of year.
        ("202671", None),          # 6 digits
        ("2026071", None),         # 7 digits
        ("202607011", None),       # 9 digits
    ],
)
def test_as_of_year_accepts_both_published_formats(raw, expected):
    assert _as_of_year(raw) == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("507.83", Decimal("507.83")),
        ("271", Decimal("271")),
        ("$1,234.56", Decimal("1234.56")),
        ("0", Decimal("0")),
        ("", None),
        ("-5", None),                  # negative
        ("abc", None),
        ("99999999.99", Decimal("99999999.99")),   # at the ceiling
        ("100000000.00", None),        # over the Numeric(12,2) contract
        ("1e30", None),                # exponent form must not slip past the bound
        ("1.234", None),               # genuine sub-cent precision is rejected
        # ...but a cent-EQUIVALENT trailing zero is harmless and must be kept:
        # rejecting it would silently drop valid rows on a cosmetic source change.
        ("1.230", Decimal("1.23")),
        ("507.8300", Decimal("507.83")),
    ],
)
def test_to_decimal_is_bounded(raw, expected):
    """Amounts come from an untrusted remote file and are summed per parcel.

    Unbounded values would reach enrichment_data (total_billed / full_year_levy)
    even though _extract_tax_fields bounds delinquent_amount downstream.
    """
    assert _to_decimal(raw) == expected

# Real rows from the live file (public records). Mix of: 7-digit personal
# property (excluded), 14-digit current-year (excluded), 14-digit $0-owed
# (excluded), 14-digit delinquent (kept), and one parcel delinquent across
# 2024+2025 with a 2026 current-year row that must NOT be aggregated.
FIXTURE_ROWS = """\
0002634|2022|19510 21ST AVE W||LYNNWOOD|WA|98036-4867|MILLWORX LLC|||LYNNWOOD|WA|98036|06/01/2026|507.83|507.83|507.83
00370800100101|2026|7914 180TH ST SW||EDMONDS|WA|98026-5419|LEE ANNA|||EDMONDS|WA|98026|06/01/2026|7398.84|3699.42|3699.42
00370300000001|2026|3703 ALASKA RD||BRIER|WA|98036|EVERGREEN WASHELLI MEMORIAL|||SEATTLE|WA|98133|06/01/2026|97.89|0|0
00370600000800|2025|6425 ADAMS LOG CABIN RD||SNOHOMISH|WA|98290-7300|CISSNA RICHARD C/KATHRYN A|||SNOHOMISH|WA|98290-7300|06/01/2026|117.03|60.01|60.01
00371400006102|2025|6426 SYCAMORE PL||EVERETT|WA|98203-4319|SCHWAB SUZANNE C|||EVERETT|WA|98203-4319|06/01/2026|4870.28|4870.28|4870.28
00371700101700|2025|8021 188TH ST SW||EDMONDS|WA|98026-6022|LORME CHARLES J & KATRINA A|||BELLEVUE|WA|98006|06/01/2026|5079.01|5079.01|5079.01
00371700101700|2024|8021 188TH ST SW||EDMONDS|WA|98026-6022|LORME CHARLES J & KATRINA A|||BELLEVUE|WA|98006|06/01/2026|5385.61|5385.61|5385.61
00371700101700|2026|8021 188TH ST SW||EDMONDS|WA|98026-6022|LORME CHARLES J & KATRINA A|||BELLEVUE|WA|98006|06/01/2026|5851.88|2947.72|5851.88
""".splitlines()


def _by_parcel(records):
    return {r.parcel_id: r for r in records}


def test_parse_filters_to_delinquent_real_property():
    # fallback_year=2099 proves the cutoff uses the file's as-of year (2026 in
    # col 13), NOT the fallback — else current-year 2026 rows would slip in.
    records, stats = parse_tax_list(FIXTURE_ROWS, fallback_year=2099)
    by = _by_parcel(records)

    # Exactly the 3 delinquent real-property parcels; personal-property,
    # current-year, and $0-owed rows excluded.
    assert set(by) == {"00370600000800", "00371400006102", "00371700101700"}
    assert "0002634" not in by          # 7-digit personal property
    assert "00370800100101" not in by   # 14-digit but current year (2026)
    assert "00370300000001" not in by   # 14-digit but $0 owed

    assert stats["total"] == 8
    assert stats["malformed"] == 0
    assert stats["delinquent_rows"] == 4  # CISSNA 1 + SCHWAB 1 + LORME 2
    assert stats["as_of_year"] == 2026
    assert stats["as_of_date"] == date(2026, 6, 1)


def test_parse_aggregates_multi_year_parcel():
    records, _ = parse_tax_list(FIXTURE_ROWS, fallback_year=2099)
    lorme = _by_parcel(records)["00371700101700"]
    ed = lorme.enrichment_data

    # 2024 (5385.61) + 2025 (5079.01) = 10464.62; the 2026 current-year row
    # (owed 5851.88) is excluded.
    assert ed["delinquent_amount"] == "10464.62"
    assert ed["bill_year"] == 2024            # oldest = most months delinquent
    assert ed["oldest_tax_year"] == 2024
    assert ed["delinquent_years"] == [2024, 2025]
    assert ed["delinquent_year_count"] == 2
    assert ed["source"] == "snohomish_county_delinquent_taxes"
    # A tax roll has a tax YEAR, not a date: no fabricated January 1st.
    assert lorme.date_recorded is None
    # delinquent_amount must round-trip cleanly to a Decimal (no float drift)
    assert Decimal(ed["delinquent_amount"]) == Decimal("10464.62")


def test_parse_single_year_amount_and_fields():
    records, _ = parse_tax_list(FIXTURE_ROWS, fallback_year=2099)
    cissna = _by_parcel(records)["00370600000800"]
    assert cissna.enrichment_data["delinquent_amount"] == "60.01"
    assert cissna.enrichment_data["bill_year"] == 2025
    # Human-readable fields map to first-class ScrapedRecord columns (the export
    # pipeline's sanitize_for_csv covers these — never raw-from-enrichment).
    assert cissna.party_name == "CISSNA RICHARD C/KATHRYN A"
    assert "SNOHOMISH" in cissna.property_address
    # doc_type stays None (like King tax): a tax roll is not a recorded
    # instrument, so there is no document type to store.
    assert cissna.doc_type is None


def test_parse_counts_malformed_rows():
    rows = FIXTURE_ROWS + [
        "this|is|not|the|right|shape",            # wrong field count
        "00370600000801|notayear|x||C|WA|9|O|||C|WA|9|06/01/2026|1|1|1",  # bad year
    ]
    _, stats = parse_tax_list(rows, fallback_year=2099)
    assert stats["malformed"] == 2
    assert stats["total"] == 10


def test_parse_blank_lines_ignored():
    rows = ["", "   ", *FIXTURE_ROWS, ""]
    records, stats = parse_tax_list(rows, fallback_year=2099)
    assert stats["total"] == 8  # blanks not counted
    assert len(records) == 3


def test_v17_layout_is_detected():
    _, stats = parse_tax_list(FIXTURE_ROWS, fallback_year=2099)
    assert stats["layout"] == "v17_pre_2026_07"


# ─── v15 layout, live since 2026-07-01 (17 fields → 15) ───────────────────────
#
# Real rows from the live file. The county dropped both address "line 2" columns
# and the mailing STREET line, and added an amount column, so every column after
# the situs street shifted. Amounts are (billed, paid, owed, full-year levy) —
# owed is col 13, NOT the last column.
#
# Real rows from the live file (public records), including the leading all-empty
# record the file actually starts with.
FIXTURE_ROWS_V15 = """\
||||||||||||||
27060100400800|2026|315 S BLAKELEY ST|MONROE|WA|98272-2204|STEWART HEIDI L|MONROE|WA|98272-2204|20260701|2201.34|0|2201.34|4402.67
27060100417000|2026|518 S LEWIS ST|MONROE|WA|98272-2325|HOLZERLAND K|MONROE|WA|98272-2325|20260701|3850.52|1967.63|1882.89|3850.52
27060100417000|2025|518 S LEWIS ST|MONROE|WA|98272-2325|HOLZERLAND K|MONROE|WA|98272-2325|20260701|2207.33|1148.31|1059.02|2207.33
27060100401900|2026|207 S MADISON ST|MONROE|WA|98272-2216|PRICE DEANNA A|MONROE|WA|98272-2216|20260701|0|0|0|481.20
0006064|2023|21220 87TH AVE SE|WOODINVILLE|WA|98072-8002|T E O TECHNOLOGIES INC|MUKILTEO|WA| 98275|20260701|27.81|27.81|0|27.81
""".splitlines()


def test_v15_layout_detected_and_parsed():
    records, stats = parse_tax_list(FIXTURE_ROWS_V15, fallback_year=2099)
    assert stats["layout"] == "v15_2026_07"
    # as-of read from col 10 in 'YYYYMMDD' form, not the wall clock. fallback_year
    # 2099 proves the cutoff comes from the file, not the parameter.
    assert stats["as_of_year"] == 2026
    by = _by_parcel(records)
    # Only the prior-year (2025) real-property row with a balance is delinquent.
    assert set(by) == {"27060100417000"}
    assert "27060100400800" not in by   # 14-digit but current year (2026)
    assert "27060100401900" not in by   # 14-digit but $0 owed
    assert "0006064" not in by          # 7-digit personal property
    assert stats["total"] == 6
    assert stats["malformed"] == 1      # the leading all-empty record
    assert stats["delinquent_rows"] == 1


def test_v15_owed_is_not_the_last_column():
    """Regression: col 14 is the full-year levy, col 13 is what is still owed.

    Reading "the last amount" (as the v17 map did) would report 2207.33 instead
    of 1059.02 and overstate every delinquent balance.
    """
    records, _ = parse_tax_list(FIXTURE_ROWS_V15, fallback_year=2099)
    ed = _by_parcel(records)["27060100417000"].enrichment_data
    assert ed["delinquent_amount"] == "1059.02"
    assert ed["total_billed"] == "2207.33"      # billed-to-date, unchanged meaning
    assert ed["full_year_levy"] == "2207.33"
    assert ed["bill_year"] == 2025
    assert ed["source_layout"] == "v15_2026_07"


def test_a_bill_repeated_per_taxpayer_is_counted_once():
    """The live file lists one bill per taxpayer (190 parcel/year pairs on 2026-11-02):
    only the owner and mailing locality differ. Summing both lines doubled the year's
    balance; the second line must be skipped, and an unrepeated year still adds up."""
    second_taxpayer = FIXTURE_ROWS_V15[3].replace(
        "|HOLZERLAND K|MONROE|WA|98272-2325|", "|HOLZERLAND J|SEATTLE|WA|98101|")
    older_year = FIXTURE_ROWS_V15[3].replace("|2025|", "|2024|", 1)
    records, stats = parse_tax_list(
        FIXTURE_ROWS_V15 + [second_taxpayer, older_year], fallback_year=2099)
    ed = _by_parcel(records)["27060100417000"].enrichment_data
    assert ed["delinquent_amount"] == "2118.04"     # 1059.02 for 2025 + 2024, not 3177.06
    assert ed["delinquent_years"] == [2024, 2025]
    assert ed["total_billed"] == "4414.66"
    assert stats["repeated_bill_lines"] == 1
    assert stats["same_year_distinct_bills"] == 0


def test_a_same_year_line_with_different_amounts_is_kept_and_counted():
    """Only an exact repeat of a year's amounts is a per-taxpayer copy. A same-year line
    whose amounts differ may be a separate bill: it is summed (the old behavior, so no
    balance silently disappears) and counted, whatever order the lines arrive in."""
    other_bill = FIXTURE_ROWS_V15[3].replace(
        "|2207.33|1148.31|1059.02|2207.33", "|300.00|100.00|200.00|300.00")
    for rows in (FIXTURE_ROWS_V15 + [other_bill], [other_bill] + FIXTURE_ROWS_V15):
        records, stats = parse_tax_list(rows, fallback_year=2099)
        ed = _by_parcel(records)["27060100417000"].enrichment_data
        assert ed["delinquent_amount"] == "1259.02"
        assert ed["total_billed"] == "2507.33"
        assert ed["full_year_levy"] == "2507.33"
        assert ed["delinquent_years"] == [2025]
        assert stats["same_year_distinct_bills"] == 1
        assert stats["repeated_bill_lines"] == 0


def test_a_repeat_written_with_dollar_signs_and_commas_is_still_a_repeat():
    """Amounts are compared as numbers: "$1,059.02" is the same bill as "1059.02"."""
    formatted = FIXTURE_ROWS_V15[3].replace(
        "|HOLZERLAND K|", "|HOLZERLAND J|").replace(
        "|2207.33|1148.31|1059.02|2207.33", "|$2,207.33|$1,148.31|$1,059.02|$2,207.33")
    records, stats = parse_tax_list(FIXTURE_ROWS_V15 + [formatted], fallback_year=2099)
    assert _by_parcel(records)["27060100417000"].enrichment_data["delinquent_amount"] == "1059.02"
    assert stats["repeated_bill_lines"] == 1 and stats["same_year_distinct_bills"] == 0


def test_v15_has_no_mailing_address_only_a_locality():
    """v15 publishes no mailing street, so mailing_address must stay None.

    compute_owner_flags() derives owner_state / absentee_owner /
    out_of_state_owner from the mailing address, so a city-only value would
    manufacture confident wrong signals. The locality is kept for audit only.
    """
    records, _ = parse_tax_list(FIXTURE_ROWS_V15, fallback_year=2099)
    rec = _by_parcel(records)["27060100417000"]
    assert rec.mailing_address is None
    assert rec.enrichment_data["mailing_locality"] == "MONROE WA 98272-2325"
    # the situs street IS published and must still be populated
    assert rec.property_address == "518 S LEWIS ST, MONROE WA 98272-2325"


def test_v17_blank_mailing_street_also_yields_no_mailing_address():
    """Same rule applied to v17: those rows carry the street columns BLANK."""
    records, _ = parse_tax_list(FIXTURE_ROWS, fallback_year=2099)
    rec = _by_parcel(records)["00370600000800"]
    assert rec.mailing_address is None
    assert rec.enrichment_data["mailing_locality"] == "SNOHOMISH WA 98290-7300"


def test_populated_mailing_street_would_be_kept():
    """CONSTRUCTED boundary case — no live row currently exercises this.

    Verified against the live v17 file: 0 of 328,069 rows populate the mailing
    street columns, and v15 drops them entirely, so Snohomish has never published
    a mailing street. This row is hand-built (like _CAP_ROWS below) purely to pin
    down the intended behaviour if the county ever restores the column: a real
    street-bearing address must flow through to mailing_address rather than being
    suppressed by the city-only rule.
    """
    row = (
        "00400000000004|2025|4 SITUS ST||EVERETT|WA|98201|MAIL OWNER|"
        "PO BOX 7|STE 2|SEATTLE|WA|98101|06/01/2026|100|100|100"
    ).splitlines()
    records, _ = parse_tax_list(row, fallback_year=2099)
    rec = _by_parcel(records)["00400000000004"]
    assert rec.mailing_address == "PO BOX 7 STE 2, SEATTLE WA 98101"
    assert "mailing_locality" not in rec.enrichment_data


def test_mixed_field_widths_count_as_malformed():
    """A half-swapped download must not be parsed as if it were consistent."""
    rows = [*FIXTURE_ROWS, *FIXTURE_ROWS_V15[1:]]
    _, stats = parse_tax_list(rows, fallback_year=2099)
    assert stats["layout"] == "v17_pre_2026_07"   # locked by the first rows
    assert stats["malformed"] == 5                # every 15-field row rejected


def test_unparseable_amount_on_an_in_scope_row_counts_malformed():
    """A delinquent row whose amount cell won't parse is a source-shape problem.

    Silently skipping it would hide a column shift from the malformed-ratio guard
    — the exact failure mode that let the 17->15 layout change sit for 5 weeks.
    Row is 14-digit + prior-year (in scope) with a junk owed cell.
    """
    rows = [
        "27060100400800|2026|315 S BLAKELEY ST|MONROE|WA|98272|OWNER A|MONROE|WA|98272"
        "|20260701|2201.34|0|2201.34|4402.67",
        "27060100499999|2025|1 BROKEN ST|MONROE|WA|98272|OWNER B|MONROE|WA|98272"
        "|20260701|100.00|0|NOT_A_NUMBER|100.00",
    ]
    records, stats = parse_tax_list(rows, fallback_year=2099)
    assert records == []
    assert stats["malformed"] == 1


def test_out_of_scope_rows_with_bad_amounts_do_not_inflate_malformed():
    """Only IN-SCOPE rows count. A current-year or personal-property row with an
    unparseable amount must not push the malformed ratio toward a false abort."""
    rows = [
        "27060100400800|2026|315 S BLAKELEY ST|MONROE|WA|98272|OWNER A|MONROE|WA|98272"
        "|20260701|2201.34|0|JUNK|4402.67",          # current year -> out of scope
        "0006064|2023|21220 87TH AVE SE|WOODINVILLE|WA|98072|BIZ|MUKILTEO|WA|98275"
        "|20260701|27.81|27.81|JUNK|27.81",          # 7-digit personal property
    ]
    records, stats = parse_tax_list(rows, fallback_year=2099)
    assert records == []
    assert stats["malformed"] == 0


# ─── semantic canary: same-width column PERMUTATION (Codex §14 pass 4) ────────

def test_column_permutation_is_caught_by_the_amount_invariant():
    """A reordered file keeps the width, so every shape check passes.

    This is the same failure class as the 17→15 change that went unnoticed for 5
    weeks, except worse: it would emit leads with WRONG balances rather than
    failing. `billed == paid + owed` is a property of the data (100.0000% of the
    live file), so a permutation breaks it immediately.

    Row below is the real 2025 delinquent row with cols 13/14 (owed ↔ levy)
    swapped: billed 2207.33 vs paid 1148.31 + owed 2207.33 = 3355.64.
    """
    permuted = [
        "27060100417000|2025|518 S LEWIS ST|MONROE|WA|98272-2325|HOLZERLAND K"
        "|MONROE|WA|98272-2325|20260701|2207.33|1148.31|2207.33|1059.02"
    ]
    _, stats = parse_tax_list(permuted, fallback_year=2099)
    assert stats["invariant_checked"] == 1
    assert stats["invariant_violations"] == 1


def test_real_rows_satisfy_the_amount_invariant():
    """The genuine v15 rows must NOT trip the canary (no false aborts)."""
    _, stats = parse_tax_list(FIXTURE_ROWS_V15, fallback_year=2099)
    assert stats["invariant_checked"] >= 1
    assert stats["invariant_violations"] == 0


def test_invariant_is_not_applied_to_v17():
    """v17's middle amount column is not `paid` — its own rows disprove the
    balance (117.03 != 60.01 + 60.01), so the canary must stay disabled there."""
    _, stats = parse_tax_list(FIXTURE_ROWS, fallback_year=2099)
    assert stats["invariant_checked"] == 0
    assert stats["invariant_violations"] == 0


def test_text_canary_flags_an_owner_address_permutation():
    """An amount-preserving reorder that moved the TEXT columns must still be caught.

    Here the amounts are untouched (so the invariant passes) but owner and situs
    state/zip are shifted — the row carries a numeric 'owner' and a non-WA state.
    """
    permuted = [
        "27060100417000|2025|518 S LEWIS ST|WA|98272-2325|MONROE|1148.31"
        "|MONROE|WA|98272-2325|20260701|2207.33|1148.31|1059.02|2207.33"
    ]
    _, stats = parse_tax_list(permuted, fallback_year=2099)
    assert stats["invariant_violations"] == 0   # amounts still balance
    assert stats["text_checked"] == 1
    assert stats["text_violations"] == 1        # ...but the text columns moved


def test_text_canary_catches_a_parcel_number_in_the_owner_column():
    """A 14-digit account number in the owner column must count as numeric.

    _to_decimal() would NOT catch it — it rejects anything above _MAX_AMOUNT, so a
    14-digit value reads as "not a number" and would defeat the canary in exactly
    the case it exists for (owner column replaced by an account column).
    """
    from src.scrapers.snohomish_wa_tax_delinquent import _is_number_like, _to_decimal

    assert _to_decimal("27060100417000") is None      # the trap
    assert _is_number_like("27060100417000") is True  # the fix
    assert _is_number_like("HOLZERLAND K") is False

    row = [
        "27060100417000|2025|518 S LEWIS ST|MONROE|WA|98272-2325|27060100417000"
        "|MONROE|WA|98272-2325|20260701|2207.33|1148.31|1059.02|2207.33"
    ]
    _, stats = parse_tax_list(row, fallback_year=2099)
    assert stats["invariant_violations"] == 0   # amounts still balance
    assert stats["text_violations"] == 1        # ...but the owner is an account no.


def test_as_of_mismatch_is_tallied_across_the_whole_file():
    """A splice PAST the sampled head must still be visible.

    Head sampling only picks the year; without a whole-file tally, a file whose
    first rows agree could classify its entire tail against the wrong cutoff.
    """
    good = (
        "2706010041700{i}|2025|1 A ST|MONROE|WA|98272|OWNER {i}"
        "|MONROE|WA|98272|20260701|100.00|40.00|60.00|100.00"
    )
    spliced = (
        "2706010041800{i}|2025|1 B ST|MONROE|WA|98272|OWNER B{i}"
        "|MONROE|WA|98272|20190101|100.00|40.00|60.00|100.00"
    )
    rows = [good.format(i=i % 10) for i in range(10)] + [
        spliced.format(i=i % 10) for i in range(10)
    ]
    _, stats = parse_tax_list(rows, fallback_year=2099)
    assert stats["as_of_year"] == 2026
    assert stats["as_of_rows"] == 20
    assert stats["as_of_mismatch"] == 10   # the spliced tail is counted


def test_text_canary_tolerates_empty_zip_and_state():
    """Measured on the live file: 14.79% of in-scope rows have an EMPTY situs zip
    and one has an empty state. Treating those as violations would abort every run."""
    rows = [
        # empty situs zip
        "27060100417001|2025|717 STATE ROUTE 9 NE|LAKE STEVENS|WA||OWNER A"
        "|LAKE STEVENS|WA|98258|20260701|100.00|40.00|60.00|100.00",
        # empty situs state
        "27060100417002|2025|1 SOME RD|EVERETT||98201|OWNER B"
        "|EVERETT|WA|98201|20260701|100.00|40.00|60.00|100.00",
        # legitimately out-of-state MAILING address (the absentee-owner signal)
        "27060100417003|2025|2 SOME RD|EVERETT|WA|98201|OWNER C"
        "|PHOENIX|AZ|85001|20260701|100.00|40.00|60.00|100.00",
    ]
    records, stats = parse_tax_list(rows, fallback_year=2099)
    assert len(records) == 3
    assert stats["text_checked"] == 3
    assert stats["text_violations"] == 0


def test_as_of_year_is_a_consensus_not_the_first_row():
    """One stray leading row must not redefine delinquency for the whole file.

    First row carries a bogus as-of year; the majority say 2026. With first-row-wins
    the 2025 row would be treated as current-year and dropped.
    """
    rows = [
        # stray leading row with a wrong as-of year
        "27060100400800|2026|315 S BLAKELEY ST|MONROE|WA|98272|OWNER A|MONROE|WA|98272"
        "|20190101|2201.34|0|2201.34|4402.67",
        *FIXTURE_ROWS_V15[1:],
    ]
    records, stats = parse_tax_list(rows, fallback_year=2099)
    assert stats["as_of_year"] == 2026          # majority, not the stray 2019
    assert stats["as_of_disagreement"] == 1
    assert set(_by_parcel(records)) == {"27060100417000"}


def test_as_of_sampler_does_not_buffer_a_whole_junk_file():
    """The head sampler must be bounded by LINES READ, not only by valid rows.

    A large file with no width-valid rows would otherwise be pulled entirely into
    memory before the main loop's _MAX_SOURCE_ROWS check ever runs — the sampler
    becoming the very exhaustion path the caps exist to prevent.
    """
    from src.scrapers.snohomish_wa_tax_delinquent import _MAX_HEAD_SCAN_LINES

    n = _MAX_HEAD_SCAN_LINES * 4

    def junk():
        for _ in range(n):
            yield "no|pipes|that|match|any|layout"

    records, stats = parse_tax_list(junk(), fallback_year=2099)
    assert records == []
    # The sampler held at most its ceiling in memory, NOT the whole file. (The main
    # loop still streams the remainder — that is correct, constant-memory behaviour.)
    assert stats["head_buffered"] <= _MAX_HEAD_SCAN_LINES
    # Every line was still seen and counted malformed — nothing dropped at the
    # head/stream boundary, nothing double-counted.
    assert stats["total"] == n
    assert stats["malformed"] == n


def test_unknown_field_width_is_all_malformed():
    rows = ["a|b|c", "d|e|f"]
    records, stats = parse_tax_list(rows, fallback_year=2099)
    assert records == []
    assert stats["malformed"] == 2
    assert stats["layout"] is None


# ─── landing-page link resolution (real page structure) ───────────────────────

_LANDING_HTML = (
    '<p>Current Tax List:&nbsp; To view the &ldquo;Current Tax List&rdquo;, which '
    'contains information for all parcels in Snohomish County and their current '
    'taxes due please click <a aria-describedby="x" '
    'href="/DocumentCenter/View/149173/snohomish_tax_data_totals" rel="noopener" '
    'target="_blank">here</a> (last updated 06/01/2026). For a description of the '
    'fields on the Current Tax list, please <a '
    'href="/DocumentCenter/View/148137/snohomish_tax_data_totals" '
    'target="_blank">click here</a>.</p>'
)


def test_select_picks_data_link_not_description_twin():
    url = _select_current_tax_list_url(_LANDING_HTML, "https://www.snohomishcountywa.gov/5568/Treasurer-Public-Records")
    assert url == (
        "https://www.snohomishcountywa.gov/DocumentCenter/View/149173/snohomish_tax_data_totals"
    )
    assert "148137" not in url  # the field-description twin is excluded


def test_select_survives_monthly_id_rotation():
    rotated = _LANDING_HTML.replace("149173", "200001").replace("148137", "200002")
    url = _select_current_tax_list_url(rotated, "https://www.snohomishcountywa.gov/5568/Treasurer-Public-Records")
    assert url.endswith("/DocumentCenter/View/200001/snohomish_tax_data_totals")


def test_select_raises_when_no_link():
    with pytest.raises(ValueError, match="no 'Current Tax List' download link"):
        _select_current_tax_list_url("<p>page changed, no link here</p>", "https://www.snohomishcountywa.gov/5568/Treasurer-Public-Records")


# ─── 18-month product cap (drop parcels whose OLDEST unpaid year is too old) ───

# as-of year 2026 (col 13) so both 2010 and 2025 are prior (delinquent) years.
# Parcel OLD is delinquent across 2010 + 2025; the cap drops it by its OLDEST
# year (2010) even though it carries a recent 2025 line (recency-over-volume,
# user decision 2026-06-16). Parcel NEW's oldest year is 2025.
_CAP_ROWS = """\
00100000000001|2010|1 OLD ST||EVERETT|WA|98201|OLD OWNER|||EVERETT|WA|98201|06/01/2026|100|100|100
00100000000001|2025|1 OLD ST||EVERETT|WA|98201|OLD OWNER|||EVERETT|WA|98201|06/01/2026|200|200|200
00200000000002|2025|2 NEW ST||EVERETT|WA|98201|NEW OWNER|||EVERETT|WA|98201|06/01/2026|300|300|300
""".splitlines()


def test_cap_drops_parcel_with_old_oldest_year():
    records, stats = parse_tax_list(_CAP_ROWS, fallback_year=2099, cap_min_year=2025)
    by = _by_parcel(records)
    assert set(by) == {"00200000000002"}          # NEW kept
    assert "00100000000001" not in by             # OLD dropped (oldest 2010 < 2025)
    assert stats["capped_out"] == 1
    assert by["00200000000002"].enrichment_data["bill_year"] == 2025


def test_cap_keeps_parcel_at_boundary_year():
    # A parcel whose oldest year EQUALS cap_min_year is kept (>= cutoff).
    rows = (
        "00300000000003|2025|3 EDGE ST||EVERETT|WA|98201|EDGE OWNER|||"
        "EVERETT|WA|98201|06/01/2026|100|100|100"
    ).splitlines()
    records, stats = parse_tax_list(rows, fallback_year=2099, cap_min_year=2025)
    assert _by_parcel(records)["00300000000003"].enrichment_data["bill_year"] == 2025
    assert stats["capped_out"] == 0


def test_cap_none_disables_cap_back_compat():
    # cap_min_year=None (default) must leave every parcel — back-compat.
    records, stats = parse_tax_list(_CAP_ROWS, fallback_year=2099)
    by = _by_parcel(records)
    assert set(by) == {"00100000000001", "00200000000002"}
    assert stats["capped_out"] == 0
    assert by["00100000000001"].enrichment_data["bill_year"] == 2010


# ─── current landing page: absolute data link, relative description twin ─────
# Shape of the live page on 2026-09-13. The data file (id 151113, as-of 20260901)
# is linked ABSOLUTELY; the field-description twin (id 148137) stays relative and
# serves an old April 2026 file. A relative-only pattern saw only the twin.

_LANDING_HTML_ABSOLUTE = (
    '<p>Current Tax List:&nbsp; To view the &ldquo;Current Tax List&rdquo;, which '
    'contains information for all parcels in Snohomish County and their current '
    'taxes due please click <a aria-describedby="audioeye_new_window_message" '
    'href="https://www.snohomishcountywa.gov/DocumentCenter/View/151113/'
    'snohomish_tax_data_totals" rel="noopener" target="_blank">here</a> (last '
    'updated 09/01/2026). For a description of the fields on the Current Tax list, '
    'please <a aria-describedby="audioeye_new_window_message" '
    'href="/DocumentCenter/View/148137/snohomish_tax_data_totals" '
    'target="_blank">click here</a>.</p>'
)
_LANDING = "https://www.snohomishcountywa.gov/5568/Treasurer-Public-Records"


def test_select_picks_absolute_data_link_over_relative_twin():
    url = _select_current_tax_list_url(_LANDING_HTML_ABSOLUTE, _LANDING)
    assert url == (
        "https://www.snohomishcountywa.gov/DocumentCenter/View/151113/snohomish_tax_data_totals"
    )


def test_select_raises_when_only_the_description_twin_is_linked():
    # Returning the twin would silently ship an old file's balances.
    twin_only = (
        '<p>For a description of the fields on the Current Tax list, please <a '
        'href="/DocumentCenter/View/148137/snohomish_tax_data_totals">click here</a>.</p>'
    )
    with pytest.raises(ValueError, match="only the field-description link"):
        _select_current_tax_list_url(twin_only, _LANDING)


def test_select_ignores_absolute_links_on_other_hosts():
    foreign = _LANDING_HTML_ABSOLUTE.replace(
        "https://www.snohomishcountywa.gov/DocumentCenter", "https://evil.example/DocumentCenter"
    )
    with pytest.raises(ValueError, match="only the field-description link"):
        _select_current_tax_list_url(foreign, _LANDING)


# ─── as-of freshness (the old April twin would have failed this) ──────────────

def test_as_of_date_parses_both_formats():
    assert _as_of_date("20260901") == date(2026, 9, 1)
    assert _as_of_date("04/21/2026") == date(2026, 4, 21)
    assert _as_of_date("20260229") is None


def test_fresh_as_of_passes_at_the_age_limit():
    today = date(2026, 9, 13)
    _check_as_of_fresh(today - timedelta(days=_MAX_AS_OF_AGE_DAYS), today)
    _check_as_of_fresh(today + timedelta(days=_MAX_AS_OF_FUTURE_DAYS), today)
    _check_as_of_fresh(None, today)  # the unparseable case is the caller's check


def test_stale_as_of_raises():
    today = date(2026, 9, 13)
    with pytest.raises(RuntimeError, match="stale"):
        _check_as_of_fresh(today - timedelta(days=_MAX_AS_OF_AGE_DAYS + 1), today)
    # The real description-twin file on 2026-09-13.
    with pytest.raises(RuntimeError, match="stale"):
        _check_as_of_fresh(date(2026, 4, 21), today)


def test_future_as_of_raises():
    today = date(2026, 9, 13)
    with pytest.raises(RuntimeError, match="in the future"):
        _check_as_of_fresh(today + timedelta(days=_MAX_AS_OF_FUTURE_DAYS + 1), today)


# ─── the August-to-December outage, end to end through the parser ────────────

_SEPT_ROWS = """\
00200000000002|2025|2 NEW ST|EVERETT|WA|98201|NEW OWNER|EVERETT|WA|98201|20260901|300.00|0.00|300.00|600.00
00100000000001|2024|1 OLD ST|EVERETT|WA|98201|OLD OWNER|EVERETT|WA|98201|20260901|100.00|0.00|100.00|200.00
00100000000001|2025|1 OLD ST|EVERETT|WA|98201|OLD OWNER|EVERETT|WA|98201|20260901|200.00|0.00|200.00|400.00
00300000000003|2026|3 CUR ST|EVERETT|WA|98201|CUR OWNER|EVERETT|WA|98201|20260901|500.00|0.00|500.00|1000.00
""".splitlines()


@pytest.mark.parametrize("today", [date(2026, 8, 1), date(2026, 9, 13), date(2026, 12, 31)])
def test_last_years_delinquency_survives_the_cap_from_august(today):
    records, stats = parse_tax_list(
        _SEPT_ROWS, fallback_year=today.year, cap_min_year=tax_cap_min_year(today)
    )
    by = _by_parcel(records)
    # Oldest unpaid year 2025 is kept; before the fix this set was empty.
    assert set(by) == {"00200000000002"}
    assert by["00200000000002"].enrichment_data["bill_year"] == 2025
    # 2024 oldest is still capped (recency cap unchanged for older debt).
    assert stats["capped_out"] == 1
    # The current tax year is never treated as delinquent.
    assert "00300000000003" not in by
    assert stats["layout"] == "v15_2026_07"


def test_same_year_splice_is_tallied_by_date():
    # Codex P2: a fresh head over a stale tail from the SAME year used to pass,
    # because the whole-file check compared years only.
    rows = [_SEPT_ROWS[0]] * 10 + [_SEPT_ROWS[0].replace("20260901", "20260421")] * 10
    _, stats = parse_tax_list(rows, fallback_year=2026)
    assert stats["as_of_date"] == date(2026, 9, 1)
    assert stats["as_of_mismatch"] == 10
    with pytest.raises(RuntimeError, match="as-of date is not consistent"):
        _validate_parsed(*parse_tax_list(rows, fallback_year=2026), date(2026, 9, 13))


def test_validation_passes_a_fresh_file_and_rejects_a_stale_one():
    # The same checks scrape() runs, on real parser output (Codex P3).
    today = date(2026, 9, 13)
    cap = tax_cap_min_year(today)
    _validate_parsed(*parse_tax_list(_SEPT_ROWS, fallback_year=2026, cap_min_year=cap), today)
    stale = [r.replace("20260901", "20260421") for r in _SEPT_ROWS]
    with pytest.raises(RuntimeError, match="stale"):
        _validate_parsed(*parse_tax_list(stale, fallback_year=2026, cap_min_year=cap), today)
