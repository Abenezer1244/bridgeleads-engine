"""Decision logic of scripts/strict_lite_report.py (pure parts; the DB read is a prod dry run).

Synthetic rows only: no real names, addresses or parcels.
"""
import importlib.util
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).parent.parent / "scripts" / "strict_lite_report.py"
_spec = importlib.util.spec_from_file_location("strict_lite_report", _SCRIPT)
rep = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rep)

_FULL = {"id": "r1", "record_type": "probate", "parcel_id": "0123456789",
         "property_address": "100 TEST AVE", "mailing_address": "PO BOX 1, TACOMA, WA 98400",
         "date_recorded": "11/20/2026", "party_name": "TESTER JANE EST OF"}


def test_a_complete_lead_passes():
    assert rep.classify(_FULL, "pierce") == ("passes", [])


def test_a_lead_with_no_address_is_already_held_today():
    row = {**_FULL, "property_address": None, "mailing_address": " "}
    assert rep.classify(row, "pierce") == ("held_today", [])


@pytest.mark.parametrize("field, value, reason", [
    ("parcel_id", None, "no_parcel"),
    ("parcel_id", "123456789", "no_parcel"),          # a lost leading zero is not a Pierce parcel
    ("parcel_id", "(enrichment unavailable)", "no_parcel"),
    ("mailing_address", None, "no_mailing_address"),
    ("property_address", "(enrichment unavailable)", "no_property_address"),
    ("date_recorded", "", "no_record_date"),
    ("party_name", "  ", "no_party_name"),
])
def test_an_addressed_lead_missing_one_field_is_newly_held(field, value, reason):
    state, reasons = rep.classify({**_FULL, field: value}, "pierce")
    assert (state, reasons) == ("newly_held", [reason])


def test_a_dashed_parcel_as_trustee_notices_print_it_passes():
    """Prod review 2026-11-30: five complete Pierce auction leads failed only because their
    notice prints the parcel with dashes."""
    assert rep.classify({**_FULL, "parcel_id": "0123-45-6789"}, "pierce") == ("passes", [])
    assert rep.classify({**_FULL, "parcel_id": "0123-45-678"}, "pierce")[0] == "newly_held"


def test_other_counties_accept_any_parcel_with_a_digit():
    row = {**_FULL, "parcel_id": "12-34-5"}
    assert rep.classify(row, "clark") == ("passes", [])
    assert rep.classify(row, "pierce")[0] == "newly_held"


def test_the_report_counts_and_lists_only_ids():
    rows = [
        _FULL,
        {**_FULL, "id": "r2", "parcel_id": None, "record_type": "trustee_sale"},
        {**_FULL, "id": "r3", "property_address": None, "mailing_address": None},
    ]
    report = rep.build_report(rows, "pierce", 90)
    assert report["types"]["probate"] == {
        "delivered": 2, "passes": 1, "held_today": 1, "reasons": {}, "newly_held_ids": []}
    assert report["types"]["trustee_sale"]["newly_held_ids"] == ["r2"]
    text = rep.render(report)
    assert "TESTER" not in text and "TEST AVE" not in text   # counts and ids only
