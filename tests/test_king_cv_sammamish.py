"""Sammamish code-compliance cases (item 3), from a saved page of the city's public layer."""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from src.api.lead_qualification import KING_OWNER_SOURCE, OWNER_SOURCE_BY_SOURCE
from src.config import settings
from src.scrapers import king_wa_code_violation as kcv
from src.scrapers.enrichment import king_parcel_locate, skip_trace
from src.scrapers.king_cv_sources import SAMMAMISH, base, sammamish
from src.workers import cv_owner_recovery

PAGE = json.loads((Path(__file__).parent / "fixtures" / "king_cv_sammamish.json").read_text("utf-8"))
CONTACT_FIELDS = ("CONTACT", "PHONE", "EMAIL", "APPLICANT", "OWNER", "OTHER_NAME", "DESCRIPTION", "*")


@pytest.fixture
def portal(monkeypatch):
    asked = []

    def get(url, params=None, **_kw):
        asked.append(params)
        return SimpleNamespace(status_code=200, raise_for_status=lambda: None, json=lambda: PAGE)

    monkeypatch.setattr(base, "safe_get", get)
    return asked


@pytest.mark.asyncio
async def test_a_case_keeps_its_number_date_and_a_point_on_its_own_lot(portal):
    records = await sammamish.SammamishSource().fetch("11/01/2026", "12/31/2026")
    assert [r.legal_description for r in records] == ["CVC2026-00824", "CVC2026-00851", "CVC2026-00852"]
    first = records[0]
    assert (first.date_recorded, first.property_address) == ("11/05/2026", "24399 SE 25TH ST, Sammamish WA")
    assert first.party_name is None and first.parcel_id is None
    ed = first.enrichment_data
    assert (ed["status"], ed["violation_category"]) == ("OPEN", "CLEAR AND GRADE")
    assert 47.5862 < ed["latitude"] < 47.5873 and -122.0149 < ed["longitude"] < -122.0141


@pytest.mark.asyncio
async def test_contact_details_are_never_requested(portal):
    await sammamish.SammamishSource().fetch("01/01/2004", "12/31/2026")
    assert portal and not any(f in asked["outFields"] for asked in portal for f in CONTACT_FIELDS)


def test_a_bent_lot_whose_centre_is_outside_it_gets_no_point():
    square = [[0, 0], [2, 0], [2, 2], [0, 2], [0, 0]]
    bent = [[0, 0], [10, 0], [10, 1], [1, 1], [1, 10], [0, 10], [0, 0]]
    assert sammamish.point_inside({"rings": [square]}) == (1, 1)
    assert sammamish.point_inside({"rings": [bent]}) is None
    for broken in (None, {}, {"rings": []}, {"rings": [[[0, 0]]]}, {"rings": [[["a", 1]] * 5]}):
        assert sammamish.point_inside(broken) is None


def test_the_city_is_off_until_it_is_switched_on(monkeypatch):
    assert settings.KING_CV_SAMMAMISH_ENABLED is False
    assert "Sammamish" not in kcv.KingWACodeViolationScraper.collection_scope("code_violation").note
    monkeypatch.setattr(settings, "KING_CV_SAMMAMISH_ENABLED", True)
    assert SAMMAMISH in [s.key for s in kcv.KingWACodeViolationScraper().sources]
    assert "Sammamish" in kcv.KingWACodeViolationScraper.collection_scope("code_violation").note


def test_its_leads_follow_the_same_owner_rules_as_seattle():
    assert OWNER_SOURCE_BY_SOURCE[SAMMAMISH] == KING_OWNER_SOURCE
    assert SAMMAMISH in skip_trace.CODE_VIOLATION_SOURCES
    assert f"'{SAMMAMISH}'" in cv_owner_recovery._ELIGIBLE_ROW
    lead = SimpleNamespace(parcel_id=None, enrichment_data={
        "source": SAMMAMISH, "kc_pin": "0123456789", "kc_pin_status": "matched",
        "kc_pin_match": "street_only", "kc_pin_source": king_parcel_locate.SOURCE})
    assert king_parcel_locate.owner_parcel_id(lead) == "0123456789"
