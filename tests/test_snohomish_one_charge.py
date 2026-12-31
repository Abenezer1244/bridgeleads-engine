"""One charge per Snohomish auction notice (king_filings, SNOHOMISH_NOTICE_ONE_CHARGE), on real
Postgres: pre_foreclosure and trustee_sale read the same Tribune notices, told by the sale number, or by
the deed's recording number and the auction date where no sale number is printed.
"""
from __future__ import annotations

import json
from datetime import date

import pytest
from sqlalchemy import text

from src.api.lead_actionability import DELIVERY_EXCLUDED_KEY, NOT_QUALIFIED
from src.config import settings
from src.workers import cv_late_delivery
from src.workers.tasks_helpers import king_filings
from tests.test_king_filings import rig  # noqa: F401 - the fixture
from tests.test_snohomish_qualification import snoho

PF, TS_SALE = "pre_foreclosure", "trustee_sale"
BOTH_WAYS = pytest.mark.parametrize("first, second", [(PF, TS_SALE), (TS_SALE, PF)])
A, B = "WA-26-0000001-AA", "WA-26-0000002-BB"


@pytest.fixture(autouse=True)
def on(monkeypatch):
    monkeypatch.setattr(settings, "SNOHOMISH_NOTICE_ONE_CHARGE", True)


@pytest.fixture
def late(monkeypatch):
    monkeypatch.setattr(settings, "SNOHOMISH_LATE_DELIVERY_ENABLED", True)
    monkeypatch.setattr(cv_late_delivery, "_after_delivery", dict)
    return cv_late_delivery.deliver_completed_held_rows


def notice(record_type, ts, **over):
    """One notice as that type's scraper stores it."""
    doc = {"ts_number": ts} if record_type == PF else {"nts_source": {"ts_number": ts}}
    return {"doc": doc, "day": "11/02/2026", "auction": date(2027, 1, 22), **over}


def strict(rig, record_type, *, evidence="verified"):  # noqa: F811
    """A run of one notice stamped under snohomish_v1; it qualifies when its owner is verified."""
    spec = snoho(record_type, evidence=evidence)
    if record_type == TS_SALE:
        spec["enrichment_data"]["nts_source"] = {"ts_number": spec["enrichment_data"].pop("ts_number")}
    job, (rid,) = rig.run(record_type, [{
        "doc": spec["enrichment_data"], "day": spec["date_recorded"], "auction": spec["auction_date"],
        "parcel": spec["parcel_id"], "address": spec["property_address"]}], county="snohomish")
    rig.db.execute(text("UPDATE results SET party_name = :p, mailing_address = :m WHERE id = :i"),
                   {"p": spec["party_name"], "m": spec["mailing_address"], "i": rid})
    rig.db.commit()
    return job, rid


def hold(rig, rid):  # noqa: F811
    rig.db.execute(text("UPDATE results SET enrichment_data = (enrichment_data::jsonb || CAST(:h AS jsonb))::json "
                        "WHERE id = :i"), {"h": json.dumps({DELIVERY_EXCLUDED_KEY: NOT_QUALIFIED}), "i": rid})
    rig.db.commit()


def verify(rig, rid):  # noqa: F811
    """The daily owner recheck found the owner."""
    good = snoho()["enrichment_data"]["owner_evidence"]
    rig.db.execute(text("UPDATE results SET enrichment_data = (enrichment_data::jsonb || CAST(:h AS jsonb))::json "
                        "WHERE id = :i"), {"h": json.dumps({"owner_evidence": good}), "i": rid})
    rig.db.commit()


@BOTH_WAYS
async def test_one_notice_is_charged_once(rig, first, second):  # noqa: F811
    job, charged = rig.deliver(first, [notice(first, A)], county="snohomish")
    assert charged == 1
    again, (rid,) = rig.run(second, [notice(second, f" {A.lower()} ")], county="snohomish")
    assert rig.settle(again, second) == (1, 0)
    assert rig.finish(again) == 0
    assert rig.row(rid) == (True, "prior_run", job, "same_filing")


async def test_off_by_default_charges_each_type(rig, monkeypatch):  # noqa: F811
    assert type(settings).model_fields["SNOHOMISH_NOTICE_ONE_CHARGE"].default is False
    monkeypatch.setattr(settings, "SNOHOMISH_NOTICE_ONE_CHARGE", False)
    assert not king_filings.applies_to("snohomish", "WA", PF)
    assert rig.deliver(PF, [notice(PF, A)], county="snohomish")[1] == 1
    assert rig.deliver(TS_SALE, [notice(TS_SALE, A)], county="snohomish")[1] == 1


@BOTH_WAYS
async def test_another_notice_on_the_property_is_its_own_charge(rig, first, second):  # noqa: F811
    rig.deliver(first, [notice(first, A)], county="snohomish")
    assert rig.deliver(second, [notice(second, B)], county="snohomish")[1] == 1


@BOTH_WAYS
async def test_a_notice_with_no_sale_number_is_told_by_its_deed_and_auction_day(rig, first, second):  # noqa: F811
    ref = "REF-202206290618"
    rig.deliver(first, [notice(first, ref)], county="snohomish")
    assert rig.deliver(second, [notice(second, ref)], county="snohomish")[1] == 0
    later = notice(second, ref, auction=date(2028, 3, 3), parcel="9999999999", address="1 FILING ST")
    assert rig.deliver(second, [later], county="snohomish")[1] == 1, "the loan was foreclosed on again"


async def test_a_deed_number_without_an_auction_day_is_not_matched(rig):  # noqa: F811
    row = {"auction": None}
    rig.deliver(PF, [notice(PF, "REF-202206290618", **row)], county="snohomish")
    assert rig.deliver(TS_SALE, [notice(TS_SALE, "REF-202206290618", **row)], county="snohomish")[1] == 1


@pytest.mark.parametrize("ts", ["APN-00408100001500", "", None])
async def test_a_notice_without_a_real_sale_number_is_not_matched(rig, ts):  # noqa: F811
    rig.deliver(PF, [notice(PF, ts)], county="snohomish")
    assert rig.deliver(TS_SALE, [notice(TS_SALE, ts)], county="snohomish")[1] == 1


async def test_a_charge_from_before_the_switch_counts(rig, monkeypatch):  # noqa: F811
    monkeypatch.setattr(settings, "SNOHOMISH_NOTICE_ONE_CHARGE", False)
    rig.deliver(PF, [notice(PF, A)], county="snohomish")
    monkeypatch.setattr(settings, "SNOHOMISH_NOTICE_ONE_CHARGE", True)
    assert rig.deliver(TS_SALE, [notice(TS_SALE, A)], county="snohomish")[1] == 0


@BOTH_WAYS
async def test_a_purged_charge_is_remembered_by_its_number_only(rig, first, second):  # noqa: F811
    job, _ = rig.deliver(first, [notice(first, A)], county="snohomish")
    rig.purge(job)
    assert rig.deliver(second, [notice(second, A)], county="snohomish")[1] == 0
    rig.db.execute(text("DELETE FROM king_filing_deliveries WHERE user_id = :u"), {"u": rig.uid})
    rig.db.commit()
    assert rig.deliver(second, [notice(second, B)], county="snohomish")[1] == 1, "nothing says it is the same notice"


@BOTH_WAYS
async def test_a_corrected_address_is_still_the_same_notice(rig, first, second):  # noqa: F811
    rig.deliver(first, [notice(first, A)], county="snohomish")
    assert rig.deliver(second, [notice(second, A, address="1 FILING STREET")], county="snohomish")[1] == 0


async def test_the_same_number_elsewhere_is_never_matched(rig, monkeypatch):  # noqa: F811
    monkeypatch.setattr(settings, "KING_FILING_ID_DEDUP", True)
    rig.deliver(TS_SALE, [notice(TS_SALE, A)], county="king")
    rig.deliver(TS_SALE, [notice(TS_SALE, A)], county="pierce")
    assert rig.deliver(PF, [notice(PF, A)], county="snohomish")[1] == 1
    assert not king_filings.applies_to("snohomish", "WA", "tax_delinquent")
    assert not king_filings.applies_to("snohomish", "OR", PF)


@BOTH_WAYS
async def test_a_held_lead_nobody_paid_for_hides_nothing(rig, first, second, late):  # noqa: F811
    """The first run held the notice; the second charges it; the first is then never charged."""
    job, rid = strict(rig, first, evidence="review")
    rig.settle(job, first)
    hold(rig, rid)
    assert rig.finish(job) == 0
    again, other = strict(rig, second)
    assert rig.settle(again, second) == (0, 0)
    assert rig.finish(again) == 1
    verify(rig, rid)
    assert late()["delivered"] == 0
    assert rig.row(rid)[:2] == (True, "superseded")
    assert not rig.row(other).is_duplicate


@BOTH_WAYS
async def test_of_two_runs_at_once_one_is_charged(rig, first, second, late):  # noqa: F811
    waiting, rid = strict(rig, first)
    winner, _ = strict(rig, second)
    assert rig.settle(waiting, first) == (1, 0)
    assert rig.finish(waiting) == 0
    assert late()["delivered"] == 0, "the other run is still going"
    rig.settle(winner, second)
    assert rig.finish(winner) == 1
    assert late()["delivered"] == 0
    assert rig.row(rid).rule == "same_filing"


@pytest.mark.parametrize("how", ["failed", "held"])
@BOTH_WAYS
async def test_the_waiting_lead_is_charged_when_the_other_run_does_not(rig, first, second, how, late):  # noqa: F811
    waiting, rid = strict(rig, first)
    other, held = strict(rig, second, evidence="review" if how == "held" else "verified")
    assert rig.settle(waiting, first) == (1, 0)
    rig.finish(waiting)
    if how == "failed":
        rig.db.execute(text("UPDATE jobs SET status = 'failed' WHERE id = :j"), {"j": other})
        rig.db.commit()
    else:
        rig.settle(other, second)
        hold(rig, held)
        assert rig.finish(other) == 0
    assert late()["delivered"] == 1
    assert rig.row(rid)[:2] == (False, None)
    verify(rig, held)
    assert late()["delivered"] == 0, "the notice was charged once already"


async def test_a_waiting_lead_with_an_unverified_owner_stays_held(rig, late):  # noqa: F811
    waiting, rid = strict(rig, PF, evidence="review")
    other, _ = strict(rig, TS_SALE)
    rig.settle(waiting, PF)
    rig.finish(waiting)
    rig.db.execute(text("UPDATE jobs SET status = 'failed' WHERE id = :j"), {"j": other})
    rig.db.commit()
    assert late()["delivered"] == 0
    assert rig.db.execute(text("SELECT enrichment_data->>:k FROM results WHERE id = :i"),
                          {"k": DELIVERY_EXCLUDED_KEY, "i": rid}).scalar() == NOT_QUALIFIED
    verify(rig, rid)
    assert late()["delivered"] == 1


async def test_a_retry_after_switching_off_forgets_the_mark(rig, monkeypatch):  # noqa: F811
    rig.deliver(PF, [notice(PF, A)], county="snohomish")
    job, (rid,) = rig.run(TS_SALE, [notice(TS_SALE, A)], county="snohomish")
    rig.settle(job, TS_SALE)
    monkeypatch.setattr(settings, "SNOHOMISH_NOTICE_ONE_CHARGE", False)
    assert king_filings.is_filing_run("snohomish", "WA", TS_SALE)
    king_filings.reset_marks(rig.db, job, rig.uid)
    rig.db.commit()
    assert rig.row(rid) == (False, None, None, None)


@BOTH_WAYS
async def test_a_waiting_lead_is_settled_after_the_rule_is_switched_off(rig, first, second, late, monkeypatch):  # noqa: F811
    waiting, rid = strict(rig, first)
    other, _ = strict(rig, second)
    rig.settle(waiting, first)
    rig.finish(waiting)
    monkeypatch.setattr(settings, "SNOHOMISH_NOTICE_ONE_CHARGE", False)
    assert late()["delivered"] == 0, "the other run is still going"
    rig.db.execute(text("UPDATE jobs SET status = 'failed' WHERE id = :j"), {"j": other})
    rig.db.commit()
    assert late()["delivered"] == 1
    assert rig.row(rid)[:2] == (False, None)


async def test_a_waiting_lead_is_shown_as_held_while_late_delivery_is_off(rig, late, monkeypatch):  # noqa: F811
    for switch in ("CV", "NO_ADDRESS", "SNOHOMISH", "KING_TAX", "KING_STRICT"):
        monkeypatch.setattr(settings, f"{switch}_LATE_DELIVERY_ENABLED", False)
    waiting, rid = strict(rig, PF)
    other, _ = strict(rig, TS_SALE)
    rig.settle(waiting, PF)
    rig.finish(waiting)
    rig.db.execute(text("UPDATE jobs SET status = 'failed' WHERE id = :j"), {"j": other})
    rig.db.commit()
    assert late()["delivered"] == 0
    assert not rig.row(rid).is_duplicate
    monkeypatch.setattr(settings, "SNOHOMISH_LATE_DELIVERY_ENABLED", True)
    assert late()["delivered"] == 1
