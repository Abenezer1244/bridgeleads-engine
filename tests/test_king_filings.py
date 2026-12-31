"""King filing rules (src/workers/tasks_helpers/king_filings.py), on real Postgres.

Item 6: one recorder filing is never charged as both probate and death certificate.
Item 7: a later filing on a delivered property is delivered, told apart by its number; the
same filing under a corrected parcel is not charged again. Both are off by default.
"""
from __future__ import annotations

import json
import uuid
from datetime import date

import pytest
from sqlalchemy import text

from src.api.lead_actionability import actionable_sql
from src.config import settings
from src.workers.property_identity import legacy_strong_signature
from src.workers.tasks_helpers import claim_scope, king_filings

PARCEL, ADDRESS = "1234567890", "1 FILING ST"


@pytest.fixture
def both_on(monkeypatch):
    monkeypatch.setattr(settings, "KING_DEATH_FILING_ONE_CLAIM", True)
    monkeypatch.setattr(settings, "KING_FILING_ID_DEDUP", True)


class Rig:
    """Runs of one account, through the real claim step."""

    def __init__(self, db, uid):
        self.db, self.uid = db, uid

    def run(self, record_type, rows, *, status="running", county="king"):
        """rows: (filing number, recorded date) or a dict of overrides. Claims each property
        as tasks.py does, so a second run of the type reads `prior_run`."""
        cfg, job = str(uuid.uuid4()), str(uuid.uuid4())
        self.db.execute(text(
            "INSERT INTO scraper_configs (id, user_id, name, county, state, record_type, fields, enrichment, "
            "schedule, deliver) VALUES (:c, :u, 'k', :county, 'WA', :rt, '[]', '[]', '{}', '{}')"),
            {"c": cfg, "u": self.uid, "county": county, "rt": record_type})
        self.db.execute(text(
            "INSERT INTO jobs (id, user_id, scraper_config_id, status, trigger, page_current, page_total, "
            "record_count, billed_count, reserved_count) VALUES (:j, :u, :c, :s, 'manual', 0, 0, 0, 0, 0)"),
            {"j": job, "u": self.uid, "c": cfg, "s": status})
        ids = []
        for spec in rows:
            if not isinstance(spec, dict):
                spec = {"doc": {"instrument_number": spec[0]}, "day": spec[1]}
            rid, parcel = str(uuid.uuid4()), spec.get("parcel", PARCEL)
            address = spec.get("address", ADDRESS)
            self.db.execute(text(
                "INSERT INTO results (id, job_id, user_id, is_duplicate, party_name, property_address, parcel_id, "
                "date_recorded, auction_date, dedup_hash, enrichment_data, skip_trace_status) VALUES "
                "(:i, :j, :u, false, 'A PERSON', :a, :p, :d, :ad, :h, CAST(:e AS json), 'not_attempted')"),
                {"i": rid, "j": job, "u": self.uid, "a": address, "p": parcel, "d": spec.get("day"),
                 "ad": spec.get("auction"), "h": legacy_strong_signature(parcel, address),
                 "e": json.dumps(spec["doc"])})
            ids.append(rid)
        self.claim(job, record_type)
        return job, ids

    def claim(self, job, record_type):
        rows = self.db.execute(text("SELECT id, dedup_hash, parcel_id, property_address FROM results "
                                    "WHERE job_id = :j ORDER BY id"), {"j": job}).fetchall()
        claim_scope.insert_claims(self.db, job_id=job, user_id=self.uid, record_type=record_type, rows=rows)
        self.db.execute(text(
            "UPDATE results r SET is_duplicate = true, duplicate_reason = 'prior_run' WHERE r.job_id = :j AND NOT "
            "EXISTS (SELECT 1 FROM delivered_records d WHERE d.first_job_id = r.job_id AND d.dedup_hash = r.dedup_hash)"),
            {"j": job})
        self.db.commit()
        from src.workers.tasks_helpers.dedup import collapse_same_run_siblings
        collapse_same_run_siblings(self.db, job, self.uid, record_type)
        self.db.commit()

    def settle(self, job, record_type):
        """The two steps tasks.py runs before the plan cap, in its order."""
        self.transfer(job, record_type)
        return king_filings.settle_filings(self.db, job, self.uid, record_type)

    def transfer(self, job, record_type):
        from src.workers.tasks_helpers.dedup import transfer_undelivered_claims

        transfer_undelivered_claims(self.db, job, self.uid, record_type)

    def finish(self, job):
        """What finalize does in the charge's transaction; returns the rows it charges."""
        self.db.execute(text("UPDATE jobs SET status = 'done', billing_applied_at = now() WHERE id = :j"), {"j": job})
        king_filings.record_charged(self.db, job, self.uid)
        self.db.commit()
        return self.leads(job)

    def deliver(self, record_type, rows, **kw):
        job, _ = self.run(record_type, rows, **kw)
        if king_filings.applies_to(kw.get("county", "king"), "WA", record_type):
            self.settle(job, record_type)
        else:
            self.transfer(job, record_type)
        return job, self.finish(job)

    def leads(self, job):
        return self.db.execute(text("SELECT count(*) FROM results r WHERE job_id = :j AND NOT is_duplicate "
                                    f"AND {actionable_sql('r')}"),
                               {"j": job}).scalar()

    def row(self, rid):
        return self.db.execute(text("SELECT is_duplicate, duplicate_reason, duplicate_source_job_id::text AS src, "
                                    "enrichment_data->>'filing_rule' AS rule FROM results WHERE id = :i"),
                               {"i": rid}).one()

    def purge(self, job):
        self.db.execute(text("DELETE FROM results WHERE job_id = :j"), {"j": job})
        self.db.commit()


@pytest.fixture
async def rig(business_user):
    from src.db.session import rls_sync_session

    with rls_sync_session(str(business_user.id)) as db:
        yield Rig(db, str(business_user.id))
        db.rollback()


# ── Item 6 ──────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("first, second", [("probate", "death_certificate"), ("death_certificate", "probate")])
async def test_one_filing_is_not_charged_under_both_types(rig, both_on, first, second):
    job, charged = rig.deliver(first, [("20261201000001", "12/01/2026")])
    assert charged == 1
    again, ids = rig.run(second, [("20261201000001", "12/01/2026")])
    assert rig.settle(again, second) == (1, 0)
    assert rig.finish(again) == 0
    assert rig.row(ids[0]) == (True, "prior_run", job, "same_filing")


async def test_both_switches_are_off_by_default(rig):
    assert (settings.KING_DEATH_FILING_ONE_CLAIM, settings.KING_FILING_ID_DEDUP) == (False, False)
    assert not king_filings.applies_to("king", "WA", "probate")
    rig.deliver("probate", [("20261201000001", "12/01/2026")])
    assert rig.deliver("death_certificate", [("20261201000001", "12/01/2026")])[1] == 1, "today's behaviour"
    assert rig.db.execute(text("SELECT count(*) FROM king_filing_deliveries WHERE user_id = :u"),
                          {"u": rig.uid}).scalar() == 0


async def test_the_two_recorder_readers_name_one_filing(rig, both_on):
    """The JSON reader stores instrument_number, the page reader recording_number."""
    rig.deliver("probate", [("20261201000001", "12/01/2026")])
    again, _ = rig.run("death_certificate", [{"doc": {"recording_number": "2026-1201000001"}, "day": "12/01/2026"}])
    assert rig.settle(again, "death_certificate") == (1, 0)


async def test_another_filing_on_the_property_is_still_its_own_lead(rig, both_on):
    rig.deliver("probate", [("20261201000001", "12/01/2026")])
    assert rig.deliver("death_certificate", [("20261202000002", "12/02/2026")])[1] == 1


async def test_a_filing_the_first_run_combined_counts_as_charged(rig, both_on):
    """Two filings on one property are one charge, which covers both."""
    rig.deliver("probate", [("20261201000001", "12/01/2026"), ("20261202000002", "12/02/2026")])
    again, _ = rig.run("death_certificate", [("20261202000002", "12/02/2026")])
    assert rig.settle(again, "death_certificate") == (1, 0)


async def test_the_uncharged_filing_of_a_group_takes_the_lead(rig, both_on):
    rig.deliver("probate", [("20261201000001", "12/01/2026")])
    again, ids = rig.run("death_certificate", [("20261201000001", "12/01/2026"), ("20261203000003", "12/03/2026")])
    assert rig.settle(again, "death_certificate") == (0, 0)
    assert rig.finish(again) == 1
    assert (rig.row(ids[0]).is_duplicate, rig.row(ids[1]).is_duplicate) == (True, False)


async def test_a_filing_nobody_was_charged_for_is_not_hidden(rig, both_on):
    """The first run failed unbilled: its filing is free."""
    job, _ = rig.run("probate", [("20261201000001", "12/01/2026")])
    rig.db.execute(text("UPDATE jobs SET status = 'failed' WHERE id = :j"), {"j": job})
    rig.db.commit()
    assert rig.deliver("death_certificate", [("20261201000001", "12/01/2026")])[1] == 1


async def test_of_two_unfinished_runs_exactly_one_keeps_the_filing(rig, both_on):
    a, _ = rig.run("probate", [("20261201000001", "12/01/2026")])
    b, _ = rig.run("death_certificate", [("20261201000001", "12/01/2026")])
    rig.settle(a, "probate")
    rig.settle(b, "death_certificate")
    assert rig.finish(a) + rig.finish(b) == 1


async def test_the_charge_is_remembered_after_the_rows_are_purged(rig, both_on):
    job, _ = rig.deliver("probate", [("20261201000001", "12/01/2026")])
    rig.purge(job)
    again, _ = rig.run("death_certificate", [("20261201000001", "12/01/2026")])
    assert rig.settle(again, "death_certificate") == (1, 0)


async def test_a_charge_from_before_the_switch_whose_rows_are_gone(rig, monkeypatch, both_on):
    """Only the claim is left: a filing recorded before it may be the one charged; one
    recorded after it cannot be."""
    job, _ = rig.deliver("probate", [("20250101000001", "01/01/2025")])
    rig.db.execute(text("DELETE FROM king_filing_deliveries WHERE user_id = :u"), {"u": rig.uid})
    rig.db.execute(text("UPDATE delivered_records SET first_delivered_at = '2025-01-10' WHERE first_job_id = :j"),
                   {"j": job})
    rig.purge(job)
    old, _ = rig.run("death_certificate", [("20250101000001", "01/01/2025")])
    assert rig.settle(old, "death_certificate") == (1, 0)
    rig.finish(old)
    assert rig.deliver("death_certificate", [("20261201000009", "12/01/2026")])[1] == 1


async def test_another_county_is_never_touched(rig, both_on):
    assert not king_filings.applies_to("pierce", "WA", "probate")
    assert not king_filings.applies_to("king", "OR", "probate")
    rig.deliver("probate", [("20261201000001", "12/01/2026")], county="pierce")
    assert rig.deliver("death_certificate", [("20261201000001", "12/01/2026")])[1] == 1, "not King's filing"


# ── Item 7 ──────────────────────────────────────────────────────────────────────────────


async def test_a_new_filing_on_a_delivered_property_is_delivered_once(rig, both_on):
    rig.deliver("pre_foreclosure", [("20260101000001", "01/01/2026")])
    job, ids = rig.run("pre_foreclosure", [("20260601000002", "06/01/2026")])
    assert rig.row(ids[0]).is_duplicate, "the property rule alone hides it"
    assert rig.settle(job, "pre_foreclosure") == (0, 1)
    assert rig.finish(job) == 1
    assert rig.deliver("pre_foreclosure", [("20260601000002", "06/01/2026")])[1] == 0, "only once"
    assert rig.deliver("pre_foreclosure", [("20260101000001", "01/01/2026")])[1] == 0, "nor the first again"


async def test_without_the_switch_the_new_filing_stays_hidden(rig, monkeypatch):
    monkeypatch.setattr(settings, "KING_DEATH_FILING_ONE_CLAIM", True)
    rig.deliver("probate", [("20260101000001", "01/01/2026")])
    assert rig.deliver("probate", [("20260601000002", "06/01/2026")])[1] == 0


@pytest.mark.parametrize("row", [
    ("20251201000009", "12/01/2025"),                              # older than what was charged
    {"doc": {"source": "king_landmark_json"}, "day": "06/01/2026"},  # no filing number
    ("20260601000002", None),                                      # no date
])
async def test_what_cannot_be_shown_to_be_new_stays_hidden(rig, both_on, row):
    rig.deliver("probate", [("20260101000001", "01/01/2026")])
    assert rig.deliver("probate", [row])[1] == 0


async def test_a_new_filing_already_charged_as_the_other_type_is_not_new(rig, monkeypatch):
    """With item 6 off, item 7 still never adds a second charge for one filing."""
    monkeypatch.setattr(settings, "KING_FILING_ID_DEDUP", True)
    rig.deliver("probate", [("20260101000001", "01/01/2026")])
    rig.deliver("death_certificate", [("20260601000002", "06/01/2026")])
    assert rig.deliver("probate", [("20260601000002", "06/01/2026")])[1] == 0


async def test_a_corrected_parcel_is_not_a_second_charge(rig, both_on):
    rig.deliver("probate", [("20260101000001", "01/01/2026")])
    again, _ = rig.run("probate", [{"doc": {"instrument_number": "20260101000001"}, "day": "01/01/2026",
                                   "parcel": "9876543210"}])
    assert rig.settle(again, "probate") == (1, 0)


async def test_one_filing_on_two_parcels_is_two_leads(rig, both_on):
    doc = {"instrument_number": "20260101000001"}
    second = {"doc": doc, "day": "01/01/2026", "parcel": "9876543210", "address": None}
    # The second parcel had no address yet, so only the first was charged.
    assert rig.deliver("probate", [{"doc": doc, "day": "01/01/2026"}, second])[1] == 1
    assert rig.deliver("probate", [{**second, "address": "2 FILING ST"}])[1] == 1


@pytest.mark.parametrize("second, delivered", [
    ({"ts_number": "WA-26-2"}, 1), ({"ts_number": "WA-26-1"}, 0), ({"ts_number": "REF-20260101000001"}, 0)])
async def test_a_trustee_sale_is_told_apart_by_its_sale_number(rig, both_on, second, delivered):
    """A postponed sale keeps its number; a number the parser made up proves nothing."""
    def sale(src, day):
        return {"doc": {"nts_source": src}, "day": "01/01/2026", "auction": day}
    rig.deliver("trustee_sale", [sale({"ts_number": "WA-26-1"}, date(2027, 1, 8))])
    assert rig.deliver("trustee_sale", [sale(second, date(2027, 6, 4))])[1] == delivered


async def test_a_code_case_number_belongs_to_its_city(rig, both_on):
    def case(source, number, day):
        return {"doc": {"source": source, "case_number": number}, "day": day}
    rig.deliver("code_violation", [case("king_bellevue", "26-1", "01/01/2026")])
    assert rig.deliver("code_violation", [case("king_bellevue", "26-1", "02/01/2026")])[1] == 0
    assert rig.deliver("code_violation", [case("king_burien", "26-1", "02/01/2026")])[1] == 1


async def test_tax_is_a_balance_not_a_filing(both_on):
    assert not king_filings.applies_to("king", "WA", "tax_delinquent")


async def test_a_retried_attempt_decides_again(rig, both_on):
    """The run that held the filing failed after hiding this one; the retry gets it."""
    holder, _ = rig.run("probate", [("20261201000001", "12/01/2026")])
    rig.settle(holder, "probate")
    job, ids = rig.run("death_certificate", [("20261201000001", "12/01/2026")])
    assert rig.settle(job, "death_certificate") == (1, 0)
    rig.db.execute(text("UPDATE jobs SET status = 'failed' WHERE id = :j"), {"j": holder})
    king_filings.reset_marks(rig.db, job, rig.uid)
    rig.db.commit()
    assert rig.row(ids[0]) == (False, None, None, None)
    assert rig.settle(job, "death_certificate") == (0, 0)


async def test_a_retry_puts_a_promoted_filing_back_first(rig, both_on):
    rig.deliver("probate", [("20260101000001", "01/01/2026")])
    job, ids = rig.run("probate", [("20260601000002", "06/01/2026")])
    rig.settle(job, "probate")
    king_filings.reset_marks(rig.db, job, rig.uid)
    rig.db.commit()
    assert rig.row(ids[0])[:2] == (True, "prior_run")
    assert rig.settle(job, "probate") == (0, 1)


# ── Late delivery ───────────────────────────────────────────────────────────────────────


def _hold(rig, rid):
    """What the plan cap does to a row with no address; then a sweep found one."""
    rig.db.execute(text("UPDATE results SET enrichment_data = (enrichment_data::jsonb || "
                        "'{\"delivery_excluded_reason\": \"no_address\"}')::json WHERE id = :i"), {"i": rid})
    rig.db.commit()


@pytest.fixture
def late(monkeypatch):
    from src.workers import cv_late_delivery

    monkeypatch.setattr(settings, "NO_ADDRESS_LATE_DELIVERY_ENABLED", True)
    monkeypatch.setattr(cv_late_delivery, "_after_delivery", dict)
    return cv_late_delivery.deliver_completed_held_rows


async def test_a_held_new_filing_is_delivered_late_once(rig, both_on, late):
    rig.deliver("probate", [("20260101000001", "01/01/2026")])
    job, ids = rig.run("probate", [("20260601000002", "06/01/2026")])
    assert rig.settle(job, "probate") == (0, 1)
    _hold(rig, ids[0])
    assert rig.finish(job) == 0
    assert late()["delivered"] == 1
    assert late()["delivered"] == 0
    assert rig.deliver("probate", [("20260601000002", "06/01/2026")])[1] == 0


async def test_a_held_row_whose_filing_was_charged_meanwhile_is_never_charged(rig, both_on, late):
    job, ids = rig.run("probate", [("20260601000002", "06/01/2026")])
    rig.settle(job, "probate")
    _hold(rig, ids[0])
    rig.finish(job)
    assert rig.deliver("death_certificate", [("20260601000002", "06/01/2026")])[1] == 1
    assert late()["delivered"] == 0
    assert rig.row(ids[0])[:2] == (True, "superseded")


async def test_a_held_row_waits_for_an_unfinished_run_with_its_filing(rig, both_on, late):
    job, ids = rig.run("probate", [("20260601000002", "06/01/2026")])
    rig.settle(job, "probate")
    _hold(rig, ids[0])
    rig.finish(job)
    other, _ = rig.run("death_certificate", [("20260601000002", "06/01/2026")])
    rig.settle(other, "death_certificate")
    assert late()["delivered"] == 0
    assert not rig.row(ids[0]).is_duplicate, "still held, asked again next tick"
    rig.db.execute(text("UPDATE jobs SET status = 'failed' WHERE id = :j"), {"j": other})
    rig.db.commit()
    assert late()["delivered"] == 1


async def test_the_loser_of_a_collision_is_delivered_when_the_winner_fails(rig, both_on, late):
    loser, ids = rig.run("probate", [("20260601000002", "06/01/2026")])
    winner, _ = rig.run("death_certificate", [("20260601000002", "06/01/2026")])
    assert rig.settle(loser, "probate") == (1, 0)
    assert rig.finish(loser) == 0
    assert late()["delivered"] == 0, "the other run is still going"
    rig.db.execute(text("UPDATE jobs SET status = 'failed' WHERE id = :j"), {"j": winner})
    rig.db.commit()
    assert late()["delivered"] == 1
    assert rig.row(ids[0])[:2] == (False, None)
    assert late()["delivered"] == 0


async def test_the_loser_of_a_collision_stays_hidden_when_the_winner_charges(rig, both_on, late):
    loser, ids = rig.run("probate", [("20260601000002", "06/01/2026")])
    winner, _ = rig.run("death_certificate", [("20260601000002", "06/01/2026")])
    rig.settle(loser, "probate")
    rig.finish(loser)
    rig.settle(winner, "death_certificate")
    assert rig.finish(winner) == 1
    assert late()["delivered"] == 0
    assert rig.row(ids[0])[:2] == (True, "prior_run") and rig.row(ids[0]).rule == "same_filing"


async def test_a_new_filing_lost_to_a_failed_run_is_delivered_late(rig, both_on, late):
    rig.deliver("probate", [("20260101000001", "01/01/2026")])
    a, _ = rig.run("probate", [("20260601000002", "06/01/2026")])
    b, ids = rig.run("probate", [("20260601000002", "06/01/2026")])
    assert (rig.settle(a, "probate"), rig.settle(b, "probate")) == ((0, 1), (0, 0))
    rig.finish(b)
    rig.db.execute(text("UPDATE jobs SET status = 'failed' WHERE id = :j"), {"j": a})
    rig.db.commit()
    assert late()["delivered"] == 1
    assert not rig.row(ids[0]).is_duplicate


async def test_a_held_new_filing_overtaken_by_a_newer_one_is_not_charged(rig, both_on, late):
    rig.deliver("probate", [("20260101000001", "01/01/2026")])
    job, ids = rig.run("probate", [("20260601000002", "06/01/2026")])
    rig.settle(job, "probate")
    _hold(rig, ids[0])
    rig.finish(job)
    assert rig.deliver("probate", [("20260901000003", "09/01/2026")])[1] == 1
    assert late()["delivered"] == 0


async def test_a_replacement_held_for_its_address_is_found_later(rig, both_on, late):
    rig.deliver("probate", [("20261201000001", "12/01/2026")])
    job, ids = rig.run("death_certificate", [("20261201000001", "12/01/2026"), ("20261203000003", "12/03/2026")])
    rig.settle(job, "death_certificate")
    _hold(rig, ids[1])
    rig.finish(job)
    assert late()["delivered"] == 1


async def test_switched_off_a_promoted_row_is_not_even_looked_at(rig, both_on, late, monkeypatch):
    rig.deliver("probate", [("20260101000001", "01/01/2026")])
    job, ids = rig.run("probate", [("20260601000002", "06/01/2026")])
    rig.settle(job, "probate")
    _hold(rig, ids[0])
    rig.finish(job)
    monkeypatch.setattr(settings, "KING_FILING_ID_DEDUP", False)
    assert late()["candidates"] == 0


async def test_the_ledger_keeps_every_parcel_of_a_filing(rig, both_on):
    doc = {"instrument_number": "20260101000001"}
    rig.deliver("probate", [{"doc": doc, "day": "01/01/2026"},
                            {"doc": doc, "day": "01/01/2026", "parcel": "9876543210", "address": "2 FILING ST"}])
    assert rig.db.execute(text("SELECT count(*) FROM king_filing_deliveries WHERE user_id = :u"),
                          {"u": rig.uid}).scalar() == 2


async def test_a_newer_known_charge_does_not_clear_an_unknown_old_one(rig, both_on):
    job, _ = rig.deliver("probate", [("20250101000001", "01/01/2025")])
    rig.db.execute(text("DELETE FROM king_filing_deliveries WHERE user_id = :u"), {"u": rig.uid})
    rig.db.execute(text("UPDATE delivered_records SET first_delivered_at = '2025-01-10' WHERE first_job_id = :j"),
                   {"j": job})
    rig.purge(job)
    assert rig.deliver("probate", [("20260601000002", "06/01/2026")])[1] == 1
    assert rig.deliver("death_certificate", [("20250101000001", "01/01/2025")])[1] == 0


async def test_the_mark_is_never_shown():
    from src.api.schemas import INTERNAL_ENRICHMENT_KEYS

    assert king_filings.RULE_KEY in INTERNAL_ENRICHMENT_KEYS


async def test_a_new_filing_is_delivered_late_after_the_first_lead_was_purged(rig, both_on, late):
    """The claim stands with no row left to point at; the new filing is still its own lead."""
    first, _ = rig.deliver("probate", [("20260101000001", "01/01/2026")])
    job, ids = rig.run("probate", [("20260601000002", "06/01/2026")])
    rig.settle(job, "probate")
    _hold(rig, ids[0])
    rig.finish(job)
    rig.purge(first)
    assert late()["delivered"] == 1


async def test_a_sibling_held_up_by_a_failed_run_is_not_lost_behind_a_charged_lead(rig, both_on, late):
    a, b = ("20260601000001", "06/01/2026"), ("20260601000002", "06/01/2026")
    rig.deliver("death_certificate", [a])
    other, _ = rig.run("death_certificate", [b])
    assert rig.settle(other, "death_certificate") == (0, 1)
    job, ids = rig.run("probate", [a, b])
    rig.settle(job, "probate")
    assert rig.finish(job) == 0
    assert late()["delivered"] == 0, "the other run is still going"
    rig.db.execute(text("UPDATE jobs SET status = 'failed' WHERE id = :j"), {"j": other})
    rig.db.commit()
    assert late()["delivered"] == 1
    assert (rig.row(ids[0]).is_duplicate, rig.row(ids[1]).is_duplicate) == (True, False)
