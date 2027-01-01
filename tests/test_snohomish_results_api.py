"""Snohomish strict holds through the real Results endpoint (phase 2c).

A held snohomish_v1 row must serialize (owner_pending / owner_not_on_record are API
reason codes), show the reasons frozen with its hold rather than live ones, and the
Held back tab must list an unqualified prior-run copy that the run breakdown counts as
not qualified, so the tab and the count agree. Real DB, real endpoints, no mocks.
"""
import uuid
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from sqlalchemy import text

from src.api.lead_qualification import party_fingerprint, stamp_snohomish
from src.api.run_breakdown import PARTITION_SQL
from tests.test_lead_qualification_worker import AFTER_RULE, _config, _hold, _job, _row

PARTY = "JANE DOE"


def _strict(pin: str, match: str | None, **kw) -> dict:
    ed = stamp_snohomish({"account_number": pin}, "tax_delinquent")
    if match is not None:
        ed["owner_evidence"] = {"source": "snohomish_owner_roll", "pin": pin,
                                "party_fp": party_fingerprint(PARTY), "match": match}
    row = {"party_name": PARTY, "parcel_id": pin,
           "property_address": "1 STRICT AVE, EVERETT, WA 98201",
           "mailing_address": "PO BOX 1, EVERETT, WA 98201",
           "delinquent_amount": Decimal("1059.02"), "delinquent_bill_year": datetime.now(UTC).year - 1,  # the 18-month cap hides older
           "date_recorded": "2025-01-01", "source_fingerprint": uuid.uuid4().hex,
           "enrichment_data": ed}
    row.update(kw)
    return row


def _pin() -> str:
    return f"{90_000_000_000_000 + uuid.uuid4().int % 9_000_000_000_000:014d}"


async def _results(client, job_id, token, **params) -> dict:
    resp = await client.get(f"/jobs/{job_id}/results", params=params,
                            headers={"Authorization": f"Bearer {token}"})
    assert resp.status_code == 200, resp.text
    return resp.json()


@pytest.mark.asyncio
async def test_the_held_back_tab_lists_strict_holds_with_frozen_reasons(
        client, db, business_user, business_token):
    cfg = await _config(db, business_user, record_type="tax_delinquent")
    await db.execute(text("UPDATE scraper_configs SET county = 'snohomish' WHERE id = :i"),
                     {"i": cfg.id})
    job = await _job(db, business_user, cfg, status="done", billed_at=AFTER_RULE,
                     export_key=f"exports/{uuid.uuid4()}.csv", record_count=0, billed_count=0)
    uid = business_user.id
    good = await _row(db, job, uid, _strict(_pin(), "verified"))
    conflict = await _row(db, job, uid, _strict(_pin(), "mismatch"))
    not_on_record = await _row(db, job, uid, _strict(_pin(), "absent"))
    pending = await _row(db, job, uid, _strict(_pin(), None))
    # An unqualified copy of a lead an earlier run holds the claim for.
    copy = await _row(db, job, uid, _strict(_pin(), "mismatch"),
                      is_duplicate=True, duplicate_reason="prior_run")
    assert await _hold(db, job, uid) == 3

    # The evidence changes after the hold: the page keeps saying why the run held it.
    await db.execute(text(
        "UPDATE results SET enrichment_data = (enrichment_data::jsonb "
        "#- '{owner_evidence}')::json WHERE id = :i"), {"i": conflict})
    await db.commit()

    body = await _results(client, job, business_token, category="not_qualified")
    by_id = {r["id"]: r for r in body["items"]}
    assert set(by_id) == {conflict, not_on_record, pending, copy}
    assert body["total"] == body["not_qualified_count"] == 4
    assert by_id[conflict]["qualification_reasons"] == ["owner_conflict"]       # frozen
    assert by_id[conflict]["qualification_state"] == "enrichment_pending"       # live
    assert by_id[not_on_record]["qualification_reasons"] == ["owner_not_on_record"]
    assert by_id[not_on_record]["qualification_state"] == "not_qualified"
    assert by_id[pending]["qualification_reasons"] == ["owner_pending"]
    assert by_id[copy]["qualification_reasons"] == ["owner_conflict"]           # live: no hold
    # The run breakdown counts exactly the rows the tab lists.
    buckets = dict((await db.execute(PARTITION_SQL, {"jid": job, "uid": str(uid)})).all())
    assert buckets == {"new": 1, "not_qualified": 4}
    # The verified lead is the one new lead; the copy is not "already delivered".
    assert [r["id"] for r in (await _results(client, job, business_token))["items"]] == [good]
    assert (await _results(client, job, business_token,
                           category="already_delivered"))["items"] == []


@pytest.mark.asyncio
async def test_a_frozen_record_of_another_policy_is_not_shown(
        client, db, business_user, business_token):
    cfg = await _config(db, business_user, record_type="tax_delinquent")
    job = await _job(db, business_user, cfg, status="done", billed_at=AFTER_RULE,
                     export_key=f"exports/{uuid.uuid4()}.csv", record_count=0, billed_count=0)
    row = _strict(_pin(), "absent")
    row["enrichment_data"].update({
        "delivery_excluded_reason": "not_qualified",
        "qualification_hold": {"reasons": ["missing_owner"], "policy": "code_violation_v1"}})
    rid = await _row(db, job, business_user.id, row)
    body = await _results(client, job, business_token, category="not_qualified")
    assert [(r["id"], r["qualification_reasons"]) for r in body["items"]] == [
        (rid, ["owner_not_on_record"])]


async def _snoho_job(db, user, **kw):
    cfg = await _config(db, user, record_type="tax_delinquent")
    await db.execute(text("UPDATE scraper_configs SET county = 'snohomish' WHERE id = :i"),
                     {"i": cfg.id})
    return await _job(db, user, cfg, **kw)


@pytest.mark.asyncio
async def test_an_unfinished_run_counts_nothing_held(client, db, business_user, business_token):
    job = await _snoho_job(db, business_user, status="enriching")
    await _row(db, job, business_user.id, _strict(_pin(), None),
               is_duplicate=True, duplicate_reason="prior_run")
    body = await _results(client, job, business_token, category="not_qualified")
    assert body["items"] == [] and body["not_qualified_count"] == 0


@pytest.mark.asyncio
async def test_a_no_address_hold_keeps_a_strict_copy_in_that_list_alone(
        client, db, business_user, business_token):
    job = await _snoho_job(db, business_user, status="done", billed_at=AFTER_RULE,
                           export_key=f"exports/{uuid.uuid4()}.csv", record_count=0, billed_count=0)
    row = _strict(_pin(), "mismatch", is_duplicate=True, duplicate_reason="prior_run")
    row["enrichment_data"]["delivery_excluded_reason"] = "no_address"
    rid = await _row(db, job, business_user.id, row)
    held = await _results(client, job, business_token, category="not_qualified")
    no_address = await _results(client, job, business_token, category="no_address")
    assert held["items"] == [] and held["not_qualified_count"] == 0
    assert [r["id"] for r in no_address["items"]] == [rid]
    buckets = dict((await db.execute(PARTITION_SQL, {"jid": job, "uid": str(business_user.id)})).all())
    assert buckets == {"no_address": 1}


@pytest.mark.asyncio
async def test_the_frozen_run_counts_stay_while_the_tabs_follow_the_live_rule(
        client, db, business_user, business_token):
    """The run's summary counts are the breakdown frozen when it finished; the tab counts
    are live. A strict copy counted as already delivered that later stops qualifying (here
    an address that became UNKNOWN) moves to the Held back tab, while the frozen counts keep
    saying what the run did. Seen on a live run 2026-12-01 (1,370 / 218 frozen; 1,124 / 464
    listed after the UNKNOWN-address rule)."""
    snapshot = {f"breakdown_{f}": 0 for f in (
        "dropped_before_save", "no_address", "same_run_merged", "not_qualified", "over_quota",
        "new", "privacy_withheld")}
    job = await _snoho_job(db, business_user, status="done", billed_at=AFTER_RULE,
                           export_key=f"exports/{uuid.uuid4()}.csv", record_count=0,
                           billed_count=0, records_found=1, breakdown_already_delivered=1,
                           **snapshot)
    copy = await _row(db, job, business_user.id, _strict(_pin(), "verified"),
                      is_duplicate=True, duplicate_reason="prior_run")

    before = await _results(client, job, business_token)
    assert before["breakdown"]["already_delivered"] == 1
    assert before["breakdown"]["not_qualified"] == 0
    assert before["not_qualified_count"] == 0
    assert before["already_delivered_count"] == 1

    await db.execute(text("UPDATE results SET property_address = 'UNKNOWN UNKNOWN' WHERE id = :i"),
                     {"i": copy})
    await db.commit()

    after = await _results(client, job, business_token)
    assert after["breakdown"] == before["breakdown"]                 # frozen: what the run did
    assert after["not_qualified_count"] == 1                         # live: the tab moved
    assert after["already_delivered_count"] == 0
    held = await _results(client, job, business_token, category="not_qualified")
    assert [r["id"] for r in held["items"]] == [copy]
    assert held["items"][0]["qualification_reasons"] == ["missing_property_address"]
    assert (await _results(client, job, business_token,
                           category="already_delivered"))["items"] == []
