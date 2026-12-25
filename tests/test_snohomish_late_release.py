"""Late release of Snohomish rows held under snohomish_v1 (phase 2d-i): real Postgres.

src/workers/cv_late_delivery.py delivers and bills a held snohomish_v1 row once it
qualifies, behind its own switch (SNOHOMISH_LATE_DELIVERY_ENABLED, default off). Pinned:
  - a held row that qualifies now is delivered and billed once, its proof naming
    snohomish_v1, with ONLY the Snohomish switch on (the other two off);
  - switch off: nothing is delivered or billed;
  - a held row that still does not qualify, a prior-run copy, or a row whose claim a later
    run took is never delivered;
  - a code violation is not delivered by the Snohomish switch, and a Snohomish row is not
    delivered by the code-violation or no-address switches.
"""
from __future__ import annotations

import uuid

import pytest
from sqlalchemy import text

from src.api.lead_actionability import DELIVERY_EXCLUDED_KEY, NO_ADDRESS, NOT_QUALIFIED
from src.api.lead_qualification import HOLD_KEY, POLICY_SNOHOMISH
from src.config import settings
from src.db.models import DeliveredRecord, Job, Result, ScraperConfig
from src.workers import cv_late_delivery as late
from tests.test_cv_late_delivery import _held as cv_held
from tests.test_snohomish_qualification import snoho


@pytest.fixture(autouse=True)
def _only_snohomish(monkeypatch):
    monkeypatch.setattr(settings, "CV_LATE_DELIVERY_ENABLED", False, raising=False)
    monkeypatch.setattr(settings, "NO_ADDRESS_LATE_DELIVERY_ENABLED", False, raising=False)
    monkeypatch.setattr(settings, "KING_TAX_LATE_DELIVERY_ENABLED", False, raising=False)
    monkeypatch.setattr(settings, "SNOHOMISH_LATE_DELIVERY_ENABLED", True, raising=False)


async def _job(db, user, *, county="snohomish", record_type="pre_foreclosure") -> str:
    cfg = ScraperConfig(
        id=str(uuid.uuid4()), user_id=user.id, name=f"{county} {record_type}", county=county,
        state="WA", record_type=record_type, fields=["party_name", "parcel_id"], enrichment=[],
        schedule={"frequency": "manual"}, deliver={"format": "csv", "emails": []})
    db.add(cfg)
    await db.commit()
    job_id = str(uuid.uuid4())
    db.add(Job(id=job_id, user_id=user.id, scraper_config_id=cfg.id, status="done",
               trigger="manual", record_count=0, billed_count=0))
    await db.commit()
    return job_id


async def _run_type(db, job) -> str:
    """The record type of run ``job``: the type its billing claim is made for."""
    return (await db.execute(text(
        "SELECT sc.record_type FROM jobs j JOIN scraper_configs sc "
        "ON sc.id = j.scraper_config_id AND sc.user_id = j.user_id WHERE j.id = :j"),
        {"j": job})).scalar_one()


def _held(spec: dict, reasons=("owner_pending",), mark=NOT_QUALIFIED) -> dict:
    spec["enrichment_data"] = {**spec["enrichment_data"], DELIVERY_EXCLUDED_KEY: mark,
                               HOLD_KEY: {"reasons": list(reasons), "policy": POLICY_SNOHOMISH}}
    return spec


async def _row(db, user, job, spec: dict, *, claim=True, **kw) -> str:
    rid = str(uuid.uuid4())
    fields = {**spec, **kw}
    fields.setdefault("is_duplicate", False)
    fields.setdefault("dedup_hash", uuid.uuid4().hex)
    db.add(Result(id=rid, job_id=job, user_id=user.id, **fields))
    await db.commit()
    if claim:
        db.add(DeliveredRecord(id=str(uuid.uuid4()), user_id=user.id,
                               dedup_hash=fields["dedup_hash"], first_result_id=rid,
                               first_job_id=job, record_type=await _run_type(db, job)))
        await db.commit()
    return rid


async def _ed(db, rid) -> dict:
    return (await db.execute(text("SELECT enrichment_data FROM results WHERE id = :i"),
                             {"i": rid})).scalar()


async def _used(db, user) -> int:
    return (await db.execute(text("SELECT records_used FROM users WHERE id = :u"),
                             {"u": user.id})).scalar()


@pytest.mark.parametrize("record_type", ["pre_foreclosure", "trustee_sale", "tax_delinquent"])
async def test_a_held_row_that_now_qualifies_is_delivered_and_billed_once(
        db, business_user, record_type):
    job = await _job(db, business_user, record_type=record_type)
    rid = await _row(db, business_user, job, _held(snoho(record_type)))
    used = await _used(db, business_user)

    stats = late.deliver_completed_held_rows()

    assert stats["delivered"] == 1
    ed = await _ed(db, rid)
    assert DELIVERY_EXCLUDED_KEY not in ed
    assert ed[late.LATE_KEY]["policy"] == POLICY_SNOHOMISH
    assert ed[HOLD_KEY]["reasons"] == ["owner_pending"]        # why it was held stays on record
    assert await _used(db, business_user) == used + 1
    again = late.deliver_completed_held_rows()
    assert again["delivered"] == 0 and await _used(db, business_user) == used + 1


async def test_switch_off_delivers_and_bills_nothing(db, business_user, monkeypatch):
    monkeypatch.setattr(settings, "SNOHOMISH_LATE_DELIVERY_ENABLED", False, raising=False)
    job = await _job(db, business_user)
    rid = await _row(db, business_user, job, _held(snoho()))
    used = await _used(db, business_user)

    stats = late.deliver_completed_held_rows()

    assert stats["delivered"] == 0 and stats["skipped"]
    assert (await _ed(db, rid))[DELIVERY_EXCLUDED_KEY] == NOT_QUALIFIED
    assert await _used(db, business_user) == used


@pytest.mark.parametrize("evidence", ["absent", "review", "mismatch", "unavailable", None])
async def test_a_held_row_that_still_does_not_qualify_stays_held(db, business_user, evidence):
    job = await _job(db, business_user)
    rid = await _row(db, business_user, job, _held(snoho(evidence=evidence)))

    assert late.deliver_completed_held_rows()["delivered"] == 0
    assert (await _ed(db, rid))[DELIVERY_EXCLUDED_KEY] == NOT_QUALIFIED


async def test_a_copy_or_a_row_without_its_claim_is_never_delivered(db, business_user):
    job = await _job(db, business_user)
    copy = await _row(db, business_user, job, _held(snoho()), claim=False,
                      is_duplicate=True, duplicate_reason="prior_run")
    taken = await _row(db, business_user, job, _held(snoho()), claim=False)
    used = await _used(db, business_user)

    assert late.deliver_completed_held_rows()["delivered"] == 0
    for rid in (copy, taken):
        assert late.LATE_KEY not in await _ed(db, rid)
    assert await _used(db, business_user) == used


async def test_each_switch_releases_only_its_own_hold(db, business_user, monkeypatch):
    cv_job = await _job(db, business_user, county="king", record_type="code_violation")
    cv = await _row(db, business_user, cv_job, cv_held())
    sn_job = await _job(db, business_user)
    # A stale legacy no_address mark on a snohomish_v1 row is never a no-address release.
    legacy = await _row(db, business_user, sn_job, _held(snoho(), mark=NO_ADDRESS))

    assert late.deliver_completed_held_rows()["delivered"] == 0          # Snohomish switch only
    assert late.LATE_KEY not in await _ed(db, cv)

    monkeypatch.setattr(settings, "SNOHOMISH_LATE_DELIVERY_ENABLED", False, raising=False)
    monkeypatch.setattr(settings, "NO_ADDRESS_LATE_DELIVERY_ENABLED", True, raising=False)
    sn = await _row(db, business_user, sn_job, _held(snoho()))
    assert late.deliver_completed_held_rows()["delivered"] == 0          # no-address switch only
    assert late.LATE_KEY not in await _ed(db, sn)
    assert late.LATE_KEY not in await _ed(db, legacy)

    monkeypatch.setattr(settings, "NO_ADDRESS_LATE_DELIVERY_ENABLED", False, raising=False)
    monkeypatch.setattr(settings, "CV_LATE_DELIVERY_ENABLED", True, raising=False)
    assert late.deliver_completed_held_rows()["delivered"] == 1          # the code violation
    assert (await _ed(db, cv))[late.LATE_KEY]["policy"] != POLICY_SNOHOMISH
    assert late.LATE_KEY not in await _ed(db, sn)


async def test_a_released_row_keeps_its_claim_after_it_stops_qualifying(db, business_user):
    """End to end (Codex 2d): late delivery charges the row; its party later changes, so it
    no longer qualifies and reads as non-actionable. A later run finding the property must
    not take the claim and bill it again. Control: without the charge proof the same claim
    does move."""
    from datetime import timedelta

    from src.workers.property_identity import legacy_strong_signature
    from src.workers.tasks_helpers.dedup import (
        NO_ADDRESS_NOT_BILLED_SINCE,
        transfer_undelivered_claims,
    )

    spec = snoho()
    h = legacy_strong_signature(spec["parcel_id"], spec["property_address"])
    assert h is not None
    old_job = await _job(db, business_user)
    await db.execute(text("UPDATE jobs SET billing_applied_at = :t WHERE id = :j"),
                     {"t": NO_ADDRESS_NOT_BILLED_SINCE + timedelta(days=2), "j": old_job})
    await db.commit()
    old = await _row(db, business_user, old_job, _held(spec), claim=False, dedup_hash=h)
    db.add(DeliveredRecord(id=str(uuid.uuid4()), user_id=business_user.id, dedup_hash=h,
                           first_result_id=old, first_job_id=old_job,
                           parcel_id=spec["parcel_id"], property_address=spec["property_address"],
                           record_type=await _run_type(db, old_job)))
    await db.commit()
    assert late.deliver_completed_held_rows()["delivered"] == 1

    await db.execute(text("UPDATE results SET party_name = 'SOMEONE ELSE' WHERE id = :i"),
                     {"i": old})
    await db.commit()
    new_job = await _job(db, business_user)
    await db.execute(text("UPDATE jobs SET status = 'enriching' WHERE id = :j"), {"j": new_job})
    await db.commit()
    later = await _row(db, business_user, new_job, snoho(), claim=False, dedup_hash=h,
                       is_duplicate=True, duplicate_reason="prior_run",
                       duplicate_source_job_id=old_job)

    uid = str(business_user.id)

    def transfer():
        return db.run_sync(lambda s: transfer_undelivered_claims(s, new_job, uid, "pre_foreclosure"))

    assert await transfer() == 0
    await db.commit()
    holder = (await db.execute(text("SELECT first_result_id::text FROM delivered_records "
                                    "WHERE user_id = :u AND dedup_hash = :h"),
                               {"u": uid, "h": h})).scalar()
    assert holder == old

    # Control: the same claim moves once the proof is gone, so the guard is what held it.
    import json

    unheld = {k: v for k, v in spec["enrichment_data"].items() if k != DELIVERY_EXCLUDED_KEY}
    await db.execute(text("UPDATE results SET enrichment_data = CAST(:ed AS json) WHERE id = :i"),
                     {"ed": json.dumps(unheld), "i": old})
    await db.commit()
    assert await transfer() == 1
    await db.commit()
    assert (await db.execute(text("SELECT is_duplicate FROM results WHERE id = :i"),
                             {"i": later})).scalar() is False


@pytest.mark.parametrize("poison", ['"a\\u0000b"', "1e999999"])
async def test_an_unreadable_document_never_fails_or_robs_a_claim_transfer(
        db, business_user, poison):
    """A document jsonb rejects (a \\u0000 escape: json reads raise; a number past numeric's
    range) on the holder's row cannot show its charge proof, so it counts as charged and
    the claim stays: never a second charge. On a candidate row of the later run it is
    skipped. Neither raises (Codex 2d)."""
    import json
    from datetime import timedelta

    from src.workers.property_identity import legacy_strong_signature
    from src.workers.tasks_helpers.dedup import (
        NO_ADDRESS_NOT_BILLED_SINCE,
        transfer_undelivered_claims,
    )

    spec = snoho()
    h = legacy_strong_signature(spec["parcel_id"], spec["property_address"])
    old_job = await _job(db, business_user)
    await db.execute(text("UPDATE jobs SET billing_applied_at = :t WHERE id = :j"),
                     {"t": NO_ADDRESS_NOT_BILLED_SINCE + timedelta(days=2), "j": old_job})
    await db.commit()
    # Never delivered (no proof, does not qualify): without the poison its claim would move.
    old = await _row(db, business_user, old_job, snoho(party_name="SOMEONE ELSE"),
                     claim=False, dedup_hash=h)
    db.add(DeliveredRecord(id=str(uuid.uuid4()), user_id=business_user.id, dedup_hash=h,
                           first_result_id=old, first_job_id=old_job,
                           parcel_id=spec["parcel_id"], property_address=spec["property_address"],
                           record_type=await _run_type(db, old_job)))
    await db.commit()
    doc = json.dumps(spec["enrichment_data"])[:-1] + f', "note": {poison}}}'
    await db.execute(text("SET LOCAL session_replication_role = replica"))  # a row from before 205 cleaned them
    await db.execute(text("UPDATE results SET enrichment_data = CAST(:ed AS json) WHERE id = :i"),
                     {"ed": doc, "i": old})
    new_job = await _job(db, business_user)
    await db.execute(text("UPDATE jobs SET status = 'enriching' WHERE id = :j"), {"j": new_job})
    await db.commit()
    await _row(db, business_user, new_job, snoho(), claim=False, dedup_hash=h,
               is_duplicate=True, duplicate_reason="prior_run", duplicate_source_job_id=old_job)
    other = await _row(db, business_user, new_job, {**snoho(), "enrichment_data": None},
                       claim=False, dedup_hash=uuid.uuid4().hex, is_duplicate=True,
                       duplicate_reason="prior_run", duplicate_source_job_id=old_job)
    await db.execute(text("SET LOCAL session_replication_role = replica"))
    await db.execute(text("UPDATE results SET enrichment_data = CAST(:ed AS json) WHERE id = :i"),
                     {"ed": doc, "i": other})
    await db.commit()
    uid = str(business_user.id)

    assert await db.run_sync(
        lambda s: transfer_undelivered_claims(s, new_job, uid, "pre_foreclosure")) == 0
    await db.commit()
    holder = (await db.execute(text("SELECT first_result_id::text FROM delivered_records "
                                    "WHERE user_id = :u AND dedup_hash = :h"),
                               {"u": uid, "h": h})).scalar()
    assert holder == old


async def test_a_row_a_jsonb_cast_rejects_never_blocks_the_tick(db, business_user):
    """The column is json and keeps number text a jsonb cast rejects. Discovery and the
    row lock read it with json operators, so such a row fails alone (its own transaction)
    and every other row of the tick is still delivered (Codex 2d)."""
    import json

    job = await _job(db, business_user)
    bad_spec = _held(snoho())
    bad = await _row(db, business_user, job, {**bad_spec, "enrichment_data": None})
    await db.execute(text("UPDATE results SET enrichment_data = CAST(:ed AS json) WHERE id = :i"),
                     {"ed": json.dumps(bad_spec["enrichment_data"])[:-1] + ', "huge": 1e999999}',
                      "i": bad})
    await db.commit()
    good = await _row(db, business_user, job, _held(snoho()))

    stats = late.deliver_completed_held_rows()

    # Skipped at discovery (jsonb would refuse its write), so it never errors either.
    assert stats["delivered"] == 1 and stats["errors"] == 0 and stats["candidates"] == 1
    assert late.LATE_KEY in await _ed(db, good)
    still = (await db.execute(text("SELECT enrichment_data::text FROM results WHERE id = :i"),
                              {"i": bad})).scalar()
    assert '"late_delivery"' not in still and '"delivery_excluded_reason": "not_qualified"' in still


async def test_a_nul_escape_anywhere_in_the_document_never_blocks_the_tick(db, business_user):
    """A \u0000 escape (json keeps it, jsonb refuses it) makes every json -> on the
    document raise, even for another key. Discovery skips such a row, so the tick still
    delivers the rest and the row never takes a batch slot (Codex 2d)."""
    import json

    job = await _job(db, business_user)
    bad_spec = _held(snoho())
    bad = await _row(db, business_user, job, {**bad_spec, "enrichment_data": None})
    doc = json.dumps(bad_spec["enrichment_data"])[:-1] + ', "note": "a\\u0000b"}'
    assert "\\u0000" in doc and "\x00" not in doc     # the six-character escape, no NUL byte
    await db.execute(text("SET LOCAL session_replication_role = replica"))  # a row from before 205 cleaned them
    await db.execute(text("UPDATE results SET enrichment_data = CAST(:ed AS json) WHERE id = :i"),
                     {"ed": doc, "i": bad})
    await db.commit()
    good = await _row(db, business_user, job, _held(snoho()))

    stats = late.deliver_completed_held_rows()

    assert stats["candidates"] == 1 and stats["delivered"] == 1 and stats["errors"] == 0
    assert late.LATE_KEY in await _ed(db, good)


async def test_a_sql_null_document_still_transfers_as_before(db, business_user):
    """Control for the guards above: SQL NULL enrichment_data is no document at all, not an
    unreadable one. A holder row with no address and NULL data delivered nothing and has no
    proof, and a later candidate with NULL data is actionable by its address, so the claim
    moves exactly as before the guards (Codex 2d)."""
    from datetime import timedelta

    from src.workers.property_identity import legacy_strong_signature
    from src.workers.tasks_helpers.dedup import (
        NO_ADDRESS_NOT_BILLED_SINCE,
        transfer_undelivered_claims,
    )

    spec = snoho()
    h = legacy_strong_signature(spec["parcel_id"], spec["property_address"])
    old_job = await _job(db, business_user)
    await db.execute(text("UPDATE jobs SET billing_applied_at = :t WHERE id = :j"),
                     {"t": NO_ADDRESS_NOT_BILLED_SINCE + timedelta(days=2), "j": old_job})
    await db.commit()
    old = await _row(db, business_user, old_job,
                     {**spec, "property_address": None, "mailing_address": None},
                     claim=False, dedup_hash=h)
    db.add(DeliveredRecord(id=str(uuid.uuid4()), user_id=business_user.id, dedup_hash=h,
                           first_result_id=old, first_job_id=old_job,
                           parcel_id=spec["parcel_id"], property_address=spec["property_address"],
                           record_type=await _run_type(db, old_job)))
    new_job = await _job(db, business_user)
    await db.execute(text("UPDATE jobs SET status = 'enriching' WHERE id = :j"), {"j": new_job})
    await db.commit()
    later = await _row(db, business_user, new_job, spec, claim=False, dedup_hash=h,
                       is_duplicate=True, duplicate_reason="prior_run",
                       duplicate_source_job_id=old_job)
    await db.execute(text("UPDATE results SET enrichment_data = NULL WHERE id IN (:a, :b)"),
                     {"a": old, "b": later})
    await db.commit()
    uid = str(business_user.id)

    assert await db.run_sync(
        lambda s: transfer_undelivered_claims(s, new_job, uid, "pre_foreclosure")) == 1
    await db.commit()
    assert (await db.execute(text("SELECT is_duplicate FROM results WHERE id = :i"),
                             {"i": later})).scalar() is False


async def test_the_key_prefilter_never_drops_a_held_row_however_its_json_is_spaced(
        db, business_user):
    """The cheap text match ahead of the jsonb guard looks for the hold mark's quoted key.
    json keeps the document's own whitespace, so a row stored with unusual spacing
    (newlines, a space before the colon) must still be delivered."""
    import json

    job = await _job(db, business_user)
    spec = _held(snoho())
    rid = await _row(db, business_user, job, {**spec, "enrichment_data": None})
    spaced = json.dumps(spec["enrichment_data"], indent=2, separators=(",\n", " :  "))
    assert '"delivery_excluded_reason" :' in spaced
    await db.execute(text("UPDATE results SET enrichment_data = CAST(:d AS json) WHERE id = :i"),
                     {"d": spaced, "i": rid})
    await db.commit()

    assert late.deliver_completed_held_rows()["delivered"] == 1
    assert late.LATE_KEY in await _ed(db, rid)


async def test_a_held_row_whose_key_is_spelled_with_an_escape_is_still_delivered(
        db, business_user):
    """json reads decode unicode escapes in keys, so the hold mark's key spelled with its
    first letter escaped (backslash, u0064) is still the hold mark. The cheap text match must
    not rule such a document out (Codex)."""
    import json

    escape = chr(92) + "u0064"                       # the six characters of an escaped "d"
    job = await _job(db, business_user)
    spec = _held(snoho())
    rid = await _row(db, business_user, job, {**spec, "enrichment_data": None})
    doc = json.dumps(spec["enrichment_data"]).replace(
        '"delivery_excluded_reason"', '"' + escape + 'elivery_excluded_reason"')
    assert '"delivery_excluded_reason"' not in doc and escape in doc
    await db.execute(text("UPDATE results SET enrichment_data = CAST(:d AS json) WHERE id = :i"),
                     {"d": doc, "i": rid})
    await db.commit()

    assert late.deliver_completed_held_rows()["delivered"] == 1
    assert late.LATE_KEY in await _ed(db, rid)
