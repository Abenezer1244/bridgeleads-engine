"""A King tax re-run must not report the leads it skipped on purpose as "no address".

Production job 26eb8b51 (2026-12-29): 11,845 records, of which 11,815 were already
delivered. The run looks none of those up, and the 11,767 whose first copy had been
purged had nothing to copy an address from, so the page read "11,767 No address, 48
already delivered". They are counted, listed and downloaded as already delivered, and
stay out of billing and paid contact lookups.

Real DB, real enrichment code and real endpoints; only the county HTTP is substituted.
"""
import asyncio
import uuid

import pytest
from sqlalchemy import select, text

from src.api.lead_actionability import (
    ADDRESS_LOOKUP_KEY,
    LOOKUP_SKIPPED_DELIVERED,
    actionable_condition,
)
from src.api.run_breakdown import read_partition
from src.db.models import DeliveredRecord, Result
from src.db.session import SyncSessionLocal
from src.workers.tasks_helpers.plan_cap import mark_no_address_rows
from tests.test_king_live_job_not_carried import _erealproperty, _job
from tests.test_king_owner_lookup_state import _enrich, _lease, _logs
from tests.test_mailing_recovery_no_record import _gis, _use_extract

pytestmark = pytest.mark.asyncio
MARK = {ADDRESS_LOOKUP_KEY: LOOKUP_SKIPPED_DELIVERED}


async def _row(db, user, job_id, *, parcel="1234567890", duplicate=True, reason="prior_run",
               claimed=False, address=None, extra=None) -> str:
    rid, dedup_hash = str(uuid.uuid4()), uuid.uuid4().hex
    db.add(Result(id=rid, user_id=user.id, job_id=job_id, parcel_id=parcel, dedup_hash=dedup_hash,
                  property_address=address, is_duplicate=duplicate, duplicate_reason=reason,
                  skip_trace_status="not_attempted", delinquent_bill_year=2026,
                  enrichment_data={"source": "king_county_delinquent_taxes", **(extra or {})}))
    if claimed:  # delivered long ago: the claim stands, its first copy was purged
        db.add(DeliveredRecord(id=str(uuid.uuid4()), user_id=user.id, dedup_hash=dedup_hash,
                               record_type="tax_delinquent", parcel_id=parcel))
    await db.commit()
    return rid


async def test_the_run_marks_and_counts_skipped_leads_as_already_delivered(
        db, business_user, redis_client, monkeypatch, tmp_path):
    _lease(monkeypatch, admitted=True)
    _use_extract(monkeypatch, tmp_path, [])
    _gis(monkeypatch)
    asked = _erealproperty(monkeypatch)
    job_id = await _job(db, business_user)
    skipped = [await _row(db, business_user, job_id, parcel=f"123456789{i}", claimed=True)
               for i in range(3)]
    # Looked up, and the county has nothing: this one really has no address.
    bare = await _row(db, business_user, job_id, parcel="9999990001", duplicate=False, reason=None)

    summary = await asyncio.to_thread(_enrich, job_id, redis_client)

    assert not {f"123456789{i}" for i in range(3)} & set(asked), "a skipped lead was looked up"
    stored = dict((await db.execute(
        select(Result.id, Result.enrichment_data).where(Result.job_id == job_id))).all())
    stored = {str(k): v for k, v in stored.items()}
    assert all(stored[i][ADDRESS_LOOKUP_KEY] == LOOKUP_SKIPPED_DELIVERED for i in skipped)
    assert all(stored[i]["source"] == "king_county_delinquent_taxes" for i in skipped)
    assert ADDRESS_LOOKUP_KEY not in stored[bare]
    assert summary["no_address"] == 1
    assert any(m.startswith("1 records have no deliverable address") for m in await _logs(db, job_id))

    with SyncSessionLocal() as s:
        mark_no_address_rows(s, job_id=job_id, user_id=str(business_user.id))
        s.commit()
        partition = read_partition(s, job_id, business_user.id)
    assert (partition.already_delivered, partition.no_address, partition.new) == (3, 1, 0)


async def test_a_run_that_cannot_mark_them_looks_them_up_instead(
        db, business_user, redis_client, monkeypatch, tmp_path):
    from src.workers.tasks_helpers import enrich

    def _fail(*_a, **_k):
        raise RuntimeError("the mark was not stored")

    monkeypatch.setattr(enrich, "_mark_unlooked_duplicates", _fail)
    _lease(monkeypatch, admitted=True)
    _use_extract(monkeypatch, tmp_path, [])
    _gis(monkeypatch)
    asked = _erealproperty(monkeypatch)
    job_id = await _job(db, business_user)
    await _row(db, business_user, job_id, claimed=True)

    summary = await asyncio.to_thread(_enrich, job_id, redis_client)

    assert "1234567890" in asked
    assert summary["no_address"] == 1   # asked, and the county has none: now it is true


async def test_breakdown_tabs_list_and_file_agree(client, starter_user, starter_token, db):
    job_id = await _job(db, starter_user, status="done")
    await db.execute(text("UPDATE jobs SET records_found = 7, retry_count = 0, record_count = 1, "
                          "export_key = 'exports/x.csv' WHERE id = :j"), {"j": job_id})
    await db.commit()
    marked = {await _row(db, starter_user, job_id, parcel=f"123456789{i}", extra=MARK) for i in range(2)}
    addressed = await _row(db, starter_user, job_id, address="1 FIR LN")
    new = await _row(db, starter_user, job_id, duplicate=False, reason=None, address="2 OAK AVE")
    none = {
        await _row(db, starter_user, job_id),                                        # not marked
        # The mark speaks only for an earlier delivery, never for a lead of this run,
        # a combined record, or a row held for having no address.
        await _row(db, starter_user, job_id, duplicate=False, reason=None, extra=MARK),
        await _row(db, starter_user, job_id, extra={**MARK, "delivery_excluded_reason": "no_address"}),
    }
    headers = {"Authorization": f"Bearer {starter_token}"}

    async def page(category):
        resp = await client.get(f"/jobs/{job_id}/results", params={"category": category}, headers=headers)
        assert resp.status_code == 200, resp.text
        return resp.json(), {r["id"] for r in resp.json()["items"]}

    body, ids = await page("already_delivered")
    assert ids == marked | {addressed}
    assert body["already_delivered_count"] == body["breakdown"]["already_delivered"] == 3
    body, ids = await page("no_address")
    assert ids == none
    assert body["no_address_count"] == body["breakdown"]["no_address"] == 3
    assert (await page("new"))[1] == {new}

    for category, lines in (("already_delivered", 3), ("new", 1)):
        resp = await client.get(f"/jobs/{job_id}/download", params={"category": category}, headers=headers)
        assert resp.status_code == 200, resp.text
        assert len(resp.text.strip().splitlines()) == 1 + lines, category

    # What bills, delivers and buys contact lookups still refuses them.
    actionable = {str(i) for i in (await db.execute(
        select(Result.id).where(Result.job_id == job_id, actionable_condition()))).scalars()}
    assert actionable == {addressed, new}


async def test_a_skipped_copy_of_a_held_lead_stays_held(db, starter_user):
    job_id = await _job(db, starter_user, status="done")
    await _row(db, starter_user, job_id, extra={**MARK, "delivery_excluded_reason": "not_qualified"})
    with SyncSessionLocal() as s:
        partition = read_partition(s, job_id, starter_user.id)
    assert (partition.not_qualified, partition.already_delivered, partition.no_address) == (1, 0, 0)
