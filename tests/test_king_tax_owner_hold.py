"""King tax leads are held until the owner is named, then delivered and billed (owner, 2026-11-30).

King's bulk tax extract redacts owner names; the owner sweep names them later. A King
tax_delinquent row stamped at insert (POLICY_KING_TAX_OWNER) qualifies once it names an
owner. Its run holds an unnamed row with an address as not_qualified (an unnamed row with
no address keeps the no_address hold); the owner sweep keeps looking it up; late delivery
delivers and bills it once named, behind KING_TAX_LATE_DELIVERY_ENABLED. Rows from before
the stamp keep the old rule. Real Postgres.
"""
from __future__ import annotations

import re
import time
import uuid
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from src.api.lead_actionability import DELIVERY_EXCLUDED_KEY, NO_ADDRESS, NOT_QUALIFIED
from src.api.lead_qualification import (
    ENRICHMENT_PENDING,
    HOLD_KEY,
    MISSING_OWNER,
    NOT_QUALIFIED_STATE,
    POLICY_KEY,
    POLICY_KING_TAX_OWNER,
    QUALIFIED,
    qualification_reasons,
    qualification_state,
    qualified_sql,
)
from src.config import settings
from src.db.models import DeliveredRecord, Job, Result, ScraperConfig
from src.workers import cv_late_delivery as late
from src.workers.property_identity import legacy_strong_signature

SITUS = "1200 5TH AVE, SEATTLE, WA 98101"
STAMP = {POLICY_KEY: POLICY_KING_TAX_OWNER, "source": "king_county_delinquent_taxes"}


def _row(party=None, ed=None, parcel="1234567890"):
    return {"party_name": party, "parcel_id": parcel, "enrichment_data": {**STAMP, **(ed or {})}}


# ── the rule (Python twin) ───────────────────────────────────────────────────

def test_an_unnamed_stamped_row_is_not_qualified_and_pending():
    row = _row()
    assert qualification_reasons(row) == [MISSING_OWNER]
    assert qualification_state(row) == ENRICHMENT_PENDING


def test_a_named_row_qualifies_and_a_settled_absent_owner_is_not_pending():
    assert qualification_reasons(_row("SMITH JOHN")) == []
    assert qualification_state(_row("SMITH JOHN")) == QUALIFIED
    for settled in ({"owner_lookup_outcome": "not_on_record"},
                    {"owner_recovery_outcome": "gave_up"},
                    {"owner_recovery_attempts": "5"},
                    {"mailing_recovery_outcome": "parcel_not_found",
                     "mailing_source": "king_erealproperty+king_gis+king_rpacct"}):
        assert qualification_state(_row(ed=settled)) == NOT_QUALIFIED_STATE, settled
    assert qualification_reasons(_row("(enrichment unavailable)")) == [MISSING_OWNER]


def test_an_unstamped_row_keeps_the_old_rule():
    assert qualification_reasons({"party_name": None, "enrichment_data": {}}) == []


# ── real Postgres ────────────────────────────────────────────────────────────

async def _config(db, user, county="king") -> ScraperConfig:
    cfg = ScraperConfig(
        id=str(uuid.uuid4()), user_id=user.id, name="King tax", county=county, state="WA",
        record_type="tax_delinquent", fields=["party_name", "parcel_id"], enrichment=[],
        schedule={"frequency": "manual"}, deliver={"format": "csv", "emails": []})
    db.add(cfg)
    await db.commit()
    return cfg


async def _job(db, user, cfg, status="done") -> str:
    job_id = str(uuid.uuid4())
    db.add(Job(id=job_id, user_id=user.id, scraper_config_id=cfg.id, status=status,
               trigger="manual", record_count=0, billed_count=0))
    await db.commit()
    return job_id


async def _add(db, user, job, *, party=None, situs=SITUS, stamped=True, claim=True, ed=None) -> str:
    parcel = f"{uuid.uuid4().int % 10**10:010d}"
    rid = str(uuid.uuid4())
    h = legacy_strong_signature(parcel, None)
    db.add(Result(id=rid, job_id=job, user_id=user.id, parcel_id=parcel, dedup_hash=h,
                  party_name=party, property_address=situs, is_duplicate=False,
                  enrichment_data={"account_numbers": [f"{parcel}00"],
                                   **(STAMP if stamped else {}), **(ed or {})}))
    await db.commit()
    if claim:
        db.add(DeliveredRecord(id=str(uuid.uuid4()), user_id=user.id, dedup_hash=h,
                               first_result_id=rid, first_job_id=job, parcel_id=parcel,
                               record_type="tax_delinquent"))     # every _config's type
        await db.commit()
    return rid


async def _ed(db, rid) -> dict:
    return (await db.execute(text("SELECT enrichment_data FROM results WHERE id = :i"), {"i": rid})).scalar()


async def _used(db, user) -> int:
    return (await db.execute(text("SELECT records_used FROM users WHERE id = :u"), {"u": user.id})).scalar()


def _hold(job, user) -> None:
    """The run's hold step for a King tax run (tasks.py)."""
    from src.db.session import SyncSessionLocal
    from src.workers.tasks_helpers.plan_cap import mark_no_address_rows, mark_not_qualified_rows

    with SyncSessionLocal() as s:
        mark_no_address_rows(s, job_id=job, user_id=str(user.id))
        mark_not_qualified_rows(s, job_id=job, user_id=str(user.id))
        s.commit()


@pytest.mark.asyncio
async def test_sql_twin_agrees_with_python(db, business_user):
    cfg = await _config(db, business_user)
    job = await _job(db, business_user, cfg)
    cases = {await _add(db, business_user, job, party=p, claim=False): want
             for p, want in ((None, False), ("  ", False), ("(enrichment unavailable)", False),
                             ("SMITH JOHN", True))}
    got = dict((await db.execute(text(
        f"SELECT id::text, {qualified_sql('results')} FROM results WHERE job_id = :j"),  # noqa: S608
        {"j": job})).all())
    assert got == cases


@pytest.mark.asyncio
async def test_the_run_holds_an_unnamed_row_and_keeps_no_address_holds(db, business_user):
    from src.api.run_breakdown import read_partition_async

    cfg = await _config(db, business_user)
    job = await _job(db, business_user, cfg)
    named = await _add(db, business_user, job, party="SMITH JOHN")
    unnamed = await _add(db, business_user, job)
    homeless = await _add(db, business_user, job, situs=None)
    legacy = await _add(db, business_user, job, stamped=False)

    _hold(job, business_user)
    _hold(job, business_user)  # a watchdog re-run decides the same

    assert DELIVERY_EXCLUDED_KEY not in await _ed(db, named)
    held = await _ed(db, unnamed)
    assert held[DELIVERY_EXCLUDED_KEY] == NOT_QUALIFIED
    assert held[HOLD_KEY] == {"reasons": [MISSING_OWNER], "policy": POLICY_KING_TAX_OWNER}
    assert (await _ed(db, homeless))[DELIVERY_EXCLUDED_KEY] == NO_ADDRESS
    assert DELIVERY_EXCLUDED_KEY not in await _ed(db, legacy)
    buckets = await read_partition_async(db, job, str(business_user.id))
    assert (buckets.new, buckets.not_qualified, buckets.no_address) == (2, 1, 1)


@pytest.mark.asyncio
async def test_the_owner_sweep_still_looks_up_a_held_row(db, business_user):
    from src.workers.owner_recovery import _ELIGIBLE_ROW

    cfg = await _config(db, business_user)
    job = await _job(db, business_user, cfg)
    unnamed = await _add(db, business_user, job)
    _hold(job, business_user)
    # Another policy's not_qualified hold (added after the hold step, which re-decides marks).
    other_hold = await _add(db, business_user, job, stamped=False,
                            ed={DELIVERY_EXCLUDED_KEY: NOT_QUALIFIED})
    eligible = set((await db.execute(text(
        f"SELECT r.id::text FROM results r WHERE r.job_id = :j AND {_ELIGIBLE_ROW}"),  # noqa: S608
        {"j": job, "max_attempts": 5})).scalars())
    assert unnamed in eligible and other_hold not in eligible


@pytest.fixture(autouse=True)
def _county(monkeypatch):
    """What King's dataset answers when a held row's balance is asked again: every account
    still owes $700, unless a test says otherwise."""
    from src.scrapers import king_wa_tax_delinquent as king

    class County:
        paid = False
        down = False

        def get(self, url, *, params=None, **_kw):
            if self.down:
                raise OSError("county unreachable")
            asked = re.findall(r"'(\d{12})'", (params or {}).get("$where", "")) or ["999999999900"]
            rows = [] if self.paid and asked != ["999999999900"] else [
                {"account_number": a, "bill_year": "2025", "receivable_type": "R",
                 "billed_amount": "0000070000", "paid_amount": "0000000000"} for a in asked]
            payload = {"rowsUpdatedAt": int(time.time())} if url == king._META_URL else rows
            return SimpleNamespace(raise_for_status=lambda: None, json=lambda: payload)

    county = County()
    monkeypatch.setattr(king, "safe_get", county.get)
    return county


async def _named_and_held(db, user) -> str:
    job = await _job(db, user, await _config(db, user))
    rid = await _add(db, user, job, ed={"delinquent_amount": "900.00", "bill_year": 2024})
    _hold(job, user)
    await db.execute(text("UPDATE results SET party_name = 'SMITH JOHN', delinquent_amount = 900, "
                          "delinquent_bill_year = 2024 WHERE id = :i"), {"i": rid})
    await db.commit()
    return rid


@pytest.mark.asyncio
async def test_a_late_lead_carries_the_balance_owed_now(db, business_user, _switches):
    rid = await _named_and_held(db, business_user)
    assert late.deliver_completed_held_rows()["delivered"] == 1
    amount, year = (await db.execute(text(
        "SELECT delinquent_amount, delinquent_bill_year FROM results WHERE id = :i"), {"i": rid})).one()
    ed = await _ed(db, rid)
    assert (float(amount), year, ed["payment_status"]) == (700.0, 2025, "unpaid")
    assert ed["payment_checked_at"] and ed["as_of_date"]


@pytest.mark.asyncio
async def test_a_balance_paid_while_it_waited_is_never_charged(db, business_user, _switches, _county):
    rid = await _named_and_held(db, business_user)
    used = await _used(db, business_user)
    _county.paid = True
    assert late.deliver_completed_held_rows()["delivered"] == 0
    ed = await _ed(db, rid)
    assert (ed["payment_status"], ed["tax_state"]) == ("paid", "paid") and DELIVERY_EXCLUDED_KEY in ed
    _county.paid = False
    assert late.deliver_completed_held_rows()["candidates"] == 0
    assert await _used(db, business_user) == used


@pytest.mark.asyncio
async def test_an_unreachable_county_delivers_nothing_yet(db, business_user, _switches, _county):
    rid = await _named_and_held(db, business_user)
    _county.down = True
    assert late.deliver_completed_held_rows()["delivered"] == 0
    assert "payment_status" not in await _ed(db, rid)
    _county.down = False
    assert late.deliver_completed_held_rows()["delivered"] == 1


@pytest.fixture
def _switches(monkeypatch):
    monkeypatch.setattr(settings, "CV_LATE_DELIVERY_ENABLED", False, raising=False)
    monkeypatch.setattr(settings, "NO_ADDRESS_LATE_DELIVERY_ENABLED", False, raising=False)
    monkeypatch.setattr(settings, "KING_TAX_LATE_DELIVERY_ENABLED", True, raising=False)
    return monkeypatch


@pytest.mark.asyncio
async def test_a_named_held_row_is_delivered_and_billed_once(db, business_user, _switches):
    cfg = await _config(db, business_user)
    job = await _job(db, business_user, cfg)
    rid = await _add(db, business_user, job)
    still_unnamed = await _add(db, business_user, job)
    _hold(job, business_user)
    used = await _used(db, business_user)

    assert late.deliver_completed_held_rows()["delivered"] == 0  # no owner yet
    await db.execute(text("UPDATE results SET party_name = 'SMITH JOHN' WHERE id = :i"), {"i": rid})
    await db.commit()

    assert late.deliver_completed_held_rows()["delivered"] == 1
    ed = await _ed(db, rid)
    assert DELIVERY_EXCLUDED_KEY not in ed
    assert ed[late.LATE_KEY]["policy"] == POLICY_KING_TAX_OWNER
    assert await _used(db, business_user) == used + 1
    assert (await _ed(db, still_unnamed))[DELIVERY_EXCLUDED_KEY] == NOT_QUALIFIED
    assert late.deliver_completed_held_rows()["delivered"] == 0
    assert await _used(db, business_user) == used + 1


@pytest.mark.asyncio
async def test_an_unnamed_no_address_row_waits_for_its_owner_too(db, business_user, monkeypatch):
    monkeypatch.setattr(settings, "NO_ADDRESS_LATE_DELIVERY_ENABLED", True, raising=False)
    monkeypatch.setattr(settings, "KING_TAX_LATE_DELIVERY_ENABLED", False, raising=False)
    cfg = await _config(db, business_user)
    job = await _job(db, business_user, cfg)
    rid = await _add(db, business_user, job, situs=None)
    _hold(job, business_user)
    await db.execute(text("UPDATE results SET property_address = :s WHERE id = :i"), {"s": SITUS, "i": rid})
    await db.commit()
    assert late.deliver_completed_held_rows()["delivered"] == 0  # address found, owner not
    await db.execute(text("UPDATE results SET party_name = 'SMITH JOHN' WHERE id = :i"), {"i": rid})
    await db.commit()
    assert late.deliver_completed_held_rows()["delivered"] == 1
    assert (await _ed(db, rid))[late.LATE_KEY]["policy"] == NO_ADDRESS


@pytest.mark.asyncio
async def test_the_switch_off_delivers_none(db, business_user, _switches):
    _switches.setattr(settings, "KING_TAX_LATE_DELIVERY_ENABLED", False, raising=False)
    cfg = await _config(db, business_user)
    job = await _job(db, business_user, cfg)
    rid = await _add(db, business_user, job)
    _hold(job, business_user)
    await db.execute(text("UPDATE results SET party_name = 'SMITH JOHN' WHERE id = :i"), {"i": rid})
    await db.commit()
    assert late.deliver_completed_held_rows()["delivered"] == 0
    assert (await _ed(db, rid))[DELIVERY_EXCLUDED_KEY] == NOT_QUALIFIED


async def _copy_of(db, user, job, of_rid) -> str:
    """A later run's prior-run copy of ``of_rid``'s property (unnamed, as copies are)."""
    parcel, h = (await db.execute(text(
        "SELECT parcel_id, dedup_hash FROM results WHERE id = :i"), {"i": of_rid})).one()
    copy = str(uuid.uuid4())
    db.add(Result(id=copy, job_id=job, user_id=user.id, parcel_id=parcel, dedup_hash=h,
                  property_address=SITUS, is_duplicate=True, duplicate_reason="prior_run",
                  enrichment_data=dict(STAMP)))
    await db.commit()
    return copy


@pytest.mark.asyncio
async def test_a_rerun_copy_of_a_still_held_lead_is_held_not_already_delivered(db, business_user):
    # Two runs, both owners blank: the copy repeats a lead nobody delivered. It is held
    # back with it (list and breakdown agree), never listed as already delivered.
    from sqlalchemy import func, select

    from src.api.lead_actionability import shown_condition
    from src.api.results_category import not_qualified_condition
    from src.api.run_breakdown import read_partition_async

    cfg = await _config(db, business_user)
    first = await _job(db, business_user, cfg)
    held = await _add(db, business_user, first)
    named = await _add(db, business_user, first, party="SMITH JOHN")
    _hold(first, business_user)
    second = await _job(db, business_user, cfg)
    copy_of_held = await _copy_of(db, business_user, second, held)
    copy_of_named = await _copy_of(db, business_user, second, named)
    _hold(second, business_user)
    _hold(second, business_user)  # a re-run decides the same

    assert (await _ed(db, copy_of_held))[DELIVERY_EXCLUDED_KEY] == NOT_QUALIFIED
    assert DELIVERY_EXCLUDED_KEY not in await _ed(db, copy_of_named)

    async def ids(cond) -> set[str]:
        return set((await db.execute(select(Result.id).where(
            Result.job_id == second, cond))).scalars())

    assert await ids(shown_condition()) == {copy_of_named}     # already delivered: only the real one
    assert await ids(not_qualified_condition()) == {copy_of_held}
    b = await read_partition_async(db, second, str(business_user.id))
    assert (b.already_delivered, b.not_qualified) == (1, 1)
    assert (await db.execute(select(func.count()).select_from(Result).where(
        Result.id == held, shown_condition()))).scalar() == 0


@pytest.mark.asyncio
async def test_a_copy_of_an_unnamed_lead_in_a_running_run_is_held_too(db, business_user):
    # Overlapping runs: the copy's hold step runs before the other run held its row.
    cfg = await _config(db, business_user)
    running = await _job(db, business_user, cfg, status="enriching")
    not_yet_held = await _add(db, business_user, running)
    second = await _job(db, business_user, await _config(db, business_user))
    copy = await _copy_of(db, business_user, second, not_yet_held)
    _hold(second, business_user)
    assert (await _ed(db, copy))[DELIVERY_EXCLUDED_KEY] == NOT_QUALIFIED


@pytest.mark.asyncio
async def test_an_unreadable_holder_never_fails_the_hold_step(db, business_user):
    # An older holder row whose document jsonb rejects (a \u0000 escape) cannot be read: the
    # copy reads as not held, as copies always did, and the run's hold step does not raise.
    from sqlalchemy import text

    cfg = await _config(db, business_user)
    first = await _job(db, business_user, cfg)
    holder = await _add(db, business_user, first)
    _hold(first, business_user)
    await db.execute(text("SET LOCAL session_replication_role = replica"))  # a row from before 205 cleaned them
    await db.execute(text("UPDATE results SET enrichment_data = CAST(:d AS json) WHERE id = :i"),
                     {"d": '{"bad": "a\\u0000b", "delivery_excluded_reason": "not_qualified"}',
                      "i": holder})
    await db.commit()
    second = await _job(db, business_user, cfg)
    copy = await _copy_of(db, business_user, second, holder)
    _hold(second, business_user)
    assert DELIVERY_EXCLUDED_KEY not in await _ed(db, copy)
