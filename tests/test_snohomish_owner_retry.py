"""Owner retry for Snohomish rows held under snohomish_v1 (phase 2d-ii): real Postgres and a
real owner index built from a real-format roll export (no network: a fresh build is not
refreshed for 24 hours).

Pinned:
  - a row held only for its owner is checked again; when the roll now verifies the owner
    the row qualifies and the late-delivery tick delivers and bills it once (end to end);
  - at most once a day: 23 hours after a check it is not due, 25 hours after it is; a
    missing, malformed or future checked_at counts as never checked;
  - a row also missing another detail, a late-delivered row, a copy, a row without its
    claim and a run older than 30 days are never read or written, and never take a slot;
  - a document jsonb rejects never aborts the tick;
  - the write is refused when anything changed after the read (fresh evidence from an
    overlapping retry, a moved claim, a lost address);
  - accounts are served round-robin; switch off: nothing is read or written.
"""
from __future__ import annotations

import csv
import io
import json
import zipfile
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from src.api.lead_actionability import DELIVERY_EXCLUDED_KEY
from src.config import settings
from src.db.session import rls_sync_session
from src.scrapers.enrichment import snohomish_assessor_roll as roll
from src.scrapers.enrichment import snohomish_owner_roll as owner_roll
from src.workers import cv_late_delivery as late
from src.workers import snohomish_owner_evidence as ev
from tests.test_snohomish_late_release import _ed, _held, _job, _row, _used
from tests.test_snohomish_qualification import PIN, _evidence, snoho

PARTY = "JANE DOE"
HEADER = ["ID", "PropId", "parcel_number", "Role", "PartyName",
          "line_1", "line_2", "line_3", "city", "State", "zip_postal_code"]


@pytest.fixture(autouse=True)
def _index(monkeypatch, tmp_path):
    """A published owner index naming DOE JANE as the owner of PIN, the switches on."""
    monkeypatch.setattr(roll, "_CACHE_DIR", tmp_path)
    monkeypatch.setattr(owner_roll, "_MIN_TAXPAYER_PARCELS", 3)
    monkeypatch.setattr(settings, "SNOHOMISH_LATE_DELIVERY_ENABLED", True, raising=False)
    monkeypatch.setattr(settings, "CV_LATE_DELIVERY_ENABLED", False, raising=False)
    monkeypatch.setattr(settings, "NO_ADDRESS_LATE_DELIVERY_ENABLED", False, raising=False)
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(HEADER)
    owners = {PIN.lstrip("0"): "DOE JANE"}
    owners.update({str(10_000_000 + i): f"FILLER OWNER{i}" for i in range(5)})
    for k, name in owners.items():
        w.writerow(["1", "1", k, "Taxpayer", "T", "1 MAIN ST", "", "", "EVERETT", "WA", "98201"])
        w.writerow(["1", "1", k, "Owner", name, "", "", "", "", "", ""])
    with zipfile.ZipFile(tmp_path / "roll.zip", "w") as z:
        z.writestr("NameAddr.csv", buf.getvalue())
    owner_roll.build_index(tmp_path / "roll.zip", "rev-retry")


def _ago(hours: float) -> str:
    return (datetime.now(UTC) - timedelta(hours=hours)).isoformat()


def _pending(checked_at: str | None = "2026-01-01T00:00:00+00:00", **over) -> dict:
    """A held row whose only blocker is its owner: no current evidence (unavailable)."""
    stale = _evidence("unavailable", party=PARTY)
    if checked_at is None:
        stale.pop("checked_at")
    else:
        stale["checked_at"] = checked_at
    over.setdefault("party_name", PARTY)
    return _held(snoho(evidence=stale, **over))


async def _finished(db, job, days_ago: float = 1.0):
    await db.execute(text("UPDATE jobs SET finished_at = :t WHERE id = :j"),
                     {"t": datetime.now(UTC) - timedelta(days=days_ago), "j": job})
    await db.commit()


async def _evidence_of(db, rid) -> dict | None:
    return (await _ed(db, rid)).get("owner_evidence")


async def test_a_row_held_for_its_owner_is_verified_then_delivered_and_billed_once(
        db, business_user):
    job = await _job(db, business_user)
    await _finished(db, job)
    rid = await _row(db, business_user, job, _pending())
    used = await _used(db, business_user)
    assert late.deliver_completed_held_rows()["delivered"] == 0     # not qualified yet

    stats = ev.retry_held_owner_evidence()

    assert stats["candidates"] == 1 and stats["checked"] == 1 and stats["verified"] == 1
    evidence = await _evidence_of(db, rid)
    assert evidence["match"] == "verified" and evidence["revision"] == "rev-retry"
    assert evidence["pin"] == PIN and datetime.fromisoformat(evidence["checked_at"])
    assert late.deliver_completed_held_rows()["delivered"] == 1
    ed = await _ed(db, rid)
    assert DELIVERY_EXCLUDED_KEY not in ed and ed[late.LATE_KEY]["policy"] == "snohomish_v1"
    assert await _used(db, business_user) == used + 1
    assert ev.retry_held_owner_evidence()["candidates"] == 0         # delivered: never again


@pytest.mark.parametrize("checked_at,due", [
    (None, True), ("not a timestamp", True), ("2099-01-01Tgarbage", True),
    ("2099-01-01T00:00:00+00:00", True),                              # future: never trusted
    ("now", True), ("today", True), ("infinity", True),               # Postgres special inputs
    ("2026-13-01T00:00:00+00:00", True),                              # the shape, not a date
    ("25h", True), ("23h", False),
])
async def test_a_row_is_due_once_a_day(db, business_user, checked_at, due):
    if checked_at in ("25h", "23h"):
        checked_at = _ago(float(checked_at[:-1]))
    job = await _job(db, business_user)
    await _finished(db, job)
    rid = await _row(db, business_user, job, _pending(checked_at))

    assert ev.retry_held_owner_evidence()["checked"] == int(due)
    assert ((await _evidence_of(db, rid))["match"] == "verified") is due


async def test_a_roll_that_still_disagrees_is_recorded_and_not_asked_again_for_a_day(
        db, business_user):
    job = await _job(db, business_user)
    await _finished(db, job)
    rid = await _row(db, business_user, job, _pending(party_name="MARY ROE"))

    stats = ev.retry_held_owner_evidence()

    assert stats["checked"] == 1 and stats["verified"] == 0
    first = await _evidence_of(db, rid)
    assert first["match"] != "verified"
    assert ev.retry_held_owner_evidence()["candidates"] == 0         # checked today
    assert await _evidence_of(db, rid) == first
    assert late.deliver_completed_held_rows()["delivered"] == 0


async def test_rows_outside_the_retry_never_take_a_slot(db, business_user):
    job = await _job(db, business_user)
    await _finished(db, job)
    outside = [
        await _row(db, business_user, job, _pending(ed={"ts_number": None})),      # no event
        await _row(db, business_user, job, _pending(mailing_address=None)),       # no mailing
        await _row(db, business_user, job, _pending(ed={late.LATE_KEY: {"policy": "x"}})),
        await _row(db, business_user, job, _pending(), claim=False,
                   is_duplicate=True, duplicate_reason="prior_run"),
        await _row(db, business_user, job, _pending(), claim=False),             # no claim
    ]
    old_job = await _job(db, business_user)
    await _finished(db, old_job, days_ago=31)
    outside.append(await _row(db, business_user, old_job, _pending()))           # too old
    before = {rid: await _evidence_of(db, rid) for rid in outside}
    eligible = await _row(db, business_user, job, _pending())

    stats = ev.retry_held_owner_evidence(per_account=1)

    assert stats["candidates"] == 1 and stats["checked"] == 1       # the one slot is its
    assert (await _evidence_of(db, eligible))["match"] == "verified"
    for rid, evidence in before.items():
        assert await _evidence_of(db, rid) == evidence


@pytest.mark.parametrize("poison", ['"a\\u0000b"', "1e999999"])
async def test_a_document_jsonb_rejects_never_aborts_the_tick(db, business_user, poison):
    job = await _job(db, business_user)
    await _finished(db, job)
    spec = _pending()
    bad = await _row(db, business_user, job, {**spec, "enrichment_data": None})
    await db.execute(text("SET LOCAL session_replication_role = replica"))  # a row from before 205 cleaned them
    await db.execute(text("UPDATE results SET enrichment_data = CAST(:d AS json) WHERE id = :i"),
                     {"d": json.dumps(spec["enrichment_data"])[:-1] + f', "note": {poison}}}',
                      "i": bad})
    await db.commit()
    good = await _row(db, business_user, job, _pending())

    stats = ev.retry_held_owner_evidence()

    assert stats["candidates"] == 1 and stats["checked"] == 1 and stats["errors"] == 0
    assert (await _evidence_of(db, good))["match"] == "verified"


async def test_the_write_is_refused_when_the_row_changed_after_the_read(db, business_user):
    """Read, then something commits, then the write: an overlapping retry's fresh evidence,
    a lost claim, a lost mailing address. Each refuses the write."""
    _, read_sql, write_sql = ev._retry_statements()
    uid = str(business_user.id)

    async def setup():
        job = await _job(db, business_user)
        await _finished(db, job)
        rid = await _row(db, business_user, job, _pending())
        bounds = ev._retry_bounds(datetime.now(UTC))
        with rls_sync_session(uid) as s:
            cur = s.execute(read_sql, {"rid": rid, "uid": uid, "jid": job, **bounds}).mappings().first()
            s.rollback()
        assert cur is not None
        return job, rid, bounds, cur

    def write(job, rid, bounds, cur, observed=None):
        with rls_sync_session(uid) as s:
            n = s.execute(write_sql, {
                "rid": rid, "uid": uid, "jid": job, **bounds, "parcel": PIN, "party": PARTY,
                "observed": cur["observed"] if observed is None else observed,
                "ev": json.dumps({"source": "snohomish_owner_roll", "match": "verified"})}).rowcount
            s.commit()
            return n

    # An overlapping retry committed fresh evidence first: not due any more.
    job, rid, bounds, cur = await setup()
    fresh = _evidence("absent", party=PARTY)
    fresh["checked_at"] = datetime.now(UTC).isoformat()
    await db.execute(text(
        "UPDATE results SET enrichment_data = (enrichment_data::jsonb "
        "|| jsonb_build_object('owner_evidence', CAST(:e AS jsonb)))::json WHERE id = :i"),
        {"e": json.dumps(fresh), "i": rid})
    await db.commit()
    observed_now = (await db.execute(text(
        "SELECT (enrichment_data -> 'owner_evidence')::text FROM results WHERE id = :i"),
        {"i": rid})).scalar()
    assert write(job, rid, bounds, cur) == 0
    assert write(job, rid, bounds, cur, observed=observed_now) == 0   # due rechecked too
    assert (await _evidence_of(db, rid))["match"] == "absent"

    # The row no longer holds its claim (released, or taken by another row).
    job, rid, bounds, cur = await setup()
    await db.execute(text("DELETE FROM delivered_records WHERE first_result_id = :i"), {"i": rid})
    await db.commit()
    assert write(job, rid, bounds, cur) == 0

    # The mailing address is gone: the owner is no longer the only blocker.
    job, rid, bounds, cur = await setup()
    await db.execute(text("UPDATE results SET mailing_address = NULL WHERE id = :i"), {"i": rid})
    await db.commit()
    assert write(job, rid, bounds, cur) == 0

    # Control: nothing changed, the write lands.
    job, rid, bounds, cur = await setup()
    assert write(job, rid, bounds, cur) == 1


async def test_accounts_are_served_round_robin(db, business_user, starter_user):
    rows = {}
    for user in (business_user, starter_user):
        job = await _job(db, user)
        await _finished(db, job)
        rows[user.id] = [await _row(db, user, job, _pending()) for _ in range(2)]

    stats = ev.retry_held_owner_evidence(per_account=1)

    assert stats["candidates"] == 2 and stats["checked"] == 2
    for ids in rows.values():
        matches = [(await _evidence_of(db, rid))["match"] for rid in ids]
        assert matches.count("verified") == 1


async def test_switch_off_reads_and_writes_nothing(db, business_user, monkeypatch):
    monkeypatch.setattr(settings, "SNOHOMISH_LATE_DELIVERY_ENABLED", False, raising=False)
    job = await _job(db, business_user)
    await _finished(db, job)
    rid = await _row(db, business_user, job, _pending())

    stats = ev.retry_held_owner_evidence()

    assert stats["skipped"] and stats["candidates"] == 0
    assert (await _evidence_of(db, rid))["match"] == "unavailable"


def test_the_retry_runs_a_minute_before_each_delivery_tick():
    from src.workers.scheduler import app

    retry = app.conf.beat_schedule["retry-held-snohomish-owners"]
    deliver = app.conf.beat_schedule["deliver-completed-held-code-violations"]
    assert retry["task"] == "src.workers.snohomish_owner_evidence.retry_held_owner_evidence_task"
    assert sorted(m + 1 for m in retry["schedule"].minute) == sorted(deliver["schedule"].minute)
