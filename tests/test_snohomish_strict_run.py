"""Snohomish strict qualification through the real run_scrape_job (phase 2b-ii).

The whole production task runs against the real test DB and Redis. Only the county
portal (`_run_scraper`) is replaced, as in
tests/test_job_degradations_wiring.py. The owner index is a real one, built from a
real-format roll export into a temp cache and published, so the run path's inline
evidence reads it exactly as production does.

Switch on: the verified lead is delivered and billed; the owner mismatch and the owner
not on record are held (never billed or exported), with their reasons frozen. Switch off:
nothing is stamped and every lead is delivered, as before this change.
"""
from __future__ import annotations

import csv
import io
import json
import uuid
import zipfile
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import select, text

from src.api.auth import hash_password
from src.api.lead_actionability import shown_condition
from src.api.lead_qualification import party_fingerprint, stamp_snohomish
from src.api.run_breakdown import PARTITION_SQL
from src.config import settings
from src.db.models import Job, Result, ScraperConfig, User
from src.db.session import SyncSessionLocal
from src.scrapers.base_scraper import ScrapedRecord
from src.scrapers.enrichment import snohomish_assessor_roll as roll
from src.scrapers.enrichment import snohomish_owner_roll as owner_roll
from src.utils.data_exporter import DataExporter
from src.workers import tasks
from src.workers.snohomish_owner_evidence import prepare_run, record_owner_evidence
from src.workers.tasks_helpers.dedup import sort_key_for

HEADER = ["ID", "PropId", "parcel_number", "Role", "PartyName",
          "line_1", "line_2", "line_3", "city", "State", "zip_postal_code"]

# The exact accounts this file created; teardown deletes only these.
_USERS: list[str] = []


def _parcels():
    """Three fresh 14-digit parcels per test: verified, mismatch, absent."""
    base = 90_000_000_000_000 + uuid.uuid4().int % 9_000_000_000_000
    return [f"{base + i:014d}" for i in range(3)]


@pytest.fixture(autouse=True)
def _cleanup():
    """These tests create accounts through the sync session, which the async `db`
    fixture's teardown never sees: delete exactly the accounts they made, children first."""
    yield
    ids, _USERS[:] = list(_USERS), []
    if not ids:
        return
    with SyncSessionLocal() as s:
        s.execute(text("DELETE FROM job_logs WHERE job_id IN (SELECT id FROM jobs "
                       "WHERE user_id = ANY(CAST(:ids AS uuid[])))"), {"ids": ids})
        for table in ("results", "property_list_membership",
                      "delivered_records", "jobs", "scraper_configs", "users"):
            key = "id" if table == "users" else "user_id"
            s.execute(text(f"DELETE FROM {table} WHERE {key} = ANY(CAST(:ids AS uuid[]))"),  # noqa: S608
                      {"ids": ids})
        s.commit()


def _new_user(s, prefix: str, start: datetime) -> User:
    user = User(
        id=str(uuid.uuid4()), email=f"{prefix}_{uuid.uuid4().hex[:8]}@test.bridgeleads.io",
        password_hash=hash_password("TestPass123!"), plan="business",
        records_limit=5000, records_used=0, subscription_status="active",
        quota_anchor_at=start, quota_period_start=start,
        quota_period_end=start + timedelta(days=30), records_period_start=start,
    )
    s.add(user)
    s.flush()
    _USERS.append(user.id)
    return user


@pytest.fixture
def snoho(monkeypatch, tmp_path):
    """snoho(strict) -> (job_id, parcels, files): a Snohomish tax run for a fresh
    account; ``files`` collects the bytes of every file the run built."""
    monkeypatch.setattr(roll, "_CACHE_DIR", tmp_path)
    monkeypatch.setattr(owner_roll, "_MIN_TAXPAYER_PARCELS", 3)
    files: list[bytes] = []

    build = DataExporter.export

    def _export(self, *args, **kwargs):
        path = build(self, *args, **kwargs)
        files.append(Path(path).read_bytes())
        return path

    monkeypatch.setattr(DataExporter, "export", _export)

    def make(strict: bool):
        monkeypatch.setattr(settings, "SNOHOMISH_STRICT_QUALIFICATION", strict)
        verified, mismatch, absent = parcels = _parcels()
        # The roll: owners for the first two parcels, plus filler for the coverage canary.
        buf = io.StringIO()
        w = csv.writer(buf, lineterminator="\n")
        w.writerow(HEADER)
        owners = {verified.lstrip("0"): "DOE JANE", mismatch.lstrip("0"): "SMITH JOHN"}
        owners.update({str(10_000_000 + i): f"FILLER OWNER{i}" for i in range(5)})
        for k, name in owners.items():
            w.writerow(["1", "1", k, "Taxpayer", "T", "1 MAIN ST", "", "", "EVERETT", "WA", "98201"])
            w.writerow(["1", "1", k, "Owner", name, "", "", "", "", "", ""])
        with zipfile.ZipFile(tmp_path / "roll.zip", "w") as z:
            z.writestr("NameAddr.csv", buf.getvalue())
        owner_roll.build_index(tmp_path / "roll.zip", "rev-e2e")

        parties = {verified: "JANE DOE", mismatch: "MARY ROE", absent: "ANN POE"}

        async def _portal(*_a, **_k):
            return [
                ScrapedRecord(
                    party_name=party, parcel_id=pin,
                    property_address=f"{i + 1} STRICT AVE, EVERETT, WA 98201",
                    mailing_address=f"PO BOX {i + 1}, EVERETT, WA 98201",
                    raw_html_hash=f"{pin}{i:04d}",
                    enrichment_data={"source": "snohomish_county_delinquent_taxes",
                                     "delinquent_amount": "1059.02", "bill_year": 2025,
                                     "account_number": pin},
                )
                for i, (pin, party) in enumerate(parties.items())
            ]

        monkeypatch.setattr(tasks, "_run_scraper", _portal)
        start = datetime.now(UTC) - timedelta(days=10)
        with SyncSessionLocal() as s:
            user = _new_user(s, "snoho", start)
            config = ScraperConfig(
                id=str(uuid.uuid4()), user_id=user.id, name="Snohomish strict",
                county="snohomish", state="WA", record_type="tax_delinquent",
                fields=["party_name", "property_address"], enrichment=[],
                schedule={"frequency": "manual"}, deliver={"format": "csv", "emails": []},
                active=True,
            )
            s.add(config)
            s.flush()
            job = Job(id=str(uuid.uuid4()), user_id=user.id, scraper_config_id=config.id,
                      status="pending", trigger="manual")
            s.add(job)
            s.commit()
            return job.id, parcels, files

    return make


def _rows(job_id):
    with SyncSessionLocal() as s:
        return {r.parcel_id: r for r in s.execute(text(
            "SELECT parcel_id, enrichment_data::text AS ed FROM results WHERE job_id = :j"),
            {"j": job_id})}


def _job(job_id):
    with SyncSessionLocal() as s:
        return s.execute(text("SELECT status, billed_count FROM jobs WHERE id = :j"),
                         {"j": job_id}).one()


def test_switch_on_delivers_only_the_verified_owner_and_holds_the_rest(snoho):
    job_id, (verified, mismatch, absent), files = snoho(strict=True)
    tasks.run_scrape_job.apply(args=[job_id])
    status, billed = _job(job_id)
    assert status == "done"
    assert billed == 1
    rows = {pin: json.loads(r.ed) for pin, r in _rows(job_id).items()}
    for ed in rows.values():
        assert ed["qualification_policy"] == "snohomish_v1"
        assert ed["qualification_record_type"] == "tax_delinquent"
    assert rows[verified]["owner_evidence"]["match"] == "verified"
    assert "delivery_excluded_reason" not in rows[verified]
    assert rows[mismatch]["delivery_excluded_reason"] == "not_qualified"
    assert rows[mismatch]["qualification_hold"] == {"reasons": ["owner_conflict"],
                                                    "policy": "snohomish_v1"}
    assert rows[absent]["delivery_excluded_reason"] == "not_qualified"
    assert rows[absent]["qualification_hold"]["reasons"] == ["owner_not_on_record"]
    # The delivered file (the last file is the post-enrichment re-export) names only
    # the verified owner's lead.
    final = files[-1].decode("utf-8")
    assert "JANE DOE" in final
    assert "MARY ROE" not in final and "ANN POE" not in final


def test_switch_off_changes_nothing(snoho):
    job_id, parcels, files = snoho(strict=False)
    tasks.run_scrape_job.apply(args=[job_id])
    status, billed = _job(job_id)
    assert status == "done"
    assert billed == 3
    for r in _rows(job_id).values():
        ed = json.loads(r.ed)
        assert "qualification_policy" not in ed
        assert "delivery_excluded_reason" not in ed
    final = files[-1].decode("utf-8")
    assert all(name in final for name in ("JANE DOE", "MARY ROE", "ANN POE"))


def test_owner_index_failure_fails_the_strict_run_unbilled(snoho, monkeypatch):
    job_id, _parcels_, _files = snoho(strict=True)

    def _broken(_pins):
        raise OSError("owner index unreadable")

    monkeypatch.setattr(owner_roll, "resolve_owners_published", _broken)
    tasks.run_scrape_job.apply(args=[job_id])
    status, billed = _job(job_id)
    assert status == "failed"
    assert not billed


# ─── prepare_run: a run is wholly under the policy or not at all ────────────

def _job_with_rows(eds, record_type="pre_foreclosure", parcel="00437860401300"):
    """A Snohomish job with one row per enrichment_data in ``eds``; returns
    (job_id, user_id, [row ids])."""
    start = datetime.now(UTC)
    with SyncSessionLocal() as s:
        user = _new_user(s, "prep", start)
        cfg = ScraperConfig(id=str(uuid.uuid4()), user_id=user.id, name="prep", county="snohomish",
                            state="WA", record_type=record_type, fields=["party_name"],
                            enrichment=[], schedule={"frequency": "manual"},
                            deliver={"format": "csv", "emails": []})
        s.add(cfg)
        s.flush()
        job = Job(id=str(uuid.uuid4()), user_id=user.id, scraper_config_id=cfg.id,
                  status="enriching", trigger="manual")
        s.add(job)
        s.flush()
        ids = []
        for ed in eds:
            rid = str(uuid.uuid4())
            s.add(Result(id=rid, job_id=job.id, user_id=user.id, parcel_id=parcel,
                         party_name="JANE DOE", source_fingerprint=rid, enrichment_data=ed))
            ids.append(rid)
        s.commit()
        return job.id, user.id, ids


def _prepare(job_id, user_id, enabled):
    with SyncSessionLocal() as s:
        out = prepare_run(s, job_id, user_id, county="snohomish",
                          record_type="pre_foreclosure", enabled=enabled)
        s.commit()
    return out


def _ed(rid):
    with SyncSessionLocal() as s:
        return json.loads(s.execute(text("SELECT enrichment_data::text FROM results WHERE id = :i"),
                                    {"i": rid}).scalar_one())


STAMPED = stamp_snohomish({"ts_number": "TS-1"}, "pre_foreclosure")


def test_a_row_an_earlier_attempt_left_unstamped_is_stamped_when_on():
    job_id, user_id, (rid,) = _job_with_rows([{"ts_number": "TS-1"}])
    assert _prepare(job_id, user_id, enabled=True) is True
    ed = _ed(rid)
    assert ed["qualification_policy"] == "snohomish_v1" and ed["ts_number"] == "TS-1"
    assert ed["owner_evidence"]["match"] == "unavailable"   # no published index in this test


def test_switching_off_stamps_the_rest_of_a_stamped_run():
    """A retry with the switch off, after an attempt with it on: the run stays wholly
    under the policy, so its new unstamped rows are stamped too (never left outside
    both this hold and the no-address hold)."""
    job_id, user_id, (old, new) = _job_with_rows([STAMPED, {"ts_number": "TS-2"}])
    assert _prepare(job_id, user_id, enabled=False) is True
    assert _ed(old)["qualification_policy"] == "snohomish_v1"
    assert _ed(new)["qualification_policy"] == "snohomish_v1"
    assert _ed(new)["qualification_record_type"] == "pre_foreclosure"


def test_off_and_unstamped_is_not_under_the_policy():
    job_id, user_id, (rid,) = _job_with_rows([{"ts_number": "TS-1"}])
    assert _prepare(job_id, user_id, enabled=False) is False
    assert "qualification_policy" not in _ed(rid)


@pytest.mark.parametrize("bad", [["not", "an", "object"], {"qualification_policy": "other_v9"}])
def test_a_row_that_cannot_carry_the_policy_fails_the_prep(bad):
    job_id, user_id, _ids = _job_with_rows([{"ts_number": "TS-1"}, bad])
    with pytest.raises(RuntimeError):
        _prepare(job_id, user_id, enabled=True)


def test_the_backfill_after_done_never_rewrites_a_strict_row():
    """The post-DONE shadow task must not replace the evidence a strict run qualified
    and billed on; an unstamped row of the same kind still gets evidence."""
    job_id, user_id, (strict, legacy) = _job_with_rows(
        [STAMPED, {"ts_number": "TS-2"}], parcel=None)
    with SyncSessionLocal() as s:
        record_owner_evidence(s, job_id, user_id)   # published_only=False: the backfill
        s.commit()
    assert "owner_evidence" not in _ed(strict)
    assert _ed(legacy)["owner_evidence"]["match"] == "no_parcel"


# ─── an unqualified Snohomish copy is not shown as already delivered ────────

def _copy_row(match: str):
    pin, party = "00437860401300", "JANE DOE"
    ed = stamp_snohomish({"account_number": pin}, "tax_delinquent")
    ed["owner_evidence"] = {"source": "snohomish_owner_roll", "pin": pin,
                            "party_fp": party_fingerprint(party), "match": match}
    with SyncSessionLocal() as s:
        user = _new_user(s, "copy", datetime.now(UTC))
        cfg = ScraperConfig(id=str(uuid.uuid4()), user_id=user.id, name="copy", county="snohomish",
                            state="WA", record_type="tax_delinquent", fields=["party_name"],
                            enrichment=[], schedule={"frequency": "manual"},
                            deliver={"format": "csv", "emails": []})
        s.add(cfg)
        s.flush()
        job = Job(id=str(uuid.uuid4()), user_id=user.id, scraper_config_id=cfg.id,
                  status="done", trigger="manual")
        s.add(job)
        s.flush()
        rid = str(uuid.uuid4())
        s.add(Result(id=rid, job_id=job.id, user_id=user.id, parcel_id=pin, party_name=party,
                     property_address="1 STRICT AVE, EVERETT, WA 98201",
                     mailing_address="PO BOX 1, EVERETT, WA 98201",
                     delinquent_amount=Decimal("1059.02"), delinquent_bill_year=2025,
                     is_duplicate=True, duplicate_reason="prior_run",
                     source_fingerprint=rid, enrichment_data=ed))
        s.commit()
        shown = s.execute(select(Result.id).where(Result.job_id == job.id, shown_condition())).all()
        buckets = dict(s.execute(PARTITION_SQL, {"jid": job.id, "uid": user.id}).all())
    return shown, buckets


def test_an_unqualified_snohomish_copy_is_neither_listed_nor_counted_as_delivered():
    shown, buckets = _copy_row("mismatch")
    assert shown == []
    assert buckets == {"not_qualified": 1}


def test_a_qualified_snohomish_copy_is_listed_as_already_delivered():
    shown, buckets = _copy_row("verified")
    assert len(shown) == 1
    assert buckets == {"already_delivered": 1}


# ─── the survivor election prefers a qualified Snohomish row ────────────────

def test_a_qualified_sibling_wins_the_election_over_an_unqualified_one():
    pin, party = "00437860401300", "JANE DOE"

    def member(rid, match, recorded):
        ed = stamp_snohomish({"account_number": pin}, "tax_delinquent")
        ed["owner_evidence"] = {"source": "snohomish_owner_roll", "pin": pin,
                                "party_fp": party_fingerprint(party), "match": match}
        return {"id": rid, "dedup_hash": "h", "parcel_id": pin, "party_name": party,
                "property_address": "1 STRICT AVE, EVERETT, WA 98201",
                "mailing_address": "PO BOX 1, EVERETT, WA 98201",
                "date_recorded": recorded, "heirs": None, "legal_description": None,
                "auction_date": None, "delinquent_amount": Decimal("1059.02"),
                "delinquent_bill_year": 2025, "enrichment_data": json.dumps(ed)}

    older_mismatch = member("a", "mismatch", date(2025, 1, 1))
    newer_verified = member("b", "verified", date(2025, 6, 1))
    key = sort_key_for("tax_delinquent")
    assert sorted([older_mismatch, newer_verified], key=key)[0]["id"] == "b"
    # Without the policy the type's own order decides: the older row.
    for m in (older_mismatch, newer_verified):
        m["enrichment_data"] = None
    assert sorted([older_mismatch, newer_verified], key=key)[0]["id"] == "a"


# ─── a retry under the policy: fenced, and legacy holds decided afresh ──────

def test_prep_is_fenced_on_the_attempt_before_it_writes():
    """A superseded worker must never rewrite stamps or evidence a replacement attempt
    qualified and billed on: the prep locks the job row and checks ownership first."""
    import inspect

    body = inspect.getsource(tasks.run_scrape_job)
    fence = body.index("_prep_exit = finalize_exit(\n"
                       "                    attempt_state(db, job_id, _boot_user_id, attempt_token))")
    assert body.index('if _prep_exit == "terminalized":', fence) < body.index(
        "_under = _owner_ev.prepare_run(")
    assert fence < body.index("_under = _owner_ev.prepare_run(")


def test_a_legacy_no_address_hold_is_cleared_for_the_qualification_hold():
    held = {**STAMPED, "delivery_excluded_reason": "no_address"}
    legacy = {"ts_number": "TS-2", "delivery_excluded_reason": "no_address"}
    job_id, user_id, (a, b) = _job_with_rows([held, legacy])
    assert _prepare(job_id, user_id, enabled=True) is True
    for rid in (a, b):
        ed = _ed(rid)
        assert ed["qualification_policy"] == "snohomish_v1"
        assert "delivery_excluded_reason" not in ed


def test_legacy_no_address_late_delivery_never_takes_a_strict_row():
    from src.workers.cv_late_delivery import _HELD

    strict = {**STAMPED, "delivery_excluded_reason": "no_address"}
    legacy = {"ts_number": "TS-2", "delivery_excluded_reason": "no_address"}
    job_id, _user_id, (s_id, l_id) = _job_with_rows([strict, legacy])
    with SyncSessionLocal() as s:
        held = {r[0] for r in s.execute(text(
            f"SELECT r.id::text FROM results r WHERE r.job_id = :j AND {_HELD}"),  # noqa: S608
            {"j": job_id})}
    assert held == {l_id}
