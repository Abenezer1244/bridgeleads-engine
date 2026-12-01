"""Billing claims per record type (claim_scope, owner decision 2026-11-30).

Switch OFF (production today): every claim is stamped with its run's type, and a claim of
ANY type still blocks the same property, exactly as before.
Switch ON (after the cutover): a claim blocks only its own type, plus a legacy '*' claim
blocks every type. The ON schema (composite key, old key dropped) is built for the test
and restored after it; the suite runs one process at a time on the guarded test DB.
"""
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from src.config.settings import settings
from src.db.session import system_sync_session
from src.workers.property_identity import legacy_strong_signature
from src.workers.tasks_helpers import claim_scope

# The real billing signature of the property every helper writes (a transfer re-checks it).
HASH = legacy_strong_signature("1234567890", "1 SCOPE ST")


@pytest.fixture
def account():
    from src.api.auth import hash_password
    from src.db.models import User

    uid = str(uuid.uuid4())
    with system_sync_session() as db:
        db.add(User(id=uid, email=f"test_{uid[:8]}@test.bridgeleads.io",
                    password_hash=hash_password("TestPass123!"), plan="business",
                    records_used=0, records_limit=5000))
        db.commit()
    yield uid
    with system_sync_session() as db:
        db.execute(text("DELETE FROM users WHERE id = CAST(:u AS uuid)"), {"u": uid})
        db.commit()


def _run(uid, record_type):
    """A real config, job and one result on HASH; returns (job_id, row)."""
    sc, job, rid = str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())
    with system_sync_session() as db:
        db.execute(text("""
            INSERT INTO scraper_configs (id, user_id, name, county, state, record_type, fields,
                enrichment, schedule, deliver, skip_trace_enabled, active)
            VALUES (:sc, :u, 'scope', 'king', 'WA', :rt, '[]'::json, '[]'::json,
                    '{"frequency":"manual"}'::json, '{"format":"csv","emails":[]}'::json, false, true)
        """), {"sc": sc, "u": uid, "rt": record_type})
        db.execute(text("""
            INSERT INTO jobs (id, user_id, scraper_config_id, status, trigger, page_current,
                              page_total, record_count, retry_count)
            VALUES (:j, :u, :sc, 'running', 'manual', 0, 0, 0, 0)
        """), {"j": job, "u": uid, "sc": sc})
        db.execute(text("""
            INSERT INTO results (id, job_id, user_id, is_duplicate, property_address, parcel_id,
                                 dedup_hash, enrichment_data, created_at)
            VALUES (:r, :j, :u, false, '1 SCOPE ST', '1234567890', :h, '{}'::json, now())
        """), {"r": rid, "j": job, "u": uid, "h": HASH})
        db.commit()
    return job, SimpleNamespace(id=rid, dedup_hash=HASH, parcel_id="1234567890",
                                property_address="1 SCOPE ST")


def _claim(uid, record_type):
    job, row = _run(uid, record_type)
    with system_sync_session() as db:
        got = claim_scope.insert_claims(db, job_id=job, user_id=uid,
                                        record_type=record_type, rows=[row])
        db.commit()
    return got


def _claims(uid):
    with system_sync_session() as db:
        return sorted(r[0] for r in db.execute(text(
            "SELECT record_type FROM delivered_records WHERE user_id = CAST(:u AS uuid)"
        ), {"u": uid}))


def _blocking(uid, record_type):
    """The claim types that block a lead of ``record_type`` (the prior-run stamp's join)."""
    with system_sync_session() as db:
        return sorted(r[0] for r in db.execute(text(
            "SELECT dr.record_type FROM delivered_records dr "
            "WHERE dr.user_id = CAST(:u AS uuid) AND dr.dedup_hash = :h "
            f"AND {claim_scope.applies_sql('dr')}"
        ), {"u": uid, "h": HASH, "rt": record_type}))


@pytest.fixture
def scoped_schema(monkeypatch):
    """The post-cutover key: UNIQUE(user_id, dedup_hash, record_type), old key dropped."""
    with system_sync_session() as db:
        db.execute(text("ALTER TABLE delivered_records DROP CONSTRAINT uq_delivered_records_user_hash"))
        db.execute(text("CREATE UNIQUE INDEX uq_delivered_records_user_hash_type "
                        "ON delivered_records (user_id, dedup_hash, record_type)"))
        db.commit()
    monkeypatch.setattr(settings, "DEDUP_SCOPE_BY_RECORD_TYPE", True)
    try:
        yield
    finally:
        monkeypatch.setattr(settings, "DEDUP_SCOPE_BY_RECORD_TYPE", False)
        with system_sync_session() as db:
            db.execute(text("DELETE FROM delivered_records WHERE dedup_hash = :h"), {"h": HASH})
            db.execute(text("DROP INDEX uq_delivered_records_user_hash_type"))
            db.execute(text("ALTER TABLE delivered_records ADD CONSTRAINT "
                            "uq_delivered_records_user_hash UNIQUE (user_id, dedup_hash)"))
            db.commit()


def test_switch_off_stamps_the_type_and_any_type_still_blocks(account, monkeypatch):
    monkeypatch.setattr(settings, "DEDUP_SCOPE_BY_RECORD_TYPE", False)
    assert _claim(account, "probate") == {HASH}
    assert _claim(account, "tax_delinquent") == set(), "today: a probate claim blocks a tax lead"
    assert _claims(account) == ["probate"]
    assert _blocking(account, "tax_delinquent") == ["probate"]


def test_switch_on_each_type_is_its_own_lead(account, scoped_schema):
    assert _claim(account, "probate") == {HASH}
    assert _claim(account, "tax_delinquent") == {HASH}, "a new type is a new lead"
    assert _claim(account, "tax_delinquent") == set(), "the same type is still deduped"
    assert _claims(account) == ["probate", "tax_delinquent"]
    assert _blocking(account, "tax_delinquent") == ["tax_delinquent"]
    assert _blocking(account, "divorce") == []


def test_switch_on_a_legacy_claim_blocks_every_type(account, scoped_schema):
    with system_sync_session() as db:
        db.execute(text("INSERT INTO delivered_records (id, user_id, dedup_hash, record_type) "
                        "VALUES (:i, CAST(:u AS uuid), :h, '*')"),
                   {"i": str(uuid.uuid4()), "u": account, "h": HASH})
        db.commit()
    assert _claim(account, "probate") == set()
    assert _claim(account, "tax_delinquent") == set()
    assert _claims(account) == ["*"]
    assert _blocking(account, "probate") == ["*"]


def _found_again_in_a_tax_run(uid):
    """A probate claim whose anchor is purged, and a tax run whose row on the same
    property was flagged prior_run against it, then found an address."""
    from src.workers.tasks_helpers.dedup import transfer_undelivered_claims  # noqa: F401

    probate_job, _ = _run(uid, "probate")
    with system_sync_session() as db:
        db.execute(text("INSERT INTO delivered_records (id, user_id, dedup_hash, first_job_id, "
                        "record_type) VALUES (:i, CAST(:u AS uuid), :h, CAST(:j AS uuid), 'probate')"),
                   {"i": str(uuid.uuid4()), "u": uid, "h": HASH, "j": probate_job})
        db.commit()
    tax_job, row = _run(uid, "tax_delinquent")
    with system_sync_session() as db:
        db.execute(text("UPDATE jobs SET status = 'enriching' WHERE id = CAST(:j AS uuid)"),
                   {"j": tax_job})
        db.execute(text("UPDATE results SET is_duplicate = true, duplicate_reason = 'prior_run', "
                        "duplicate_source_job_id = CAST(:p AS uuid) WHERE id = CAST(:r AS uuid)"),
                   {"p": probate_job, "r": row.id})
        db.commit()
    return tax_job, row.id


def _transfer(uid, job_id):
    from src.workers.tasks_helpers.dedup import transfer_undelivered_claims

    with system_sync_session() as db:
        moved = transfer_undelivered_claims(db, job_id, uid, "tax_delinquent")
        db.commit()
        dup = db.execute(text("SELECT is_duplicate FROM results WHERE job_id = CAST(:j AS uuid)"),
                         {"j": job_id}).scalar()
    return moved, dup


def test_switch_off_another_types_claim_still_hides_the_lead(account, monkeypatch):
    monkeypatch.setattr(settings, "DEDUP_SCOPE_BY_RECORD_TYPE", False)
    tax_job, _ = _found_again_in_a_tax_run(account)
    assert _transfer(account, tax_job) == (0, True), "today: a probate claim settles the hash"
    assert _claims(account) == ["probate"]


def test_switch_on_a_tax_run_takes_its_own_claim_beside_a_probate_one(account, scoped_schema):
    tax_job, _ = _found_again_in_a_tax_run(account)
    assert _transfer(account, tax_job) == (1, False), "the tax lead is delivered"
    assert _claims(account) == ["probate", "tax_delinquent"]
    assert _transfer(account, tax_job) == (0, False), "taken once"


def _undelivered_holder(uid, record_type, scope):
    """A run that failed before billing, holding a live claim (scope ``scope``) on HASH."""
    job, row = _run(uid, record_type)
    with system_sync_session() as db:
        db.execute(text("UPDATE jobs SET status = 'failed' WHERE id = CAST(:j AS uuid)"), {"j": job})
        db.execute(text(
            "INSERT INTO delivered_records (id, user_id, dedup_hash, first_result_id, first_job_id, "
            "parcel_id, property_address, record_type) VALUES (:i, CAST(:u AS uuid), :h, "
            "CAST(:r AS uuid), CAST(:j AS uuid), '1234567890', '1 SCOPE ST', :s)"),
            {"i": str(uuid.uuid4()), "u": uid, "h": HASH, "r": row.id, "j": job, "s": scope})
        db.commit()
    return job


def _flagged_tax_run(uid, source_job):
    tax_job, row = _run(uid, "tax_delinquent")
    with system_sync_session() as db:
        db.execute(text("UPDATE jobs SET status = 'enriching' WHERE id = CAST(:j AS uuid)"),
                   {"j": tax_job})
        db.execute(text("UPDATE results SET is_duplicate = true, duplicate_reason = 'prior_run', "
                        "duplicate_source_job_id = CAST(:p AS uuid) WHERE id = CAST(:r AS uuid)"),
                   {"p": source_job, "r": row.id})
        db.commit()
    return tax_job


def _claim_row(uid):
    with system_sync_session() as db:
        return db.execute(text("SELECT record_type, first_job_id::text FROM delivered_records "
                               "WHERE user_id = CAST(:u AS uuid)"), {"u": uid}).one()


def test_switch_off_a_transfer_moves_the_type_with_the_claim(account, monkeypatch):
    monkeypatch.setattr(settings, "DEDUP_SCOPE_BY_RECORD_TYPE", False)
    holder = _undelivered_holder(account, "probate", "probate")
    tax_job = _flagged_tax_run(account, holder)
    assert _transfer(account, tax_job) == (1, False)
    assert tuple(_claim_row(account)) == ("tax_delinquent", tax_job),         "provenance and scope move in one statement"


def test_switch_on_a_legacy_claim_is_never_transferred(account, scoped_schema):
    holder = _undelivered_holder(account, "probate", "*")
    tax_job = _flagged_tax_run(account, holder)
    assert _transfer(account, tax_job) == (0, True)
    assert tuple(_claim_row(account)) == ("*", holder)


def test_one_batch_with_a_repeated_hash_and_empty_fields_claims_each_hash_once(account, monkeypatch):
    monkeypatch.setattr(settings, "DEDUP_SCOPE_BY_RECORD_TYPE", False)
    job, row = _run(account, "probate")
    other = str(uuid.uuid4())
    with system_sync_session() as db:
        db.execute(text("INSERT INTO results (id, job_id, user_id, is_duplicate, dedup_hash, "
                        "enrichment_data, created_at) VALUES (CAST(:r AS uuid), CAST(:j AS uuid), "
                        "CAST(:u AS uuid), false, 'weakhash', '{}'::json, now())"),
                   {"r": other, "j": job, "u": account})
        db.commit()
    twin = SimpleNamespace(id=other, dedup_hash=HASH, parcel_id=None, property_address=None)
    weak = SimpleNamespace(id=other, dedup_hash="weakhash", parcel_id=None, property_address=None)
    with system_sync_session() as db:
        got = claim_scope.insert_claims(db, job_id=job, user_id=account,
                                        record_type="probate", rows=[row, twin, weak])
        db.commit()
        stored = db.execute(text(
            "SELECT dedup_hash, first_result_id::text, parcel_id, property_address "
            "FROM delivered_records WHERE user_id = CAST(:u AS uuid) ORDER BY dedup_hash"
        ), {"u": account}).all()
    assert got == {HASH, "weakhash"}
    assert [tuple(r) for r in stored] == sorted([
        (HASH, row.id, "1234567890", "1 SCOPE ST"), ("weakhash", other, None, None)])


# ── Phase 3: enrichment reuse across record types ────────────────────────────

ADDR = "1 SCOPE ST, SEATTLE, WA 98101"
PARCEL = "1234567890"
FULL = legacy_strong_signature(PARCEL, ADDR)


def _lead(uid, record_type, *, duplicate=False, amount=None, traced_subject=None):
    """A run of ``record_type`` with one lead on FULL, its claim when it is not a
    duplicate, and (traced_subject) a settled trace bought for that subject."""
    job, _ = _run(uid, record_type)
    rid = str(uuid.uuid4())
    with system_sync_session() as db:
        db.execute(text("DELETE FROM results WHERE job_id = CAST(:j AS uuid)"), {"j": job})
        db.execute(text("""
            INSERT INTO results (id, job_id, user_id, is_duplicate, duplicate_reason, party_name,
                property_address, parcel_id, dedup_hash, delinquent_amount, enrichment_data,
                skip_trace_status, skip_trace_attempted_at, skip_trace_subject_hash, phone,
                created_at)
            VALUES (CAST(:r AS uuid), CAST(:j AS uuid), CAST(:u AS uuid), :dup, :why,
                'JANE DOE', :a, :p, :h, :amt, '{}'::json, :st, :at, :subj, :phone, now())
        """), {"r": rid, "j": job, "u": uid, "dup": duplicate,
               "why": "prior_run" if duplicate else None, "a": ADDR, "p": PARCEL, "h": FULL,
               "amt": amount, "st": "hit" if traced_subject else "not_attempted",
               "at": datetime.now(UTC) if traced_subject else None,
               "subj": traced_subject, "phone": "2065550100" if traced_subject else None})
        if not duplicate:
            db.execute(text(
                "INSERT INTO delivered_records (id, user_id, dedup_hash, first_result_id, "
                "first_job_id, parcel_id, property_address, record_type) VALUES (:i, "
                "CAST(:u AS uuid), :h, CAST(:r AS uuid), CAST(:j AS uuid), :p, :a, :rt)"),
                {"i": str(uuid.uuid4()), "u": uid, "h": FULL, "r": rid, "j": job, "p": PARCEL,
                 "a": ADDR, "rt": record_type})
        db.commit()
    return job, rid


def _subject_of(uid, rid):
    from src.db.models import Result
    from src.scrapers.enrichment.skip_trace import build_pending_row_payload, payload_subject_key

    with system_sync_session() as db:
        payload = build_pending_row_payload(db.get(Result, rid))
    assert payload, "the test lead must be traceable"
    return payload_subject_key(uid, payload)


def _reuse(uid, job):
    from src.workers.tasks_helpers.enrich import _reuse_enrichment_for_duplicates

    with system_sync_session() as db:
        return _reuse_enrichment_for_duplicates(db, SimpleNamespace(user_id=uid), job)


def _lead_row(rid):
    with system_sync_session() as db:
        return db.execute(text("SELECT phone, skip_trace_source, delinquent_amount FROM results "
                               "WHERE id = CAST(:r AS uuid)"), {"r": rid}).one()


def _cleanup_full():
    with system_sync_session() as db:
        db.execute(text("DELETE FROM delivered_records WHERE dedup_hash = :h"), {"h": FULL})
        db.commit()


def test_switch_on_a_new_tax_lead_takes_nothing_from_a_probate_claim(account, scoped_schema):
    """Property data never crosses types. Contacts for the same owner come from the
    subject-keyed cache at skip-trace enqueue, under its eligibility and privacy checks."""
    try:
        tax_job, tax_rid = _lead(account, "tax_delinquent")
        subject = _subject_of(account, tax_rid)
        _lead(account, "probate", amount=999, traced_subject=subject)
        assert _reuse(account, tax_job) == 0
        assert tuple(_lead_row(tax_rid)) == (None, None, None)
    finally:
        _cleanup_full()


def test_switch_on_a_legacy_claim_blocks_but_donates_nothing(account, scoped_schema):
    try:
        _, anchor = _lead(account, "probate", amount=333)
        with system_sync_session() as db:
            db.execute(text("UPDATE delivered_records SET record_type = '*' WHERE first_result_id "
                            "= CAST(:r AS uuid)"), {"r": anchor})
            db.commit()
        job, rid = _lead(account, "tax_delinquent", duplicate=True)
        _reuse(account, job)
        assert _lead_row(rid)[2] is None
    finally:
        _cleanup_full()


def test_switch_on_a_duplicate_takes_its_own_types_donor(account, scoped_schema):
    try:
        _lead(account, "probate", amount=111)
        _lead(account, "tax_delinquent", amount=222)
        job, rid = _lead(account, "tax_delinquent", duplicate=True)
        _reuse(account, job)
        assert _lead_row(rid)[2] == 222
    finally:
        _cleanup_full()


def test_switch_off_a_new_lead_is_not_a_reuse_target(account, monkeypatch):
    monkeypatch.setattr(settings, "DEDUP_SCOPE_BY_RECORD_TYPE", False)
    try:
        tax_job, tax_rid = _lead(account, "tax_delinquent")
        subject = _subject_of(account, tax_rid)
        # Another run traced the property without holding the claim (released).
        _lead(account, "probate", duplicate=True, traced_subject=subject)
        assert _reuse(account, tax_job) == 0
        assert _lead_row(tax_rid)[0] is None
    finally:
        _cleanup_full()


def _unanswered_lookup(uid, record_type, *, keep_claim=True):
    """An earlier run's lookup on FULL that was charged but never answered."""
    job, rid = _lead(uid, record_type)
    with system_sync_session() as db:
        db.execute(text("""
            INSERT INTO pending_skip_trace_rows (id, job_id, result_id, user_id, property_address,
                first_name, last_name, status, submitted_at)
            VALUES (gen_random_uuid(), CAST(:j AS uuid), CAST(:r AS uuid), CAST(:u AS uuid), :a,
                    'JANE', 'DOE', 'unmatched', now())
        """), {"j": job, "r": rid, "u": uid, "a": ADDR})
        if not keep_claim:  # released: the run failed before billing
            db.execute(text("DELETE FROM delivered_records WHERE first_result_id = CAST(:r AS uuid)"),
                       {"r": rid})
        db.commit()


def _settle_new_tax_lead(uid):
    """A persisted new tax lead on FULL, run through the settle. Returns (left, settled, status)."""
    from src.db.models import Result
    from src.workers.tasks_helpers.enrich import settle_charged_unanswered

    _, rid = _lead(uid, "tax_delinquent")
    with system_sync_session() as db:
        rec = db.get(Result, rid)
        left, settled = settle_charged_unanswered(db, uid, [rec])
        status = rec.skip_trace_status
        db.rollback()
    return len(left), settled, status


def test_switch_on_a_new_lead_is_not_bought_again_after_another_types_unanswered_lookup(
        account, scoped_schema):
    try:
        _unanswered_lookup(account, "probate")
        assert _settle_new_tax_lead(account) == (0, 1, "errored")
    finally:
        _cleanup_full()


def test_switch_on_a_same_type_lead_after_a_released_claim_stays_eligible(
        account, scoped_schema):
    try:
        _unanswered_lookup(account, "tax_delinquent", keep_claim=False)
        assert _settle_new_tax_lead(account) == (1, 0, "not_attempted")
    finally:
        _cleanup_full()


def test_switch_off_a_new_lead_is_never_settled(account, monkeypatch):
    monkeypatch.setattr(settings, "DEDUP_SCOPE_BY_RECORD_TYPE", False)
    try:
        _unanswered_lookup(account, "probate", keep_claim=False)
        assert _settle_new_tax_lead(account) == (1, 0, "not_attempted"), "unchanged today"
    finally:
        _cleanup_full()
