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
    """The post-cutover key: UNIQUE(user_id, dedup_hash, record_type), old key dropped.
    Built for the test and restored after it (the cutover migration builds it)."""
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


def _lead(uid, record_type, *, duplicate=False, amount=None, traced_subject=None, claim=True):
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
        if not duplicate and claim:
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


# ── Phase 4: operator scripts ────────────────────────────────────────────────

def _script(name):
    """Load an operator script fresh, so it reads the switch as it is now."""
    import importlib.util
    import pathlib

    path = pathlib.Path(__file__).resolve().parents[1] / "scripts" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"_p4_{name}", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _orphaned_tax_copy(uid):
    """A delivered probate lead, and a finished tax run whose copy of the same property
    is flagged prior_run with no tax claim behind it."""
    probate_job, _ = _lead(uid, "probate")
    tax_job, tax_rid = _lead(uid, "tax_delinquent", duplicate=True)
    with system_sync_session() as db:
        db.execute(text("UPDATE jobs SET status = 'done' WHERE id IN (CAST(:a AS uuid), "
                        "CAST(:b AS uuid))"), {"a": probate_job, "b": tax_job})
        db.commit()
    return tax_job, tax_rid


def _repair(uid, tax_job):
    mod = _script("repair_orphaned_duplicate_flags")
    p = {"uid": uid, "jid": tax_job}
    with system_sync_session() as db:
        winners = db.execute(text(mod._Q_SUMMARY), p).one().winners
        claimed = [str(x) for x in db.execute(text(mod._Q_CLAIM), p).scalars()]
        db.commit()
    return winners, claimed


def test_switch_off_the_repair_sees_no_orphan_behind_another_types_claim(account, monkeypatch):
    monkeypatch.setattr(settings, "DEDUP_SCOPE_BY_RECORD_TYPE", False)
    try:
        tax_job, _ = _orphaned_tax_copy(account)
        assert _repair(account, tax_job) == (0, [])
    finally:
        _cleanup_full()


def test_switch_on_the_repair_restores_a_tax_copy_no_tax_claim_backs(account, scoped_schema):
    try:
        tax_job, tax_rid = _orphaned_tax_copy(account)
        assert _repair(account, tax_job) == (1, [tax_rid])
        assert _claims(account) == ["probate", "tax_delinquent"]
        assert _repair(account, tax_job) == (0, []), "claimed once"
    finally:
        _cleanup_full()


def _run_every_operator_statement():
    """Every read-only diagnostic plus the provenance backfill write, rolled back."""
    with system_sync_session() as db:
        for _, sql in _script("diag_verify_repair_invariants").CHECKS:
            db.execute(text(sql)).all()
        for _, sql in _script("diag_same_run_anchor_drift").QUERIES:
            db.execute(text(sql)).all()
        backfill = _script("backfill_duplicate_provenance")
        db.execute(text(backfill.PREVIEW)).one()
        db.execute(text(backfill.BACKFILL))
        db.rollback()


def test_switch_off_every_operator_statement_runs(account, monkeypatch):
    monkeypatch.setattr(settings, "DEDUP_SCOPE_BY_RECORD_TYPE", False)
    _run_every_operator_statement()


def test_switch_on_every_operator_statement_runs(account, scoped_schema):
    """Built at import, so the scoped SQL is checked separately."""
    _run_every_operator_statement()


def test_switch_on_the_repair_stamps_only_copies_of_its_own_type(account, scoped_schema):
    try:
        tax_job, tax_rid = _orphaned_tax_copy(account)
        later_job, later_rid = _lead(account, "tax_delinquent", duplicate=True)
        probate_copy_job, probate_copy = _lead(account, "probate", duplicate=True)
        with system_sync_session() as db:
            db.execute(text("UPDATE jobs SET status = 'done' WHERE id IN (CAST(:a AS uuid), "
                            "CAST(:b AS uuid))"), {"a": later_job, "b": probate_copy_job})
            db.commit()
        mod = _script("repair_orphaned_duplicate_flags")
        with system_sync_session() as db:
            won = [str(x) for x in db.execute(text(mod._Q_CLAIM),
                                             {"uid": account, "jid": tax_job}).scalars()]
            db.execute(text(mod._Q_PROMOTE), {"ids": won})
            db.execute(text(mod._Q_STAMP), {"ids": won})
            db.commit()
            src = dict(db.execute(text(
                "SELECT id::text, duplicate_source_job_id::text FROM results "
                "WHERE id IN (CAST(:a AS uuid), CAST(:b AS uuid))"),
                {"a": later_rid, "b": probate_copy}).all())
        assert won == [tax_rid]
        assert src[later_rid] == tax_job, "a later tax copy points at the tax claim"
        assert src[probate_copy] is None, "a probate copy is not the tax claim's copy"
    finally:
        _cleanup_full()


def _release_dry_run(uid, delivered_type, tmp_path, monkeypatch):
    """A failed tax run holding a claim on FULL, and a finished run of ``delivered_type``
    that delivered the same property. Returns the release script's refusal, or None."""
    import sys

    holder, _ = _lead(uid, "tax_delinquent")
    other, _ = _lead(uid, delivered_type, claim=False)
    with system_sync_session() as db:
        db.execute(text("UPDATE jobs SET status = 'failed' WHERE id = CAST(:j AS uuid)"), {"j": holder})
        db.execute(text("UPDATE jobs SET status = 'done' WHERE id = CAST(:j AS uuid)"), {"j": other})
        db.commit()
    mod = _script("release_stranded_dedup_claims")
    monkeypatch.setattr(sys, "argv", ["release", "--job", holder, "--backup-dir", str(tmp_path)])
    try:
        mod.main()
    except SystemExit as refused:
        return str(refused)
    return None


def test_switch_on_release_is_free_when_only_another_type_delivered(
        account, scoped_schema, tmp_path, monkeypatch):
    try:
        assert _release_dry_run(account, "probate", tmp_path, monkeypatch) is None
        [backup] = list(tmp_path.glob("stranded_claims_*.jsonl"))
        assert '"record_type": "tax_delinquent"' in backup.read_text(encoding="utf-8")
    finally:
        _cleanup_full()


def test_switch_on_release_refuses_when_the_same_type_delivered(
        account, scoped_schema, tmp_path, monkeypatch):
    try:
        assert "refusing" in (_release_dry_run(account, "tax_delinquent", tmp_path, monkeypatch) or "")
    finally:
        _cleanup_full()


def test_switch_off_release_refuses_when_any_type_delivered(account, tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "DEDUP_SCOPE_BY_RECORD_TYPE", False)
    try:
        assert "refusing" in (_release_dry_run(account, "probate", tmp_path, monkeypatch) or "")
    finally:
        _cleanup_full()



# ── Phase 5: the read-only impact query ──────────────────────────────────────

def test_the_impact_query_counts_what_the_switch_would_change(account):
    """Switch off (production before the cutover), one read-only snapshot: a tax copy
    hidden by a probate claim, twice over (two runs), is two rows but ONE property."""
    try:
        _orphaned_tax_copy(account)                        # probate claim + one tax copy
        _lead(account, "tax_delinquent", duplicate=True)   # a second run's copy
        with system_sync_session() as db:
            db.execute(text("UPDATE results SET duplicate_reason = 'prior_run' "
                            "WHERE user_id = CAST(:u AS uuid) AND is_duplicate"), {"u": account})
            db.commit()
        mod = _script("diag_dedup_scope_impact")
        with system_sync_session() as db:
            db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
            before = mod.report(db).copy()
            db.rollback()
        with system_sync_session() as db:
            db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
            mine = db.execute(text(mod.HIDDEN_SQL.replace(
                "WHERE r.is_duplicate IS TRUE",
                "WHERE r.user_id = CAST(:u AS uuid) AND r.is_duplicate IS TRUE")),
                {"u": account}).one()
            db.rollback()
        assert (mine.rows_all_time, mine.properties_all_time, mine.accounts) == (2, 1, 1)
        assert (mine.rows_30_days, mine.properties_30_days) == (2, 1)
        assert any(row.resolved == "probate" for row in before["claims"])
    finally:
        _cleanup_full()



def test_the_resolve_rule_falls_back_to_the_result_then_to_legacy(account):
    """first job's config, else first result's job's config, else '*'; never a type
    borrowed from another account's job or result."""
    from src.api.auth import hash_password
    from src.db.models import User

    other = str(uuid.uuid4())
    with system_sync_session() as db:
        db.add(User(id=other, email=f"test_{other[:8]}@test.bridgeleads.io",
                    password_hash=hash_password("TestPass123!"), plan="business",
                    records_used=0, records_limit=5000))
        db.commit()
    try:
        probate_job, _ = _run(account, "probate")
        _, tax_row = _run(account, "tax_delinquent")
        foreign_job, foreign_row = _run(other, "divorce")
        cases = {"job": (probate_job, None), "result": (None, tax_row.id),
                 "foreign": (foreign_job, foreign_row.id), "none": (None, None)}
        with system_sync_session() as db:
            got = {}
            for name, (job, rid) in cases.items():
                got[name] = db.execute(text(
                    "SELECT " + claim_scope.resolved_type_sql("d") + " FROM (SELECT "
                    "CAST(:u AS uuid) AS user_id, CAST(:j AS uuid) AS first_job_id, "
                    "CAST(:r AS uuid) AS first_result_id) d"),
                    {"u": account, "j": job, "r": rid}).scalar()
            db.rollback()
        assert got == {"job": "probate", "result": "tax_delinquent", "foreign": "*", "none": "*"}
    finally:
        with system_sync_session() as db:
            db.execute(text("DELETE FROM users WHERE id = CAST(:u AS uuid)"), {"u": other})
            db.commit()
