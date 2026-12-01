"""Shadow owner evidence on Snohomish leads.

src/scrapers/enrichment/snohomish_owner_roll.py (hashed owner index) and
src/workers/snohomish_owner_evidence.py (per-row evidence). Real test DB rows and a real
index built from a real-format zip; only the county download is replaced by a local file.
The evidence must land per row under the tenant's RLS session, store and expose no
names, keep every other enrichment key, and never claim a match the roll could not make.
"""
import csv
import io
import json
import sqlite3
import uuid
import zipfile

import pytest
from sqlalchemy import text

from src.api.schemas import BatchLeadRow, ResultRow
from src.db.models import Result
from src.scrapers.enrichment import snohomish_owner_roll as owner_roll
from src.workers import snohomish_owner_evidence as ev

# conftest stubs _ensure_index for every test; captured at import so the tests ABOUT it
# can put the real one back.
_REAL_ENSURE = owner_roll._ensure_index

HEADER = ["ID", "PropId", "parcel_number", "Role", "PartyName",
          "line_1", "line_2", "line_3", "city", "State", "zip_postal_code"]


def _roll_zip(path, owners: dict[str, str], *, extra_taxpayers: int = 5):
    """NameAddr.csv: a Taxpayer and an Owner row per parcel, plus filler parcels."""
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(HEADER)
    parcels = dict(owners)
    parcels.update({str(10_000_000 + i): f"FILLER OWNER{i}" for i in range(5)})
    for i, (pid, owner) in enumerate(parcels.items()):
        w.writerow([str(i), str(i), pid, "Taxpayer", "TAXPAYER X", "1 MAIN ST", "", "",
                    "EVERETT", "WA", "98201"])
        w.writerow([str(i), str(i), pid, "Owner", owner, "", "", "", "", "", ""])
    for i in range(extra_taxpayers - 5):   # taxpayer parcels with no Owner row
        w.writerow(["x", "x", str(20_000_000 + i), "Taxpayer", "T", "1 MAIN ST", "", "",
                    "EVERETT", "WA", "98201"])
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("NameAddr.csv", buf.getvalue())
    return path


OWNERS = {"437860401300": "DOE JANE",   # stored zero-stripped, as the county does
          "30061400301600": "SMITH JOHN"}


@pytest.fixture
def cache(tmp_path, monkeypatch):
    from src.scrapers.enrichment import snohomish_assessor_roll as roll

    monkeypatch.setattr(roll, "_CACHE_DIR", tmp_path)
    monkeypatch.setattr(owner_roll, "_MIN_TAXPAYER_PARCELS", 3)
    return tmp_path


@pytest.fixture
def owner_index(cache, monkeypatch):
    owner_roll.build_index(_roll_zip(cache / "roll.zip", OWNERS), "rev9")
    monkeypatch.setattr(owner_roll, "_ensure_index", lambda: owner_roll._index_path("rev9"))
    return owner_roll._index_path("rev9")


# ─── the hashed index ────────────────────────────────────────────────────────

def test_the_index_holds_no_name(owner_index):
    con = sqlite3.connect(str(owner_index))
    dump = "\n".join(con.iterdump())
    con.close()
    assert "SMITH" not in dump and "DOE" not in dump and "JANE" not in dump
    assert owner_roll.resolve_owners(["00437860401300"])["00437860401300"].outcome == "found"


def test_a_rotated_key_makes_the_index_unavailable_not_a_mismatch(owner_index, monkeypatch):
    from src.config import settings

    monkeypatch.setattr(settings, "SECRET_KEY", "a-different-secret-key-of-at-least-32-chars")
    assert owner_roll.resolve_owners(["437860401300"])["437860401300"].outcome == "source_unavailable"


def test_low_owner_coverage_refuses_to_publish(cache):
    with pytest.raises(RuntimeError, match="owner coverage"):
        owner_roll.build_index(_roll_zip(cache / "roll.zip", OWNERS, extra_taxpayers=60), "rev9")
    assert not owner_roll._index_path("rev9").exists()


def test_a_new_revision_deletes_the_old_one(cache):
    owner_roll.build_index(_roll_zip(cache / "a.zip", OWNERS), "rev1")
    owner_roll.build_index(_roll_zip(cache / "b.zip", OWNERS), "rev2")
    assert sorted(p.name for p in owner_roll._cache_dir().glob("owners.*.sqlite")) ==         ["owners.rev2.sqlite"]
    # The manifest already named rev2 when rev1 was deleted.
    assert owner_roll._meta()["revision"] == "rev2"


@pytest.mark.skipif(__import__("os").name == "nt", reason="POSIX permission bits")
def test_the_index_and_its_directory_are_private(owner_index):
    import stat

    assert stat.S_IMODE(owner_index.stat().st_mode) == 0o600
    assert stat.S_IMODE(owner_index.parent.stat().st_mode) == 0o700


def test_a_worker_holding_the_lock_makes_others_serve_what_is_published(owner_index, monkeypatch):
    monkeypatch.setattr(owner_roll, "_ensure_index", _REAL_ENSURE)
    owner_roll._write_meta({**owner_roll._meta(), "checked_at": 0})   # refresh is due
    monkeypatch.setattr(owner_roll.roll, "_remote_revision",
                        lambda: pytest.fail("must not refresh while another worker builds"))
    with owner_roll._build_lock() as held:      # the OS lock, held on its own descriptor
        assert held
        assert owner_roll._ensure_index() == owner_index


def test_a_dead_builders_files_never_block_and_staging_is_swept(owner_index, monkeypatch):
    import os
    import time

    monkeypatch.setattr(owner_roll, "_ensure_index", _REAL_ENSURE)
    d = owner_roll._cache_dir()
    (d / owner_roll._LOCK).write_text("a lock file whose holder is gone")
    old = time.time() - owner_roll._STALE_AFTER_S - 60
    (d / "owners.123.abc.zip.part").write_text("left behind")
    os.utime(d / "owners.123.abc.zip.part", (old, old))
    owner_roll._write_meta({**owner_roll._meta(), "checked_at": 0})
    asked = []
    monkeypatch.setattr(owner_roll.roll, "_remote_revision", lambda: asked.append(1))  # None
    assert owner_roll._ensure_index() == owner_index
    assert asked, "the lock was free, so the refresh ran"
    assert not (d / "owners.123.abc.zip.part").exists()


def test_a_failed_manifest_publish_keeps_the_previous_index(cache, monkeypatch):
    owner_roll.build_index(_roll_zip(cache / "a.zip", OWNERS), "rev1")
    monkeypatch.setattr(owner_roll, "_write_meta", lambda meta: False)
    owner_roll.build_index(_roll_zip(cache / "b.zip", OWNERS), "rev2")
    assert owner_roll._index_path("rev1").exists()   # still named by the manifest


def test_no_index_is_unavailable():
    # conftest stubs _ensure_index to None for every test: the safe default.
    assert owner_roll.resolve_owners(["437860401300"])["437860401300"].outcome == "source_unavailable"


# ─── the evidence on real rows ───────────────────────────────────────────────

async def _add(db, job, parcel, party, enrichment=None):
    rid = str(uuid.uuid4())
    db.add(Result(id=rid, job_id=job.id, user_id=job.user_id, parcel_id=parcel,
                  party_name=party, property_address="1 MAIN ST",
                  enrichment_data=enrichment, source_fingerprint=rid))
    await db.commit()
    return rid


def _enrichment(rid):
    from src.db.session import SyncSessionLocal

    with SyncSessionLocal() as s:
        raw = s.execute(text("SELECT enrichment_data::text FROM results WHERE id = :i"),
                        {"i": rid}).scalar_one()
    return json.loads(raw) if raw is not None else None


def _sql(stmt, **params):
    from src.db.session import SyncSessionLocal

    with SyncSessionLocal() as s:
        s.execute(text(stmt), params)
        s.commit()


@pytest.mark.asyncio
async def test_each_row_gets_its_own_outcome_under_the_tenant_session(db, pending_job, owner_index):
    ids = {
        "verified": await _add(db, pending_job, "00437860401300", "JANE A DOE",
                               {"source": "snohomish_tribune", "ts_number": "TS-1"}),
        "review": await _add(db, pending_job, "004378-604-013-00", "JOHN DOE"),
        "mismatch": await _add(db, pending_job, "30061400301600", "MARY ROE"),
        "absent": await _add(db, pending_job, "30061400399999", "ANY ONE"),
        "no_parcel": await _add(db, pending_job, None, "ANY ONE"),
    }
    counts = ev.record_owner_evidence_for_user(pending_job.id, pending_job.user_id)
    assert counts == {"verified": 1, "review": 1, "mismatch": 1, "absent": 1, "no_parcel": 1}
    for expected, rid in ids.items():
        got = _enrichment(rid)["owner_evidence"]
        assert got["match"] == expected and got["source"] == "snohomish_owner_roll"
    first = _enrichment(ids["verified"])
    assert first["ts_number"] == "TS-1"                      # other keys survive
    assert first["owner_evidence"]["pin"] == "00437860401300"
    assert _enrichment(ids["review"])["owner_evidence"]["pin"] == "00437860401300"
    assert first["owner_evidence"]["revision"] == "rev9"
    assert "SMITH" not in json.dumps(_enrichment(ids["mismatch"]))


@pytest.mark.asyncio
async def test_another_tenants_job_is_untouched(db, pending_job, business_user, owner_index):
    rid = await _add(db, pending_job, "00437860401300", "JANE DOE")
    # The job's id, but another tenant: the user_id filter (and RLS in production, whose
    # roles do not bypass it) leaves the rows unread and unwritten.
    assert ev.record_owner_evidence_for_user(pending_job.id, business_user.id) == {}
    assert "owner_evidence" not in (_enrichment(rid) or {})


@pytest.mark.asyncio
async def test_a_json_null_enrichment_becomes_an_object(db, pending_job, owner_index):
    rid = await _add(db, pending_job, "00437860401300", "JANE DOE")
    _sql("UPDATE results SET enrichment_data = 'null'::json WHERE id = :i", i=rid)
    ev.record_owner_evidence_for_user(pending_job.id, pending_job.user_id)
    assert _enrichment(rid)["owner_evidence"]["match"] == "verified"


@pytest.mark.asyncio
async def test_a_malformed_non_object_payload_is_left_alone(db, pending_job, owner_index):
    rid = await _add(db, pending_job, "00437860401300", "JANE DOE")
    _sql("UPDATE results SET enrichment_data = '[1, 2]'::json WHERE id = :i", i=rid)
    ev.record_owner_evidence_for_user(pending_job.id, pending_job.user_id)
    assert _enrichment(rid) == [1, 2]


@pytest.mark.asyncio
async def test_a_row_whose_parcel_or_party_changed_meanwhile_is_left_alone(
        db, pending_job, owner_index, monkeypatch):
    by_parcel = await _add(db, pending_job, "00437860401300", "JANE DOE")
    by_party = await _add(db, pending_job, "30061400301600", "JOHN SMITH")
    real = owner_roll.resolve_owners

    def _resolve_then_repair(pids):   # repairs land between our read and our write
        _sql("UPDATE results SET parcel_id = '30061400301600' WHERE id = :i", i=by_parcel)
        _sql("UPDATE results SET party_name = 'SOMEONE ELSE' WHERE id = :i", i=by_party)
        return real(pids)

    monkeypatch.setattr(owner_roll, "resolve_owners", _resolve_then_repair)
    ev.record_owner_evidence_for_user(pending_job.id, pending_job.user_id)
    assert "owner_evidence" not in (_enrichment(by_parcel) or {})
    assert "owner_evidence" not in (_enrichment(by_party) or {})


@pytest.mark.asyncio
async def test_no_owner_index_is_unavailable_never_a_mismatch(db, pending_job):
    rid = await _add(db, pending_job, "00437860401300", "JANE DOE")
    assert ev.record_owner_evidence_for_user(pending_job.id, pending_job.user_id) == {"unavailable": 1}
    assert _enrichment(rid)["owner_evidence"]["match"] == "unavailable"


# ─── never shown to the customer ─────────────────────────────────────────────

def test_result_and_batch_responses_drop_the_evidence():
    ed = {"ts_number": "TS-1", "owner_evidence": {"match": "verified"}}
    row = ResultRow.model_validate({
        "id": "r", "date_recorded": None, "party_name": "X", "heirs": None,
        "legal_description": None, "parcel_id": None, "property_address": None,
        "mailing_address": None, "enrichment_data": ed, "created_at": "2026-11-28T00:00:00Z",
    })
    assert row.enrichment_data == {"ts_number": "TS-1"}
    assert ed["owner_evidence"]   # the row's own dict is not mutated
    lead = BatchLeadRow.model_construct().__class__.model_fields["enrichment_data"]
    assert lead is not None
    validated = BatchLeadRow.__pydantic_validator__.validate_assignment(
        BatchLeadRow.model_construct(), "enrichment_data", ed)
    assert validated.enrichment_data == {"ts_number": "TS-1"}


@pytest.mark.parametrize("county, record_type, expected", [
    ("snohomish", "pre_foreclosure", True),
    ("Snohomish", "trustee_sale", True),
    ("snohomish", "tax_delinquent", True),
    ("snohomish", "probate", False),
    ("king", "pre_foreclosure", False),
    (None, "pre_foreclosure", False),
])
def test_applies_only_to_snohomish_nts_and_tax(county, record_type, expected):
    assert ev.applies(county, record_type) is expected


def test_a_pruned_index_mid_lookup_retries_against_the_published_one(cache, monkeypatch):
    owner_roll.build_index(_roll_zip(cache / "a.zip", OWNERS), "rev2")
    gone = owner_roll._index_path("rev1")      # what a stale caller was about to read
    monkeypatch.setattr(owner_roll, "_ensure_index", lambda: gone)
    ans = owner_roll.resolve_owners(["437860401300"])["437860401300"]
    assert ans.outcome == "found" and ans.revision == "rev2"


# ─── the run path reads only a published index (2b cache prep) ───────────────

def _no_network(*_a, **_k):
    pytest.fail("the run-path lookup must never reach the county")


def test_published_lookup_answers_from_the_published_index(owner_index, monkeypatch):
    monkeypatch.setattr(owner_roll.roll, "_remote_revision", _no_network)
    monkeypatch.setattr(owner_roll, "safe_download_to_file", _no_network)
    ans = owner_roll.resolve_owners_published(["00437860401300"])["00437860401300"]
    assert ans.outcome == "found" and ans.revision == "rev9"


def test_published_lookup_never_builds_even_when_a_refresh_is_due(cache, monkeypatch):
    monkeypatch.setattr(owner_roll.roll, "_remote_revision", _no_network)
    monkeypatch.setattr(owner_roll, "safe_download_to_file", _no_network)
    owner_roll._write_meta({"checked_at": 0})          # nothing published, refresh due
    ans = owner_roll.resolve_owners_published(["437860401300"])["437860401300"]
    assert ans.outcome == "source_unavailable"


def test_published_lookup_refuses_another_keys_index(owner_index, monkeypatch):
    from src.config import settings

    monkeypatch.setattr(settings, "SECRET_KEY", "a-different-secret-key-of-at-least-32-chars")
    assert owner_roll.resolve_owners_published(["437860401300"])["437860401300"].outcome \
        == "source_unavailable"


def test_published_lookup_refuses_a_source_past_the_age_ceiling(owner_index, monkeypatch):
    monkeypatch.setattr(owner_roll.roll, "_source_is_too_old", lambda _rev: True)
    assert owner_roll.resolve_owners_published(["437860401300"])["437860401300"].outcome \
        == "source_unavailable"


def test_a_lookup_over_its_budget_is_all_unavailable_never_partial(owner_index, monkeypatch):
    ticks = iter([0.0, 10.0, 10.0, 10.0])               # start, then past the deadline
    monkeypatch.setattr(owner_roll.time, "monotonic", lambda: next(ticks, 10.0))
    answers = owner_roll.resolve_owners_published(["437860401300", "30061400301600"], budget_s=1)
    assert {a.outcome for a in answers.values()} == {"source_unavailable"}


def test_warm_builds_and_reports_a_published_index(cache, monkeypatch):
    import shutil

    zip_src = _roll_zip(cache / "src.zip", OWNERS)
    monkeypatch.setattr(owner_roll, "_ensure_index", _REAL_ENSURE)
    monkeypatch.setattr(owner_roll.roll, "_remote_revision", lambda: "rev5")
    monkeypatch.setattr(owner_roll, "safe_download_to_file",
                        lambda _url, path, **_k: shutil.copyfile(zip_src, path))
    assert owner_roll.warm() is True
    assert owner_roll.resolve_owners_published(["437860401300"])["437860401300"].revision == "rev5"


def test_the_worker_parent_reaps_finished_children_on_its_heartbeat(monkeypatch):
    import multiprocessing

    from celery.signals import heartbeat_sent

    import src.workers  # noqa: F401 -- registers the handler

    reaped = []
    monkeypatch.setattr(multiprocessing, "active_children", lambda: reaped.append(1) or [])
    heartbeat_sent.send(sender=None)
    assert reaped, "the heartbeat must reap finished children"


def test_worker_startup_warms_the_owner_index():
    from celery.signals import worker_ready

    import src.workers as workers

    receivers = [r[1]() for r in worker_ready.receivers]
    assert workers._warm_snohomish_owner_index in receivers


def test_a_last_batch_that_finishes_late_is_still_unavailable(owner_index, monkeypatch):
    # start, retry check, pre-open check, pre-batch check all in time; the batch ends late.
    ticks = iter([0.0, 0.1, 0.2, 0.3, 5.0])
    monkeypatch.setattr(owner_roll.time, "monotonic", lambda: next(ticks, 5.0))
    answers = owner_roll.resolve_owners_published(["437860401300"], budget_s=1)
    assert answers["437860401300"].outcome == "source_unavailable"


def test_a_prune_between_manifest_and_open_is_retried(owner_index, monkeypatch):
    real = owner_roll._current
    calls = []

    def _first_time_gone(meta):
        calls.append(1)
        return None if len(calls) == 1 else real(meta)

    monkeypatch.setattr(owner_roll, "_current", _first_time_gone)
    assert owner_roll.resolve_owners_published(["437860401300"])["437860401300"].outcome == "found"
    assert len(calls) == 2


def test_the_warm_runs_in_a_spawned_process_not_the_worker_parent(monkeypatch):
    import multiprocessing

    started = []

    class _Ctx:
        def Process(self, target, name, daemon):   # noqa: N802 -- multiprocessing's API
            started.append((target, daemon))
            return type("P", (), {"start": lambda self: None})()

    monkeypatch.setattr(multiprocessing, "get_context", lambda method: (
        _Ctx() if method == "spawn" else pytest.fail(f"unexpected start method {method}")))
    made_importable = []
    monkeypatch.setattr(owner_roll, "ensure_spawn_importable",
                        lambda: made_importable.append(len(started)))
    owner_roll.warm_in_background()
    assert started == [(owner_roll.warm, True)]
    assert made_importable == [0], "the import path is fixed BEFORE the child is spawned"


def test_an_answer_assembled_after_the_deadline_is_unavailable(owner_index, monkeypatch):
    # start, retry check, pre-open check, pre-batch, post-read: all in time; the answer is
    # ready only after the deadline.
    ticks = iter([0.0, 0.1, 0.2, 0.3, 0.4, 5.0])
    monkeypatch.setattr(owner_roll.time, "monotonic", lambda: next(ticks, 5.0))
    answers = owner_roll.resolve_owners_published(["437860401300"], budget_s=1)
    assert answers["437860401300"].outcome == "source_unavailable"


@pytest.mark.parametrize("published, minutes_ago, refreshes", [
    (False, 20, True),       # cold: a build cut short is retried after 15 minutes
    (False, 5, False),       # cold, but just tried: still backs off
    (True, 20, False),       # warm: the daily backoff stands
])
def test_a_cold_cache_retries_sooner_than_a_warm_one(
        cache, owner_index, monkeypatch, published, minutes_ago, refreshes):
    import time

    monkeypatch.setattr(owner_roll, "_ensure_index", _REAL_ENSURE)
    meta = owner_roll._meta()
    if not published:
        meta.pop("revision", None)
    owner_roll._write_meta({**meta, "checked_at": time.time() - minutes_ago * 60})
    asked = []
    monkeypatch.setattr(owner_roll.roll, "_remote_revision", lambda: asked.append(1))
    owner_roll._ensure_index()
    assert bool(asked) is refreshes


def _spawn_exitcode(target) -> int:
    import multiprocessing

    proc = multiprocessing.get_context("spawn").Process(target=target)
    proc.start()
    proc.join(60)
    if proc.exitcode is None:          # never let a hung child pass either assertion
        proc.terminate()
        proc.join(10)
        pytest.fail("spawned child did not finish")
    return proc.exitcode


def test_a_spawned_child_can_import_src_after_celery_drops_the_app_dir(tmp_path, monkeypatch):
    """Production 2026-11-30: Celery keeps the app dir on sys.path only while loading
    `-A src.workers`, so the spawned warm child died with "No module named 'src'".
    Reproduce that parent state (root off sys.path, cwd elsewhere), then spawn for real."""
    import os
    import sys
    from pathlib import Path

    root = str(Path(owner_roll.__file__).resolve().parents[3])
    monkeypatch.setattr(sys, "path", [p for p in sys.path
                                      if p not in ("", ".", root) and os.path.abspath(p) != root])
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PYTHONPATH", "")
    assert _spawn_exitcode(owner_roll.key_fingerprint) != 0, \
        "control: without the fix the child cannot import src, as in production"
    owner_roll.ensure_spawn_importable()
    assert _spawn_exitcode(owner_roll.key_fingerprint) == 0


# ─── 2b: evidence the strict policy can use ─────────────────────────────────

@pytest.mark.asyncio
async def test_written_evidence_is_bound_to_the_parcel_and_the_exact_party(db, pending_job, owner_index):
    from src.api.lead_qualification import party_fingerprint

    rid = await _add(db, pending_job, "004378-604-013-00", "JANE A DOE")
    ev.record_owner_evidence_for_user(pending_job.id, pending_job.user_id)
    got = _enrichment(rid)["owner_evidence"]
    assert got["pin"] == "00437860401300"
    assert got["party_fp"] == party_fingerprint("JANE A DOE")


@pytest.mark.asyncio
async def test_the_inline_run_path_reads_only_the_published_index(db, pending_job, cache, monkeypatch):
    from src.db.session import SyncSessionLocal

    monkeypatch.setattr(owner_roll.roll, "_remote_revision", _no_network)
    monkeypatch.setattr(owner_roll, "safe_download_to_file", _no_network)
    monkeypatch.setattr(owner_roll, "_ensure_index", _no_network)   # the builder is never called
    rid = await _add(db, pending_job, "00437860401300", "JANE DOE")
    with SyncSessionLocal() as s:
        assert ev.record_owner_evidence(s, pending_job.id, pending_job.user_id,
                                        published_only=True) == {"unavailable": 1}
        s.commit()
    owner_roll.build_index(_roll_zip(cache / "roll.zip", OWNERS), "rev9")   # now published
    with SyncSessionLocal() as s:
        assert ev.record_owner_evidence(s, pending_job.id, pending_job.user_id,
                                        published_only=True) == {"verified": 1}
        s.commit()
    assert _enrichment(rid)["owner_evidence"]["match"] == "verified"



def test_the_writer_uses_the_policys_narrow_parcel_rule():
    """Only dashes and spaces are dropped (the policy's snohomish_pin): a tab or a Unicode
    space inside a parcel is not a parcel, deliberately the same rule as the policy."""
    from src.api.lead_qualification import snohomish_pin

    assert snohomish_pin("004378-604-013-00") == "00437860401300"
    assert snohomish_pin("0043786	0401300") is None
    assert snohomish_pin("0043786 0401300") is None
