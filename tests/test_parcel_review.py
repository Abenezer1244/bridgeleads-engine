"""Operator parcel-review decisions (src/workers/parcel_review.py, scripts/parcel_review.py).

Real database. Most tests run inside one outer transaction (SQLAlchemy's create_savepoint
mode: the code's commits release savepoints), rolled back at the end; the race test commits
its own fixtures and deletes them. Instrument numbers use a year no real recording has, so
the cross-account candidate reads never meet another test's rows.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import threading
import uuid
from contextlib import contextmanager
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.orm import Session

from src.db.session import sync_engine
from src.utils.crypto import blind_index
from src.workers import parcel_review as pr

_SPEC = importlib.util.spec_from_file_location(
    "parcel_review_cli", Path(__file__).resolve().parents[1] / "scripts" / "parcel_review.py")
cli = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(cli)

_PARCEL = "131083000001000"
_OTHER = "131083000002000"
_SITUS = "100 TEST ST KENNEWICK WA 99336"
_OP = str(uuid.uuid4())
# What eagleweb._resolve_index_prefixes writes (#675).
_EVIDENCE = "handwritten parcel; index prefix 1310830000 -> only parcel {p} on the assessor roll (needs review)"


@pytest.fixture
def db():
    with sync_engine.connect() as conn:
        outer = conn.begin()
        s = Session(bind=conn, join_transaction_mode="create_savepoint")
        try:
            yield s
        finally:
            s.close()
            outer.rollback()


def _q(db, sql: str, **kw):
    return db.execute(text(sql), kw)


def _account(db, county: str = "benton", state: str = "WA") -> str:
    """A user with one done job of a probate config in ``county``; returns the job id."""
    owner, cfg, job = (str(uuid.uuid4()) for _ in range(3))
    _q(db, "INSERT INTO users (id, email, password_hash, email_hmac) VALUES (:i, :e, 'x', :h)",
       i=owner, e=f"{owner}@example.test", h=uuid.uuid4().hex)
    _q(db, "INSERT INTO scraper_configs (id, user_id, name, county, state, record_type) "
           "VALUES (:c, :u, 'parcel review', :co, :st, 'probate')", c=cfg, u=owner, co=county, st=state)
    _q(db, "INSERT INTO jobs (id, user_id, scraper_config_id, status) VALUES (:j, :u, :c, 'done')",
       j=job, u=owner, c=cfg)
    return job


_RAW = object()  # sentinel: store ``raw`` as apn_candidates verbatim


def _row(db, job: str, instrument: str, *, outcome: str = "ambiguous", candidates=(_PARCEL,),
         evidence: str | None = "prefix", doc_type: str | None = None, raw=_RAW) -> str:
    rid = str(uuid.uuid4())
    ed: dict = {"recording_apn_lookup": outcome}
    if raw is not _RAW:
        ed["apn_candidates"] = raw
        candidates = None
    elif candidates is not None:
        ed["apn_candidates"] = list(candidates)
    if evidence == "prefix":
        ed["recording_apn_evidence"] = _EVIDENCE.format(p=(candidates or ["?"])[0])
    elif evidence is not None:
        ed["recording_apn_evidence"] = evidence
    _q(db, "INSERT INTO results (id, job_id, user_id, doc_type, enrichment_data, dedup_hash, "
           "date_recorded) SELECT :i, j.id, j.user_id, :dt, CAST(:ed AS json), :d, '08/25/2026' "
           "FROM jobs j WHERE j.id = :j",
       i=rid, j=job, dt=doc_type or f"Cert Of Death\n{instrument}", ed=json.dumps(ed), d=uuid.uuid4().hex)
    return rid


def _decision(db, instrument: str):
    return pr.existing(db, "WA", "benton", instrument)


def _mine(recs, instrument: str):
    return [r for r in recs if r.instrument == instrument]


def _approve(db, ins: str, parcel: str = _PARCEL, situs: str | None = _SITUS, reviewer: str = _OP):
    return pr.approve(db, state="WA", county="benton", instrument=ins, parcel=parcel,
                      reviewer=reviewer, situs=situs)


def _reject(db, ins: str, reason: str = "wrong_parcel"):
    return pr.reject(db, state="WA", county="benton", instrument=ins, reason=reason, reviewer=_OP)


def test_a_saved_candidate_is_listed_once_across_accounts_until_decided(db):
    ins = "1999-000001"
    _row(db, _account(db), ins)
    job = _account(db)
    _row(db, job, ins)
    _row(db, job, ins)  # a same-account re-run row counts as a row, the candidate once

    (rec,) = _mine(pr.pending(db), ins)
    assert (rec.state, rec.county, rec.candidates, rec.rows) == ("WA", "benton", (_PARCEL,), 3)

    pr.approve(db, state="wa", county="Benton", instrument=ins, parcel=_PARCEL, reviewer=_OP, situs=_SITUS)
    assert not _mine(pr.pending(db), ins)
    d = _decision(db, ins)
    assert (d.decision, d.parcel_id, d.reason) == ("approved", _PARCEL, None)


@pytest.mark.parametrize("kw", [
    {"outcome": "unreadable", "candidates": None, "evidence": None},       # no candidate
    {"evidence": "ASSESSOR'S PARCEL | 1-1898-400-0008-002 | 1-1998-101-2084-002"},  # cover-sheet ambiguity
    {"candidates": (_PARCEL, _OTHER)},                                      # two parcels in one row
    {"candidates": (None,)},
    {"candidates": (131083000001000,)},                                     # not a string
    {"candidates": ("SMITH JOHN",)},
    {"candidates": ("1310830000",)},                                        # not 15 digits
    {"candidates": ()},
    {"doc_type": "Cert Of Death 1999-000002 corrected"},                    # instrument not at the end
    {"raw": {"0": _PARCEL}},                                                # object, not array
    {"raw": _PARCEL},                                                       # scalar
    {"raw": None},                                                          # JSON null
    {"evidence": _EVIDENCE.format(p=_OTHER)},                               # evidence names another parcel
    {"candidates": ("999999999999999",),
     "evidence": _EVIDENCE.format(p="999999999999999")},                   # parcel not under the prefix
    {"evidence": _EVIDENCE.format(p=_PARCEL) + " extra"},                   # not the exact form
])
def test_only_a_prefix_review_row_with_one_15_digit_candidate_is_eligible(db, kw):
    ins = "1999-000002"
    _row(db, _account(db), ins, **kw)
    assert not _mine(pr.pending(db), ins)
    with pytest.raises(pr.ReviewError, match="no saved review candidate"):
        _approve(db, ins)
    with pytest.raises(pr.ReviewError, match="no saved review candidate"):
        _reject(db, ins)


def test_one_decision_per_recording(db):
    ins = "1999-000003"
    _row(db, _account(db), ins)
    _approve(db, ins)
    with pytest.raises(pr.ReviewError, match="already has a decision"):
        _approve(db, ins, reviewer=str(uuid.uuid4()))
    with pytest.raises(pr.ReviewError, match="already has a decision"):
        _reject(db, ins)
    assert _decision(db, ins).decision == "approved"


@pytest.mark.parametrize("parcel,situs,why", [
    (_OTHER, _SITUS, "not the recording's review candidate"),
    (_PARCEL, None, "no site address"),
    (_PARCEL, "   ", "no site address"),
])
def test_an_approval_must_name_the_candidate_and_a_parcel_with_a_site_address(db, parcel, situs, why):
    ins = "1999-000004"
    _row(db, _account(db), ins)
    with pytest.raises(pr.ReviewError, match=why):
        _approve(db, ins, parcel=parcel, situs=situs)
    assert _decision(db, ins) is None


def test_accounts_that_saved_different_candidates_block_both_decisions(db):
    ins = "1999-000006"
    _row(db, _account(db), ins, candidates=(_PARCEL,))
    _row(db, _account(db), ins, candidates=(_OTHER,))
    with pytest.raises(pr.ReviewError, match="2 candidate parcels"):
        _approve(db, ins)
    with pytest.raises(pr.ReviewError, match="2 candidate parcels"):
        _reject(db, ins)
    assert _decision(db, ins) is None


def test_another_ambiguous_row_for_the_recording_blocks_both_decisions(db, capsys):
    """One account saved the prefix candidate; another saved a cover sheet naming two
    parcels for the same recording: the recording is multi-parcel, never decided here."""
    ins = "1999-000015"
    _row(db, _account(db), ins)
    _row(db, _account(db), ins, candidates=(_PARCEL, _OTHER),
         evidence="ASSESSOR'S PARCEL | 1-3108-300-0001-000 | 1-3108-300-0002-000")
    (rec,) = _mine(pr.pending(db), ins)
    assert rec.other_rows and rec.rows == 1
    with pytest.raises(pr.ReviewError, match="not a prefix review candidate"):
        _approve(db, ins)
    with pytest.raises(pr.ReviewError, match="not a prefix review candidate"):
        _reject(db, ins)
    cli.cmd_list(db, _OP, argparse.Namespace())
    assert "MULTI-PARCEL" in capsys.readouterr().out
    assert _decision(db, ins) is None


@pytest.mark.parametrize("state,county", [("WA", "island"), ("OR", "benton")])
def test_an_exact_prefix_row_outside_benton_wa_is_out_of_scope(db, state, county):
    ins = "1999-000008"
    _row(db, _account(db, county=county, state=state), ins)
    assert not _mine(pr.pending(db), ins)
    with pytest.raises(pr.ReviewError, match="no saved review candidate"):
        pr.approve(db, state=state, county=county, instrument=ins, parcel=_PARCEL, reviewer=_OP, situs=_SITUS)
    with pytest.raises(pr.ReviewError, match="no saved review candidate"):
        pr.reject(db, state=state, county=county, instrument=ins, reason="wrong_parcel", reviewer=_OP)


def test_a_malformed_row_beside_an_eligible_one_blocks_but_is_never_shown(db, capsys):
    ins = "1999-000016"
    _row(db, _account(db), ins)
    _row(db, _account(db), ins, candidates=("SMITH JOHN",), evidence="unreadable index")
    (rec,) = _mine(pr.pending(db), ins)
    assert rec.candidates == (_PARCEL,) and rec.other_rows  # what show would look up
    assert pr.recording(db, "WA", "benton", ins).candidates == (_PARCEL,)
    cli.cmd_list(db, _OP, argparse.Namespace())
    out = capsys.readouterr().out
    assert "SMITH" not in out and "MULTI-PARCEL" in out
    with pytest.raises(pr.ReviewError, match="not a prefix review candidate"):
        _approve(db, ins)


def test_a_rejection_takes_a_fixed_reason_code(db):
    ins = "1999-000009"
    _row(db, _account(db), ins)
    with pytest.raises(pr.ReviewError, match="reason must be one of"):
        _reject(db, ins, reason="Smith owns it")
    _reject(db, ins, reason="not_determinable")
    d = _decision(db, ins)
    assert (d.decision, d.parcel_id, d.reason) == ("rejected", None, "not_determinable")


@pytest.mark.parametrize("decision,parcel,reason", [
    ("approved", None, None),                 # approval without its parcel
    ("rejected", None, None),                 # rejection without its reason
    ("rejected", None, "Smith owns it"),      # free-text reason
    ("rejected", _PARCEL, "wrong_parcel"),    # rejection naming a parcel
    ("maybe", _PARCEL, None),
])
def test_the_table_refuses_a_malformed_decision(db, decision, parcel, reason):
    with pytest.raises(IntegrityError):
        with db.begin_nested():
            _q(db, "INSERT INTO parcel_review_decisions (id, state, county, instrument_number, decision, "
                   "parcel_id, reason, reviewed_by) VALUES (gen_random_uuid(), 'WA', 'benton', '1999-000010', "
                   ":d, :p, :r, CAST(:by AS uuid))", d=decision, p=parcel, r=reason, by=_OP)


def test_the_cli_lists_and_rejects_without_names(db, capsys):
    ins = "1999-000011"
    rid = _row(db, _account(db), ins)
    _q(db, "UPDATE results SET party_name = 'PARCELREVIEWTEST PERSON' WHERE id = :i", i=rid)

    cli.cmd_list(db, _OP, argparse.Namespace())
    out = capsys.readouterr().out
    assert ins in out and _PARCEL in out and "PARCELREVIEWTEST" not in out

    cli.cmd_reject(db, _OP, argparse.Namespace(state="WA", county="benton", instrument=ins,
                                               reason="wrong_parcel"))
    assert "rejected" in capsys.readouterr().out
    assert _decision(db, ins).decision == "rejected"


def _operator(db, *, admin: bool, mfa: bool) -> str:
    email = f"op-{uuid.uuid4().hex[:8]}@example.test"
    _q(db, "INSERT INTO users (id, email, password_hash, email_hmac, is_admin, mfa_enabled) "
           "VALUES (gen_random_uuid(), :e, 'x', :h, :a, :m)", e=email, h=blind_index(email), a=admin, m=mfa)
    return email


def _main(db, email: str, *argv: str) -> None:
    @contextmanager
    def _session():
        yield db

    cli.main(["--operator-email", email, *argv], auth_factory=_session, session_factory=_session)


def test_main_records_the_checked_operator_as_the_reviewer(db, capsys):
    ins = "1999-000012"
    _row(db, _account(db), ins)
    email = _operator(db, admin=True, mfa=True)
    db.commit()  # settle the fixtures: the operator check rolls its own work back
    _main(db, email, "reject", "--state", "WA", "--county", "benton", "--instrument", ins,
          "--reason", "not_determinable")
    reviewer = _q(db, "SELECT reviewed_by::text FROM parcel_review_decisions WHERE instrument_number = :i",
                  i=ins).scalar()
    assert reviewer == _q(db, "SELECT id::text FROM users WHERE email_hmac = :h", h=blind_index(email)).scalar()
    assert "rejected" in capsys.readouterr().out


@pytest.mark.parametrize("admin,mfa", [(False, True), (True, False)])
def test_main_refuses_an_operator_who_is_not_an_admin_with_mfa(db, admin, mfa):
    ins = "1999-000013"
    _row(db, _account(db), ins)
    email = _operator(db, admin=admin, mfa=mfa)
    db.commit()
    with pytest.raises(DBAPIError):
        _main(db, email, "reject", "--state", "WA", "--county", "benton", "--instrument", ins,
              "--reason", "not_determinable")


def test_approve_refuses_a_wrong_parcel_before_any_gis_request(db, monkeypatch):
    ins = "1999-000017"
    _row(db, _account(db), ins)
    looked_up = []
    monkeypatch.setattr(cli, "lookup_parcel_situs", lambda *a: looked_up.append(a))
    with pytest.raises(pr.ReviewError, match="not the recording's review candidate"):
        cli.cmd_approve(db, _OP, argparse.Namespace(state="WA", county="benton", instrument=ins,
                                                    parcel=_OTHER))
    assert looked_up == []


@pytest.mark.parametrize("decision,parcel,reason", [("approved", _PARCEL, None),
                                                   ("rejected", None, "wrong_parcel")])
def test_the_write_rechecks_the_candidates_a_scraper_changed_after_the_check(db, decision, parcel, reason):
    """Between the operator's check and the write, a scraper saved another row naming two
    parcels: the conditional insert refuses in the same statement."""
    ins = "1999-000018"
    _row(db, _account(db), ins)
    assert pr.recording(db, "WA", "benton", ins).candidates == (_PARCEL,)  # what the check saw
    _row(db, _account(db), ins, candidates=(_PARCEL, _OTHER), evidence="two parcels on the cover sheet")
    with pytest.raises(pr.ReviewError, match="candidates changed"):
        pr._insert(db, pr._key("WA", "benton", ins), decision=decision, parcel=parcel, reason=reason,
                   reviewer=_OP, expect=_PARCEL)
    assert _decision(db, ins) is None


def test_a_scraper_commit_between_the_check_and_the_write_is_caught():
    """The production sequence: the reviewer's session reads the candidates, a scraper's
    session commits a conflicting row, then the reviewer writes. Committed fixtures, deleted
    afterwards."""
    ins = "1999-000019"
    made: list[str] = []
    try:
        with Session(sync_engine) as setup:
            job = _account(setup)
            made.append(job)
            _row(setup, job, ins)
            setup.commit()
        with Session(sync_engine) as reviewer:
            rec = pr.recording(reviewer, "WA", "benton", ins)
            only = pr.check_approvable(reviewer, rec, _PARCEL)
            with Session(sync_engine) as scraper:
                job2 = _account(scraper)
                made.append(job2)
                _row(scraper, job2, ins, candidates=(_PARCEL, _OTHER), evidence="two parcels on the cover sheet")
                scraper.commit()
            with pytest.raises(pr.ReviewError, match="candidates changed"):
                pr._insert(reviewer, pr._key("WA", "benton", ins), decision="approved", parcel=only,
                           reason=None, reviewer=_OP, expect=only)
            reviewer.rollback()
        with Session(sync_engine) as check:
            assert pr.existing(check, "WA", "benton", ins) is None
    finally:
        with Session(sync_engine) as clean:
            for job in made:
                user, cfg = _q(clean, "SELECT user_id::text, scraper_config_id::text FROM jobs WHERE id = :j",
                               j=job).one()
                _q(clean, "DELETE FROM results WHERE job_id = :j", j=job)
                _q(clean, "DELETE FROM jobs WHERE id = :j", j=job)
                _q(clean, "DELETE FROM scraper_configs WHERE id = :c", c=cfg)
                _q(clean, "DELETE FROM users WHERE id = :u", u=user)
            _q(clean, "DELETE FROM parcel_review_decisions WHERE instrument_number = :i", i=ins)
            clean.commit()


def test_main_refuses_an_unknown_operator(db):
    with pytest.raises(SystemExit, match="no account"):
        _main(db, "nobody@example.test", "list")


def test_two_reviewers_racing_on_one_recording_leave_one_decision():
    """Two independent transactions: the second blocks on the unique index until the first
    commits, then is refused. Committed fixtures, deleted afterwards."""
    ins = "1999-000014"
    with Session(sync_engine) as setup:
        job = _account(setup)
        _row(setup, job, ins)
        user = _q(setup, "SELECT user_id::text FROM jobs WHERE id = :j", j=job).scalar()
        cfg = _q(setup, "SELECT scraper_config_id::text FROM jobs WHERE id = :j", j=job).scalar()
        setup.commit()
    outcome: dict = {}
    try:
        with Session(sync_engine) as first, Session(sync_engine) as second:
            _approve(first, ins)  # holds the inserted key, uncommitted

            def _second():
                try:
                    _reject(second, ins)
                    second.commit()
                    outcome["second"] = "committed"
                except pr.ReviewError as exc:
                    second.rollback()
                    outcome["second"] = str(exc)

            t = threading.Thread(target=_second)
            t.start()
            t.join(timeout=2)
            assert t.is_alive(), "the second decision must wait for the first"
            first.commit()
            t.join(timeout=10)
        assert outcome["second"] == "the recording already has a decision"
        with Session(sync_engine) as check:
            assert _q(check, "SELECT array_agg(decision) FROM parcel_review_decisions "
                             "WHERE instrument_number = :i", i=ins).scalar() == ["approved"]
    finally:
        with Session(sync_engine) as clean:
            _q(clean, "DELETE FROM parcel_review_decisions WHERE instrument_number = :i", i=ins)
            _q(clean, "DELETE FROM results WHERE job_id = :j", j=job)
            _q(clean, "DELETE FROM jobs WHERE id = :j", j=job)
            _q(clean, "DELETE FROM scraper_configs WHERE id = :c", c=cfg)
            _q(clean, "DELETE FROM users WHERE id = :u", u=user)
            clean.commit()
