"""Operator parcel-review decisions (src/workers/parcel_review.py, scripts/parcel_review.py).

Real database. Every test runs inside one outer transaction (SQLAlchemy's
create_savepoint mode: the code's commits release savepoints), rolled back at the end.
Instrument numbers use a year no real recording has, so the cross-account candidate
reads never meet another test's rows.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import uuid
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from src.db.session import sync_engine
from src.workers import parcel_review as pr

_SPEC = importlib.util.spec_from_file_location(
    "parcel_review_cli", Path(__file__).resolve().parents[1] / "scripts" / "parcel_review.py")
cli = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(cli)

_PARCEL = "131083000001000"
_OTHER = "131083000002000"
_SITUS = "100 TEST ST KENNEWICK WA 99336"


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


def _account(db, county: str = "benton") -> str:
    """A user with one done job of a probate config in ``county``; returns the job id."""
    owner, cfg, job = (str(uuid.uuid4()) for _ in range(3))
    _q(db, "INSERT INTO users (id, email, password_hash, email_hmac) VALUES (:i, :e, 'x', :h)",
       i=owner, e=f"{owner}@example.test", h=uuid.uuid4().hex)
    _q(db, "INSERT INTO scraper_configs (id, user_id, name, county, state, record_type) "
           "VALUES (:c, :u, 'parcel review', :co, 'WA', 'probate')", c=cfg, u=owner, co=county)
    _q(db, "INSERT INTO jobs (id, user_id, scraper_config_id, status) VALUES (:j, :u, :c, 'done')",
       j=job, u=owner, c=cfg)
    return job


def _row(db, job: str, instrument: str, *, outcome: str = "ambiguous", candidates=(_PARCEL,)) -> str:
    rid = str(uuid.uuid4())
    ed = {"recording_apn_lookup": outcome}
    if candidates is not None:
        ed["apn_candidates"] = list(candidates)
    _q(db, "INSERT INTO results (id, job_id, user_id, doc_type, enrichment_data, dedup_hash, "
           "date_recorded) SELECT :i, j.id, j.user_id, :dt, CAST(:ed AS json), :d, '08/25/2026' "
           "FROM jobs j WHERE j.id = :j",
       i=rid, j=job, dt=f"Cert Of Death\n{instrument}", ed=json.dumps(ed), d=uuid.uuid4().hex)
    return rid


def _decision(db, instrument: str):
    return pr.existing(db, "WA", "benton", instrument)


def _mine(recs, instrument: str):
    return [r for r in recs if r.instrument == instrument]


def test_a_saved_candidate_is_listed_once_across_accounts_until_decided(db):
    ins = "1999-000001"
    _row(db, _account(db), ins)
    _row(db, _account(db), ins)
    _row(db, _account(db), "1999-000002", outcome="unreadable", candidates=None)

    (rec,) = _mine(pr.pending(db), ins)
    assert (rec.state, rec.county, rec.candidates, rec.rows) == ("WA", "benton", (_PARCEL,), 2)
    assert not _mine(pr.pending(db), "1999-000002")

    pr.approve(db, state="wa", county="Benton", instrument=ins, parcel=_PARCEL, reviewer="op", situs=_SITUS)
    assert not _mine(pr.pending(db), ins)
    d = _decision(db, ins)
    assert (d.decision, d.parcel_id, d.reason) == ("approved", _PARCEL, None)


def test_one_decision_per_recording(db):
    ins = "1999-000003"
    _row(db, _account(db), ins)
    pr.approve(db, state="WA", county="benton", instrument=ins, parcel=_PARCEL, reviewer="op", situs=_SITUS)
    with pytest.raises(pr.ReviewError, match="already has a decision"):
        pr.approve(db, state="WA", county="benton", instrument=ins, parcel=_PARCEL, reviewer="op2", situs=_SITUS)
    with pytest.raises(pr.ReviewError, match="already has a decision"):
        pr.reject(db, state="WA", county="benton", instrument=ins, reason="wrong_parcel", reviewer="op2")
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
        pr.approve(db, state="WA", county="benton", instrument=ins, parcel=parcel, reviewer="op", situs=situs)
    assert _decision(db, ins) is None


def test_a_multi_parcel_recording_is_not_approved(db):
    ins = "1999-000005"
    _row(db, _account(db), ins, candidates=(_PARCEL, _OTHER))
    with pytest.raises(pr.ReviewError, match="2 candidate parcels"):
        pr.approve(db, state="WA", county="benton", instrument=ins, parcel=_PARCEL, reviewer="op", situs=_SITUS)
    # Two accounts that saved DIFFERENT single candidates for one recording disagree too.
    ins2 = "1999-000006"
    _row(db, _account(db), ins2, candidates=(_PARCEL,))
    _row(db, _account(db), ins2, candidates=(_OTHER,))
    with pytest.raises(pr.ReviewError, match="2 candidate parcels"):
        pr.approve(db, state="WA", county="benton", instrument=ins2, parcel=_PARCEL, reviewer="op", situs=_SITUS)


def test_a_recording_without_a_saved_candidate_is_refused(db):
    _row(db, _account(db), "1999-000007", outcome="unreadable", candidates=None)
    for ins in ("1999-000007", "1999-999999"):
        with pytest.raises(pr.ReviewError, match="no saved review candidate"):
            pr.approve(db, state="WA", county="benton", instrument=ins, parcel=_PARCEL, reviewer="op", situs=_SITUS)
        with pytest.raises(pr.ReviewError, match="no saved review candidate"):
            pr.reject(db, state="WA", county="benton", instrument=ins, reason="wrong_parcel", reviewer="op")
    # The same instrument in another county is another recording.
    _row(db, _account(db, county="island"), "1999-000008")
    with pytest.raises(pr.ReviewError, match="no saved review candidate"):
        pr.approve(db, state="WA", county="benton", instrument="1999-000008", parcel=_PARCEL,
                   reviewer="op", situs=_SITUS)


def test_a_rejection_takes_a_fixed_reason_code(db):
    ins = "1999-000009"
    _row(db, _account(db), ins)
    with pytest.raises(pr.ReviewError, match="reason must be one of"):
        pr.reject(db, state="WA", county="benton", instrument=ins, reason="Smith owns it", reviewer="op")
    pr.reject(db, state="WA", county="benton", instrument=ins, reason="not_determinable", reviewer="op")
    d = _decision(db, ins)
    assert (d.decision, d.parcel_id, d.reason) == ("rejected", None, "not_determinable")


def test_the_table_refuses_a_malformed_decision(db):
    with pytest.raises(IntegrityError):
        with db.begin_nested():
            _q(db, "INSERT INTO parcel_review_decisions (id, state, county, instrument_number, decision, "
                   "parcel_id, reason, reviewed_by) VALUES (gen_random_uuid(), 'WA', 'benton', '1999-000010', "
                   "'approved', NULL, NULL, 'op')")


def test_the_cli_lists_and_rejects_without_names(db, capsys):
    ins = "1999-000011"
    rid = _row(db, _account(db), ins)
    _q(db, "UPDATE results SET party_name = 'PARCELREVIEWTEST PERSON' WHERE id = :i", i=rid)

    cli.cmd_list(db, "op", argparse.Namespace())
    out = capsys.readouterr().out
    assert ins in out and _PARCEL in out and "PARCELREVIEWTEST" not in out

    cli.cmd_reject(db, "op", argparse.Namespace(state="WA", county="benton", instrument=ins,
                                                reason="wrong_parcel"))
    assert "rejected" in capsys.readouterr().out
    assert _decision(db, ins).decision == "rejected"
