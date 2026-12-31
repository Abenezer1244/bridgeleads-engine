"""Operator review of a recording's review-candidate parcel (src/workers/parcel_review.py).

A recorder scraper that cannot read a recording's parcel but finds the one parcel its index
points to keeps it as a review candidate ("Parcel needs review"); it is never attached on
its own. This records the operator's decision, once per recording (write-once).
The next run whose dates cover the recording applies it before the row is saved, so the lead
goes through the normal claim, enrichment and billing. A finished run is never changed: an
older recording needs a run with custom dates to pick the decision up.

Covered: Benton EagleWeb rows marked "handwritten parcel; index prefix ..." or "index legal
lot ... block ..." whose one candidate is a 15-digit parcel. Multi-parcel recordings are not decided here.

Run under `railway run --service worker python scripts/parcel_review.py --operator-email <you> <command>`.
The operator must be an admin with MFA enrolled (the privacy operators' check, run as the
migration role and rolled back); every read and write then goes through the system role.
Trust boundary (same as scripts/nts_review.py): whoever can run this has production shell
access and the migration credentials; --operator-email names the accountable admin and is
recorded as the reviewer.

Commands
  list     recordings with a saved candidate and no decision: state, county, instrument,
           recorded date, candidate parcel, saved rows (no names).
  show     --state --county --instrument: the candidate, the parcel layer's current site
           address for it (compare with the recorded image yourself), and any decision.
  approve  --state --county --instrument --parcel: the parcel must be the recording's only
           candidate and have a site address on the county parcel layer.
  reject   --state --county --instrument --reason (wrong_parcel | not_determinable).
A second decision for a recording is refused.
"""
from __future__ import annotations

import argparse
import contextlib
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sqlalchemy import create_engine, text  # noqa: E402
from sqlalchemy.orm import Session  # noqa: E402

from src.utils.crypto import blind_index  # noqa: E402
from src.workers import parcel_review as pr  # noqa: E402
from src.workers.nts_crawler import lookup_parcel_situs  # noqa: E402


@contextlib.contextmanager
def operator_session():
    """The migration role: the only role that may call privacy_operator_check."""
    raw = os.environ.get("DATABASE_URL_MIGRATE")
    if not raw:
        raise SystemExit("DATABASE_URL_MIGRATE not set: run under `railway run`.")
    engine = create_engine(re.sub(r"^postgresql\+\w+://", "postgresql://", raw), pool_pre_ping=True)
    session = Session(engine)
    try:
        yield session
    finally:
        session.close()
        engine.dispose()


def _operator(db, email: str) -> str:
    uid = db.execute(text("SELECT id FROM users WHERE email_hmac = :h"), {"h": blind_index(email)}).scalar()
    if uid is None:
        raise SystemExit("no account for --operator-email")
    db.execute(text("SELECT privacy_operator_check(CAST(:a AS uuid))"), {"a": str(uid)})
    db.rollback()
    return str(uid)


def cmd_list(db, op, args) -> None:
    recs = pr.pending(db)
    for r in recs:
        flag = "  MULTI-PARCEL: not decided here" if r.other_rows or len(r.candidates) != 1 else ""
        print(f"{r.state} {r.county:<10} {r.instrument:<14} recorded {r.recorded}  "
              f"candidates {', '.join(r.candidates)}  rows {r.rows}{flag}")
    print(f"{len(recs)} recording(s) awaiting a parcel decision")


def cmd_show(db, op, args) -> None:
    rec = pr.recording(db, args.state, args.county, args.instrument)
    decided = pr.existing(db, args.state, args.county, args.instrument)
    db.rollback()  # no transaction held across the network lookups below
    if rec is None and decided is None:
        raise SystemExit("no saved review candidate and no decision for that recording")
    if rec is not None:
        print(f"{rec.state} {rec.county} {rec.instrument} recorded {rec.recorded}  rows {rec.rows}")
        for parcel in rec.candidates:
            print(f"  candidate {parcel}: site address "
                  f"{lookup_parcel_situs(rec.county, rec.state, parcel) or '(none)'}")
    if decided is not None:
        print(f"decision: {decided.decision} {decided.parcel_id or decided.reason} at {decided.reviewed_at}")


def cmd_approve(db, op, args) -> None:
    rec = pr.recording(db, args.state, args.county, args.instrument)
    if rec is None:
        db.rollback()
        raise SystemExit("refused: no saved review candidate for that recording")
    pr.check_approvable(db, rec, args.parcel)  # before any GIS request; approve re-checks
    db.rollback()
    situs = lookup_parcel_situs(rec.county, rec.state, args.parcel.strip())  # network, outside the transaction
    pr.approve(db, state=rec.state, county=rec.county, instrument=rec.instrument,
               parcel=args.parcel, reviewer=op, situs=situs)
    db.commit()
    print(f"approved: {rec.instrument} -> {args.parcel.strip()} (recorded; applied to runs once the "
          f"scraper hook ships)")


def cmd_reject(db, op, args) -> None:
    rec = pr.reject(db, state=args.state, county=args.county, instrument=args.instrument,
                    reason=args.reason, reviewer=op)
    db.commit()
    print(f"rejected: {rec.instrument} ({args.reason})")


_COMMANDS = {"list": cmd_list, "show": cmd_show, "approve": cmd_approve, "reject": cmd_reject}


def _parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--operator-email", required=True)
    sub = ap.add_subparsers(dest="command", required=True)
    sub.add_parser("list")
    for name in ("show", "approve", "reject"):
        p = sub.add_parser(name)
        p.add_argument("--state", required=True)
        p.add_argument("--county", required=True)
        p.add_argument("--instrument", required=True)
        if name == "approve":
            p.add_argument("--parcel", required=True)
        if name == "reject":
            p.add_argument("--reason", required=True, choices=pr.REJECT_REASONS)
    return ap


def main(argv=None, auth_factory=operator_session, session_factory=None) -> None:
    args = _parser().parse_args(argv)
    with auth_factory() as auth:
        op = _operator(auth, args.operator_email)
    if session_factory is None:
        from src.db.session import system_sync_session as session_factory
    with session_factory() as db:
        try:
            _COMMANDS[args.command](db, op, args)
        except pr.ReviewError as exc:
            db.rollback()
            raise SystemExit(f"refused: {exc}") from exc


if __name__ == "__main__":
    main()
