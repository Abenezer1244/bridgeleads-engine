"""Operator decisions on a recording's review-candidate parcel (migration 211).

A recorder scraper that cannot read a recording's parcel but finds exactly one parcel the
index points to keeps it as a REVIEW candidate (Benton EagleWeb, #675): the saved row reads
``recording_apn_lookup = "ambiguous"`` with ``apn_candidates``, and is never attached on its
own (owner, 2026-11-24). This module records an operator's decision on such a candidate,
once per recording. The scraper (eagleweb._apply_review_decisions) applies it on its next
run that finds the same single candidate, BEFORE the row is saved and dedup'd, so claim, enrichment,
billing and delivery stay in the normal pipeline. A finished row is never patched (Codex consult): its weak claim may already be released, and a
parcel changes its dedup hash, so a property already delivered could be billed twice.

Scope: Benton, WA (the only county whose EagleWeb rows #675 marks this way).

Guards on a decision:
  - the recording must have a saved row #675's prefix review produced: evidence in its exact
    form, one 15-digit candidate that is the parcel the evidence names and starts with the
    evidence's index prefix;
  - EVERY "ambiguous" row saved for the recording, by any account, must be such a row and
    all must name the same parcel: another row naming other or more parcels makes it a
    multi-parcel case this review does not decide (Codex: a candidate count alone never
    authorizes, the operator decides from the image, and choosing one parcel would drop
    the others);
  - an approval names that candidate, and the county parcel layer must give it a current
    site address (looked up by the caller OUTSIDE the transaction and passed in);
  - one decision per recording: a second one is refused, never overwritten (the first may
    already have been applied to a run);
  - rejections carry a fixed reason code, never free text (it could name someone).
No PII is read or written: instrument numbers, parcels, reason codes and reviewer ids.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

from sqlalchemy import text

# Kept in step with ck_parcel_review_decisions_shape (migration 211).
REJECT_REASONS = ("wrong_parcel", "not_determinable")

# The scope: the county whose EagleWeb rows #675 marks with a prefix review candidate.
_SCOPE = ("WA", "benton")

# What eagleweb._resolve_index_prefixes writes, in full: the index prefix and the one parcel.
# A platted lot (index legal) carries whatever digits the index shows, or "none".
_EVIDENCE_RE = (r"(?:^handwritten parcel; index prefix(?= [0-9]{10})"
                r"|^index legal lot [0-9]{1,4} block [0-9]{1,4}; index prefix) "
                r"([0-9]{1,14}|none) -> only parcel ([0-9]{15}) "
                r"on the assessor roll \(needs review\)$")

# The recording's instrument: the year-dashed number that ENDS the index Description cell
# EagleWeb stores as doc_type ("Cert Of Death" + newline + "2026-021485"), never one inside the label.
_INSTRUMENT_SQL = r"substring(r.doc_type from '(?:^|\s)(\d{4}-\d{5,})\s*$')"

# Every "ambiguous" row saved for an in-scope recording, by any account: its candidate array
# (NULL unless it is an array, so no JSON function below meets a scalar or object), the
# evidence's (prefix, parcel), and whether it is an eligible prefix-review row.
_SAVED_SQL = f"""
    SELECT s.*, COALESCE(s.arr IS NOT NULL AND json_array_length(s.arr) = 1
                 AND json_typeof(s.arr -> 0) = 'string' AND s.ev IS NOT NULL
                 AND s.arr ->> 0 = s.ev[2]
                 AND (s.ev[1] = 'none' OR starts_with(s.ev[2], s.ev[1])), false) AS eligible
    FROM (
      SELECT r.id AS rid, upper(sc.state) AS state, lower(sc.county) AS county,
             {_INSTRUMENT_SQL} AS instrument, r.date_recorded_parsed AS recorded,
             CASE WHEN json_typeof(r.enrichment_data -> 'apn_candidates') = 'array'
                  THEN r.enrichment_data -> 'apn_candidates' END AS arr,
             regexp_match(r.enrichment_data ->> 'recording_apn_evidence', '{_EVIDENCE_RE}') AS ev
      FROM results r
      JOIN jobs j ON j.id = r.job_id
      JOIN scraper_configs sc ON sc.id = j.scraper_config_id
      WHERE r.enrichment_data ->> 'recording_apn_lookup' = 'ambiguous'
        AND upper(sc.state) = '{_SCOPE[0]}' AND lower(sc.county) = '{_SCOPE[1]}'
    ) s
    WHERE s.instrument IS NOT NULL
"""  # noqa: S608 - fixed literals only

# Per recording with at least one eligible row: the parcels its ELIGIBLE rows name (only
# validated 15-digit values ever reach output or a GIS lookup), the eligible rows, and whether
# any other ambiguous row exists for it (which blocks every decision).
_RECORDINGS_SQL = f"""
    SELECT a.state, a.county, a.instrument,
           array_agg(DISTINCT a.arr ->> 0 ORDER BY a.arr ->> 0) FILTER (WHERE a.eligible) AS cands,
           count(DISTINCT a.rid) FILTER (WHERE a.eligible) AS n,
           NOT bool_and(a.eligible) AS other_rows, max(a.recorded) AS recorded
    FROM ({_SAVED_SQL}) a
    GROUP BY a.state, a.county, a.instrument
    HAVING bool_or(a.eligible)
"""  # noqa: S608 - fixed literals only


class ReviewError(ValueError):
    """A decision the recording's saved candidates or an existing decision forbid."""


def instrument_of(doc_type: str | None) -> str | None:
    """The recording number as the saved row is keyed: the Python twin of _INSTRUMENT_SQL."""
    m = re.search(r"(?:^|\s)(\d{4}-\d{5,})\s*$", doc_type or "")
    return m.group(1) if m else None


def decisions(db, state: str, county: str, instruments) -> dict[str, tuple[str, str | None]]:
    """{instrument: (decision, parcel)} for the recordings already decided."""
    rows = db.execute(text(
        "SELECT instrument_number, decision, parcel_id FROM parcel_review_decisions "
        "WHERE state = :st AND county = :co AND instrument_number = ANY(CAST(:ins AS text[]))"
    ), {"st": state.strip().upper(), "co": county.strip().lower(),
        "ins": [i for i in instruments if i]}).all()
    return {r.instrument_number: (r.decision, r.parcel_id) for r in rows}


@dataclass(frozen=True)
class Recording:
    state: str
    county: str
    instrument: str
    candidates: tuple[str, ...]
    rows: int
    recorded: object
    other_rows: bool = False  # an ambiguous row of the recording is not a prefix-review row


def _key(state: str, county: str, instrument: str) -> dict:
    return {"st": state.strip().upper(), "co": county.strip().lower(), "ins": instrument.strip()}


def pending(db) -> list[Recording]:
    """Recordings with saved review candidates and no decision yet, oldest first."""
    rows = db.execute(text(
        f"SELECT * FROM ({_RECORDINGS_SQL}) c "  # noqa: S608 - fixed literals; values bound
        f"WHERE NOT EXISTS (SELECT 1 FROM parcel_review_decisions d WHERE d.state = c.state "
        f"                  AND d.county = c.county AND d.instrument_number = c.instrument) "
        f"ORDER BY recorded NULLS LAST, instrument"
    )).all()
    return [Recording(r.state, r.county, r.instrument, tuple(r.cands or ()), int(r.n), r.recorded,
                      bool(r.other_rows)) for r in rows]


def recording(db, state: str, county: str, instrument: str) -> Recording | None:
    """The recording's saved candidates, or None when no eligible row carries one."""
    k = _key(state, county, instrument)
    row = db.execute(text(
        f"SELECT * FROM ({_RECORDINGS_SQL}) c "  # noqa: S608 - fixed literals; values bound
        f"WHERE c.state = :st AND c.county = :co AND c.instrument = :ins"
    ), k).one_or_none()
    if row is None:
        return None
    return Recording(k["st"], k["co"], k["ins"], tuple(row.cands or ()), int(row.n), row.recorded,
                     bool(row.other_rows))


def _candidate_recording(db, k: dict) -> Recording:
    rec = recording(db, k["st"], k["co"], k["ins"])
    if rec is None:
        raise ReviewError("no saved review candidate for that recording")
    return rec


def existing(db, state: str, county: str, instrument: str):
    """The recording's decision row (decision, parcel_id, reason, reviewed_at) or None."""
    return db.execute(text(
        "SELECT decision, parcel_id, reason, reviewed_at FROM parcel_review_decisions "
        "WHERE state = :st AND county = :co AND instrument_number = :ins"
    ), _key(state, county, instrument)).one_or_none()


def _single_candidate(rec: Recording) -> str:
    if rec.other_rows:
        raise ReviewError("another saved row for the recording is not a prefix review "
                          "candidate: multi-parcel recordings are not decided here")
    if len(rec.candidates) != 1:
        raise ReviewError(f"the recording has {len(rec.candidates)} candidate parcels: "
                          "multi-parcel recordings are not decided here")
    return rec.candidates[0]


def _insert(db, k: dict, *, decision: str, parcel: str | None, reason: str | None,
            reviewer: str, expect: str) -> None:
    """Write the decision only if, in this same statement, the recording still has exactly
    the one eligible candidate ``expect`` the caller checked and no other ambiguous row (a
    scraper may have saved one since: Codex). The unique constraint settles competing
    reviewers: an earlier decision wins and this one is refused, never merged."""
    done = db.execute(text(
        f"INSERT INTO parcel_review_decisions "  # noqa: S608 - fixed literals; values bound
        f"  (id, state, county, instrument_number, decision, parcel_id, reason, reviewed_by) "
        f"SELECT gen_random_uuid(), :st, :co, :ins, :d, :p, :r, CAST(:by AS uuid) "
        f"WHERE EXISTS (SELECT 1 FROM ({_RECORDINGS_SQL}) c WHERE c.state = :st AND c.county = :co "
        f"              AND c.instrument = :ins AND NOT c.other_rows "
        f"              AND c.cands = ARRAY[CAST(:expect AS text)]) "
        f"ON CONFLICT ON CONSTRAINT uq_parcel_review_decisions_recording DO NOTHING "
        f"RETURNING id"
    ), {**k, "d": decision, "p": parcel, "r": reason, "by": reviewer, "expect": expect}).scalar()
    if done is None:
        if existing(db, k["st"], k["co"], k["ins"]) is not None:
            raise ReviewError("the recording already has a decision")
        raise ReviewError("the recording's saved candidates changed: run list and show again")


def check_approvable(db, rec: Recording, parcel: str) -> str:
    """The parcel an approval of ``rec`` would record, or ReviewError. Callers run it before
    any network lookup (no GIS request for a typo or a blocked recording); approve() runs it
    again inside its transaction."""
    if existing(db, rec.state, rec.county, rec.instrument) is not None:
        raise ReviewError("the recording already has a decision")
    only = _single_candidate(rec)
    if parcel.strip() != only:
        raise ReviewError("that parcel is not the recording's review candidate")
    return only


def approve(db, *, state: str, county: str, instrument: str, parcel: str, reviewer: str,
            situs: str | None) -> Recording:
    """Approve ``parcel`` for the recording. ``situs`` is the parcel layer's current site
    address for it, looked up by the caller before this transaction. Caller commits."""
    k = _key(state, county, instrument)
    rec = _candidate_recording(db, k)
    only = check_approvable(db, rec, parcel)
    if not (situs or "").strip():
        raise ReviewError("the county parcel layer has no site address for that parcel")
    _insert(db, k, decision="approved", parcel=only, reason=None, reviewer=reviewer, expect=only)
    return rec


def reject(db, *, state: str, county: str, instrument: str, reason: str, reviewer: str) -> Recording:
    """Reject the recording's candidate with a fixed reason code. Caller commits."""
    if reason not in REJECT_REASONS:
        raise ReviewError(f"reason must be one of {', '.join(REJECT_REASONS)}")
    k = _key(state, county, instrument)
    rec = _candidate_recording(db, k)
    only = _single_candidate(rec)  # a multi-parcel recording is not closed by this review either
    _insert(db, k, decision="rejected", parcel=None, reason=reason, reviewer=reviewer, expect=only)
    return rec
