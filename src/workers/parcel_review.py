"""Operator decisions on a recording's review-candidate parcel (migration 173).

A recorder scraper that cannot read a recording's parcel but finds exactly one parcel the
index points to keeps it as a REVIEW candidate (Benton EagleWeb, #675): the saved row reads
``recording_apn_lookup = "ambiguous"`` with ``apn_candidates``, and is never attached on its
own (owner, 2026-11-24). This module records an operator's decision on such a candidate,
once per recording. The scraper applies an approval on its next run BEFORE the row is saved
and dedup'd, so claim, enrichment, billing and delivery stay in the normal pipeline. A
finished row is never patched (Codex consult): its weak claim may already be released, and a
parcel changes its dedup hash, so a property already delivered could be billed twice.

Guards on a decision:
  - the recording must have a saved row whose candidates are exactly ONE parcel: a
    recording with two or more distinct candidates is a multi-parcel case this review does
    not cover (Codex: a candidate count alone never authorizes, the operator decides from
    the image, and choosing one parcel would drop the others);
  - an approval names that candidate, and the county parcel layer must give it a current
    site address (looked up by the caller OUTSIDE the transaction and passed in);
  - one decision per recording: a second one is refused, never overwritten (the first may
    already have been applied to a run);
  - rejections carry a fixed reason code, never free text (it could name someone).
No PII is read or written: instrument numbers, parcels, reason codes and reviewer ids.
"""
from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy import text

REJECT_REASONS = ("wrong_parcel", "not_determinable")

# The recording's instrument number inside a results row's doc_type ("Cert Of Death\n2026-021485"),
# the same pattern src/scrapers/templates/eagleweb.py (_INSTRUMENT_RE) reads it with.
_INSTRUMENT_SQL = r"substring(r.doc_type from '(\d{4}-\d{5,})')"

# One row per (state, county, instrument, candidate) among saved review candidates.
_CANDIDATES_SQL = f"""
    SELECT upper(sc.state) AS state, lower(sc.county) AS county, {_INSTRUMENT_SQL} AS instrument,
           cand.value AS parcel, count(*) AS rows, max(r.date_recorded_parsed) AS recorded
    FROM results r
    JOIN jobs j ON j.id = r.job_id
    JOIN scraper_configs sc ON sc.id = j.scraper_config_id
    CROSS JOIN LATERAL json_array_elements_text(
        CASE WHEN json_typeof(r.enrichment_data -> 'apn_candidates') = 'array'
             THEN r.enrichment_data -> 'apn_candidates' ELSE '[]'::json END) AS cand(value)
    WHERE r.enrichment_data ->> 'recording_apn_lookup' = 'ambiguous'
      AND {_INSTRUMENT_SQL} IS NOT NULL
"""  # noqa: S608 - fixed literals only


class ReviewError(ValueError):
    """A decision the recording's saved candidates or an existing decision forbid."""


@dataclass(frozen=True)
class Recording:
    state: str
    county: str
    instrument: str
    candidates: tuple[str, ...]
    rows: int
    recorded: object


def _key(state: str, county: str, instrument: str) -> dict:
    return {"st": state.strip().upper(), "co": county.strip().lower(), "ins": instrument.strip()}


def pending(db) -> list[Recording]:
    """Recordings with saved review candidates and no decision yet, oldest first."""
    rows = db.execute(text(
        f"SELECT state, county, instrument, array_agg(DISTINCT parcel ORDER BY parcel) AS cands, "  # noqa: S608 - fixed literals; values bound
        f"       sum(rows) AS n, max(recorded) AS recorded "
        f"FROM ({_CANDIDATES_SQL} GROUP BY 1, 2, 3, 4) c "
        f"WHERE NOT EXISTS (SELECT 1 FROM parcel_review_decisions d WHERE d.state = c.state "
        f"                  AND d.county = c.county AND d.instrument_number = c.instrument) "
        f"GROUP BY state, county, instrument ORDER BY max(recorded) NULLS LAST, instrument"
    )).all()
    return [Recording(r.state, r.county, r.instrument, tuple(r.cands), int(r.n), r.recorded)
            for r in rows]


def recording(db, state: str, county: str, instrument: str) -> Recording:
    """The recording's saved candidates; ReviewError when it has none."""
    k = _key(state, county, instrument)
    row = db.execute(text(
        f"SELECT array_agg(DISTINCT parcel ORDER BY parcel) AS cands, sum(rows) AS n, "  # noqa: S608 - fixed literals; values bound
        f"       max(recorded) AS recorded "
        f"FROM ({_CANDIDATES_SQL} GROUP BY 1, 2, 3, 4) c "
        f"WHERE c.state = :st AND c.county = :co AND c.instrument = :ins"
    ), k).one()
    if not row.cands:
        raise ReviewError("no saved review candidate for that recording")
    return Recording(k["st"], k["co"], k["ins"], tuple(row.cands), int(row.n), row.recorded)


def existing(db, state: str, county: str, instrument: str):
    """The recording's decision row (decision, parcel_id, reason, reviewed_at) or None."""
    return db.execute(text(
        "SELECT decision, parcel_id, reason, reviewed_at FROM parcel_review_decisions "
        "WHERE state = :st AND county = :co AND instrument_number = :ins"
    ), _key(state, county, instrument)).one_or_none()


def _single_candidate(rec: Recording) -> str:
    if len(rec.candidates) != 1:
        raise ReviewError(f"the recording has {len(rec.candidates)} candidate parcels: "
                          "multi-parcel recordings are not decided here")
    return rec.candidates[0]


def _insert(db, k: dict, *, decision: str, parcel: str | None, reason: str | None,
            reviewer: str) -> None:
    # The unique constraint is the lock: a concurrent or earlier decision wins and this
    # one is refused, never merged.
    done = db.execute(text(
        "INSERT INTO parcel_review_decisions "
        "  (id, state, county, instrument_number, decision, parcel_id, reason, reviewed_by) "
        "VALUES (gen_random_uuid(), :st, :co, :ins, :d, :p, :r, :by) "
        "ON CONFLICT ON CONSTRAINT uq_parcel_review_decisions_recording DO NOTHING "
        "RETURNING id"
    ), {**k, "d": decision, "p": parcel, "r": reason, "by": reviewer}).scalar()
    if done is None:
        raise ReviewError("the recording already has a decision")


def approve(db, *, state: str, county: str, instrument: str, parcel: str, reviewer: str,
            situs: str | None) -> Recording:
    """Approve ``parcel`` for the recording. ``situs`` is the parcel layer's current site
    address for it, looked up by the caller before this transaction. Caller commits."""
    k = _key(state, county, instrument)
    rec = recording(db, k["st"], k["co"], k["ins"])
    if existing(db, k["st"], k["co"], k["ins"]) is not None:
        raise ReviewError("the recording already has a decision")
    only = _single_candidate(rec)
    if parcel.strip() != only:
        raise ReviewError("that parcel is not the recording's review candidate")
    if not (situs or "").strip():
        raise ReviewError("the county parcel layer has no site address for that parcel")
    _insert(db, k, decision="approved", parcel=only, reason=None, reviewer=reviewer)
    return rec


def reject(db, *, state: str, county: str, instrument: str, reason: str, reviewer: str) -> Recording:
    """Reject the recording's candidate with a fixed reason code. Caller commits."""
    if reason not in REJECT_REASONS:
        raise ReviewError(f"reason must be one of {', '.join(REJECT_REASONS)}")
    k = _key(state, county, instrument)
    rec = recording(db, k["st"], k["co"], k["ins"])
    _insert(db, k, decision="rejected", parcel=None, reason=reason, reviewer=reviewer)
    return rec
