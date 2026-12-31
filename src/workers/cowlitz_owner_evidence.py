"""Cowlitz strict qualification: is the Assessor's deed holder the party on the lead?

Under ``cowlitz_strict_v1`` (src/api/lead_qualification.py, COWLITZ_STRICT_QUALIFICATION, off)
a Cowlitz lead is delivered and billed only with a parcel the Assessor lists, an owner verified
for that parcel, a property address and a mailing address.

The owner is DEED_HOLDER_NAME on the county's own parcel layer, read once per run for the run's
exact parcels. ``enrichment_data.owner_evidence`` (never returned by the API) records:
    source       "cowlitz_assessor"
    pin          the parcel asked about, as the lead carries it
    match        verified | different | several | absent (no holder shown) | no_parcel
    party_fp     fingerprint of the party it was judged for: a renamed row is judged again
    observed_at  when the layer answered
No owner name is stored or logged here.

The party is a decedent, a borrower or a title holder, never called the owner: a holder who is
somebody else (sold, inherited, transferred, or the wrong parcel) goes to review for every record
type, a probate included.
"""
from __future__ import annotations

import json
from datetime import UTC, datetime

from sqlalchemy import text

from src.api.lead_qualification import (
    COWLITZ_EVIDENCE_SOURCE,
    COWLITZ_STRICT_TYPES,
    EVIDENCE_KEY,
    POLICY_COWLITZ_STRICT,
    POLICY_KEY,
    POLICY_RECORD_TYPE_KEY,
    cowlitz_pin,
    party_fingerprint,
)
from src.utils.logger import setup_logger

_logger = setup_logger("worker.cowlitz_owner_evidence")

_RUN = "job_id = CAST(:jid AS uuid) AND user_id = CAST(:uid AS uuid)"
_OBJECT = "(enrichment_data IS NULL OR jsonb_typeof(enrichment_data::jsonb) IN ('object', 'null'))"
_STAMP_SQL = text(f"""
    UPDATE results SET enrichment_data = (
        (CASE WHEN jsonb_typeof(enrichment_data::jsonb) = 'object'
              THEN enrichment_data::jsonb ELSE '{{}}'::jsonb END)
        || jsonb_build_object('{POLICY_KEY}', '{POLICY_COWLITZ_STRICT}',
                              '{POLICY_RECORD_TYPE_KEY}', CAST(:rt AS text)))::json
    WHERE {_RUN} AND {_OBJECT}
""")  # noqa: S608 -- splices only module constants; every value is bound
_COUNT_SQL = text(f"""
    SELECT count(*) FILTER (WHERE enrichment_data->>'{POLICY_KEY}' = '{POLICY_COWLITZ_STRICT}') AS stamped,
           count(*) AS total
    FROM results WHERE {_RUN}
""")  # noqa: S608 -- splices only module constants; every value is bound
_ROWS_SQL = text(f"SELECT id::text AS id, party_name, parcel_id FROM results WHERE {_RUN}")  # noqa: S608
_WRITE_SQL = text(f"""
    UPDATE results r SET enrichment_data =
        (r.enrichment_data::jsonb || jsonb_build_object('{EVIDENCE_KEY}', e.evidence))::json
    FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS e(id uuid, party text, parcel text, evidence jsonb)
    WHERE r.id = e.id AND r.party_name IS NOT DISTINCT FROM e.party
      AND r.parcel_id IS NOT DISTINCT FROM e.parcel
      AND r.enrichment_data->>'{POLICY_KEY}' = '{POLICY_COWLITZ_STRICT}'
""")  # noqa: S608 -- splices only module constants; every value is bound


def applies(county: str | None, record_type: str | None, state: str | None = "WA") -> bool:
    return ((county or "").strip().lower() == "cowlitz" and (state or "").strip().upper() == "WA"
            and record_type in COWLITZ_STRICT_TYPES)


def run_is_stamped(db, job_id: str, user_id) -> bool:
    """True when any row of the run is under cowlitz_strict_v1."""
    return db.execute(_COUNT_SQL, {"jid": job_id, "uid": str(user_id)}).one().stamped > 0


def read_holders(db, job_id: str, user_id: str, *, enabled: bool) -> dict[str, set[str]] | None:
    """The Assessor's holders for this run's parcels, or None when the run is not under the
    policy. Asks the county, so it runs BEFORE the caller locks the job row. Raises when the
    layer does not answer in full: silence is never read as "no owner"."""
    if not (enabled or run_is_stamped(db, job_id, user_id)):
        return None
    from src.scrapers.cowlitz_wa_tax_delinquent import read_deed_holders

    rows = db.execute(_ROWS_SQL, {"jid": job_id, "uid": str(user_id)}).all()
    pins = sorted({pin for r in rows if (pin := cowlitz_pin(r.parcel_id))})
    db.rollback()   # no transaction stays open while the county is asked
    return read_deed_holders(pins)


def prepare_run(db, job_id: str, user_id: str, *, county: str | None, record_type: str | None,
                enabled: bool, holders: dict[str, set[str]] | None = None) -> bool:
    """Put a Cowlitz run under cowlitz_strict_v1 before its claim transfer and hold; True if it
    is. All rows or none, whatever position the switch was in when an earlier attempt inserted
    some of them. A row that cannot carry the stamp, or a parcel ``holders`` was not asked about
    (the row changed since), raises: the caller fails the attempt unbilled. Does not commit."""
    if not applies(county, record_type):
        return False
    if not (enabled or run_is_stamped(db, job_id, user_id)):
        return False
    if holders is None:
        raise RuntimeError("cowlitz_strict_v1 needs the Assessor's answer first")
    params = {"jid": job_id, "uid": str(user_id)}
    db.execute(_STAMP_SQL, {**params, "rt": record_type})
    counts = db.execute(_COUNT_SQL, params).one()
    if counts.stamped != counts.total:
        raise RuntimeError("a row of this Cowlitz run cannot carry cowlitz_strict_v1")
    now = datetime.now(UTC).isoformat()
    tally: dict[str, int] = {}
    payload = []
    for row in db.execute(_ROWS_SQL, params).all():
        pin = cowlitz_pin(row.parcel_id)
        if pin is None:
            continue   # parcel_unresolved says it
        if pin not in holders:
            raise RuntimeError("a Cowlitz parcel changed after the Assessor was asked")
        match = judge(holders[pin], row.party_name)
        tally[match] = tally.get(match, 0) + 1
        payload.append({"id": row.id, "party": row.party_name, "parcel": row.parcel_id, "evidence": {
            "source": COWLITZ_EVIDENCE_SOURCE, "pin": pin, "match": match,
            "party_fp": party_fingerprint(row.party_name), "observed_at": now}})
    if payload:
        db.execute(_WRITE_SQL, {"rows": json.dumps(payload)})
    _logger.info("Cowlitz owner evidence for job %s: %s", job_id, tally)
    return True


def judge(holders: set[str] | None, party: str | None) -> str:
    """``holders``: the names the layer shows for the parcel; None when it lists no such parcel."""
    from src.scrapers.enrichment.king_parcel_repair import owner_matches_party
    from src.workers.king_owner_evidence import _same_owner

    if holders is None:
        return "no_parcel"
    named = {h for h in holders if h.strip()}
    if not named:
        return "absent"
    if len(named) > 1:
        return "several"   # the layer contradicts itself: never pick one
    return "verified" if _same_owner(next(iter(named)), party, owner_matches_party) else "different"
