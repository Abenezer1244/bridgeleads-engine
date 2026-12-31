"""King strict qualification: is the county's owner of a lead's parcel known and right?

Under ``king_strict_v1`` (src/api/lead_qualification.py, KING_STRICT_QUALIFICATION, off) a King
probate, death-certificate, pre-foreclosure, trustee-sale or tax lead is delivered and billed
only with an owner verified for its own parcel, a property address and a mailing address.

The owner is the one King's assessor page named for that exact PIN, read from the answers every
King run and the owner sweep already store (``king_parcel_owners``): nothing here asks the
county anything. ``enrichment_data.owner_evidence`` (never returned by the API) records:
    source       "king_parcel_owners"
    pin          the 10-digit PIN the answer is about
    match        verified | different | absent | pending
    party_fp     fingerprint of the party it was judged for: a renamed row is judged again
    observed_at  when the county gave the answer, null while pending
No owner name is stored or logged here.

A foreclosure names its borrower and a tax lead its taxpayer, so an owner who is somebody
else is ``different`` (the property was sold, or the parcel is wrong). A probate or death filing names the person who
died: heirs and trusts holding the title are expected, so any owner on record verifies it.
"""
from __future__ import annotations

import json

from sqlalchemy import text

from src.api.lead_qualification import (
    EVIDENCE_KEY,
    KING_EVIDENCE_SOURCE,
    KING_FORECLOSURE_TYPES,
    KING_STRICT_TYPES,
    POLICY_KEY,
    POLICY_KING_STRICT,
    POLICY_RECORD_TYPE_KEY,
    king_pin,
    king_pin_sql,
    party_fingerprint,
)
from src.utils.logger import setup_logger

_logger = setup_logger("worker.king_owner_evidence")

# How old a stored answer may be and still name the owner (owner_recovery._FRESH_DAYS).
_FRESH_DAYS = 30
# Held rows judged again per late-delivery tick.
_REFRESH_ROWS = 2000

_OBJECT = "(enrichment_data IS NULL OR jsonb_typeof(enrichment_data::jsonb) IN ('object', 'null'))"
_STAMP_SQL = text(f"""
    UPDATE results SET enrichment_data = (
        (CASE WHEN jsonb_typeof(enrichment_data::jsonb) = 'object'
              THEN enrichment_data::jsonb ELSE '{{}}'::jsonb END)
        || jsonb_build_object('{POLICY_KEY}', '{POLICY_KING_STRICT}',
                              '{POLICY_RECORD_TYPE_KEY}', CAST(:rt AS text)))::json
    WHERE job_id = CAST(:jid AS uuid) AND user_id = CAST(:uid AS uuid) AND {_OBJECT}
""")  # noqa: S608 -- splices only module constants; every value is bound
_COUNT_SQL = text(f"""
    SELECT count(*) FILTER (WHERE enrichment_data->>'{POLICY_KEY}' = '{POLICY_KING_STRICT}') AS stamped,
           count(*) AS total
    FROM results WHERE job_id = CAST(:jid AS uuid) AND user_id = CAST(:uid AS uuid)
""")  # noqa: S608 -- splices only module constants; every value is bound

_ANSWER = f"""
    LEFT JOIN king_parcel_owners k ON k.parcel_id = {king_pin_sql('r')}
         AND k.outcome IN ('found', 'not_on_record')
         AND k.observed_at > now() - make_interval(days => {_FRESH_DAYS})
"""
_COLUMNS = ("r.id::text AS id, r.party_name, r.parcel_id, r.enrichment_data, "
            "k.outcome, k.owner_name, k.observed_at")
_RUN_ROWS_SQL = text(f"""
    SELECT {_COLUMNS} FROM results r {_ANSWER}
    WHERE r.job_id = CAST(:jid AS uuid) AND r.user_id = CAST(:uid AS uuid)
""")  # noqa: S608 -- splices only module constants; every value is bound
_WRITE_SQL = text(f"""
    UPDATE results r SET enrichment_data =
        (r.enrichment_data::jsonb || jsonb_build_object('{EVIDENCE_KEY}', e.evidence))::json
    FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS e(id uuid, party text, evidence jsonb)
    WHERE r.id = e.id AND r.party_name IS NOT DISTINCT FROM e.party
      AND r.enrichment_data->>'{POLICY_KEY}' = '{POLICY_KING_STRICT}'
""")  # noqa: S608 -- splices only module constants; every value is bound


def applies(county: str | None, record_type: str | None, state: str | None = "WA") -> bool:
    return ((county or "").strip().lower() == "king" and (state or "").strip().upper() == "WA"
            and record_type in KING_STRICT_TYPES)


def run_is_stamped(db, job_id: str, user_id) -> bool:
    """True when any row of the run is under king_strict_v1."""
    return db.execute(_COUNT_SQL, {"jid": job_id, "uid": str(user_id)}).one().stamped > 0


def prepare_run(db, job_id: str, user_id: str, *, county: str | None,
                record_type: str | None, enabled: bool) -> bool:
    """Put a King run under king_strict_v1 before its claim transfer and hold; True if it is.

    Stamped here, once, rather than at insert: all rows or none, whatever position the switch
    was in when an earlier attempt inserted some of them. A run already stamped stays under
    the policy. A row that cannot carry the stamp raises, and the caller fails the attempt
    unbilled. Does not commit."""
    if not applies(county, record_type):
        return False
    if not (enabled or run_is_stamped(db, job_id, user_id)):
        return False
    params = {"jid": job_id, "uid": str(user_id)}
    db.execute(_STAMP_SQL, {**params, "rt": record_type})
    counts = db.execute(_COUNT_SQL, params).one()
    if counts.stamped != counts.total:
        raise RuntimeError("a row of this King run cannot carry king_strict_v1")
    _logger.info("King owner evidence for job %s: %s", job_id,
                 _write(db, db.execute(_RUN_ROWS_SQL, params).all()))
    return True


def _evidence(row) -> dict:
    from src.scrapers.enrichment.king_parcel_repair import owner_matches_party

    ed = row.enrichment_data if isinstance(row.enrichment_data, dict) else {}
    if row.outcome is None:
        match = "pending"
    elif row.outcome != "found" or not (row.owner_name or "").strip():
        match = "absent"
    elif (ed.get(POLICY_RECORD_TYPE_KEY) in (*KING_FORECLOSURE_TYPES, "tax_delinquent")
          and not _same_owner(row.owner_name, row.party_name, owner_matches_party)):
        match = "different"
    else:
        match = "verified"
    return {"source": KING_EVIDENCE_SOURCE, "pin": king_pin(row.parcel_id, ed), "match": match,
            "party_fp": party_fingerprint(row.party_name),
            "observed_at": row.observed_at.isoformat() if row.observed_at else None}


def _same_owner(owner: str, party: str | None, person_match) -> bool:
    """A person in common (whole names), or the same company, trust or estate name."""
    def key(name: str | None) -> str:
        return "".join(c for c in (name or "").upper() if c.isalnum())

    return bool(key(party)) and (key(owner) == key(party) or person_match(owner, party))


def _write(db, rows) -> dict[str, int]:
    counts: dict[str, int] = {}
    payload = []
    for row in rows:
        evidence = _evidence(row)
        counts[evidence["match"]] = counts.get(evidence["match"], 0) + 1
        payload.append({"id": row.id, "party": row.party_name, "evidence": evidence})
    if payload:
        db.execute(_WRITE_SQL, {"rows": json.dumps(payload)})
    return counts


def judge_again(result_ids: list[str]) -> None:
    """Judge these rows against the answers stored now, right before they are charged."""
    from src.db.session import system_sync_session

    with system_sync_session() as db:
        _write(db, db.execute(text(
            f"SELECT {_COLUMNS} FROM results r {_ANSWER} WHERE r.id = ANY(CAST(:ids AS uuid[]))"),  # noqa: S608
            {"ids": result_ids}).all())
        db.commit()


def confirmed_under_lock(db, result_id: str) -> bool:
    """The verified answer is still the county's current one; it cannot change until ``db``
    commits. Asked with the row locked, right before its charge."""
    return db.execute(text(f"""
        SELECT 1 FROM results r JOIN king_parcel_owners k ON k.parcel_id = {king_pin_sql('r')}
        WHERE r.id = CAST(:rid AS uuid) AND k.outcome = 'found'
          AND k.observed_at > now() - make_interval(days => {_FRESH_DAYS})
          AND k.observed_at = (r.enrichment_data->'{EVIDENCE_KEY}'->>'observed_at')::timestamptz
        FOR SHARE OF k
    """), {"rid": result_id}).first() is not None  # noqa: S608 -- splices only module constants


def refresh_held(held_sql: str) -> int:
    """Judge again the held King rows whose county answer or party changed since; how many.

    ``held_sql`` is late delivery's own guarded predicate for a king_strict_v1 hold over
    ``r``. Runs at the start of its tick, so a lead whose owner a sweep has since stored can
    qualify. Reads stored answers only."""
    from src.db.session import system_sync_session

    with system_sync_session() as db:
        rows = db.execute(text(f"""
            SELECT {_COLUMNS} FROM results r {_ANSWER}
            WHERE {held_sql} AND k.parcel_id IS NOT NULL
              AND ((r.enrichment_data->'{EVIDENCE_KEY}'->>'observed_at') IS NULL
                   OR (r.enrichment_data->'{EVIDENCE_KEY}'->>'observed_at')::timestamptz <> k.observed_at
                   OR COALESCE(r.enrichment_data->'{EVIDENCE_KEY}'->>'party_fp', '')
                      <> COALESCE(encode(sha256(convert_to(r.party_name, 'UTF8')), 'hex'), ''))
            ORDER BY r.created_at, r.id LIMIT {_REFRESH_ROWS}
        """)).all()  # noqa: S608 -- splices only module constants
        if rows:
            _write(db, rows)
        db.commit()
    return len(rows)
