"""Clark strict qualification: is the county's owner of a lead's parcel known and right?

Under ``clark_strict_v1`` (src/api/lead_qualification.py, CLARK_STRICT_QUALIFICATION, off) a
Clark probate, death-certificate, pre-foreclosure or trustee-sale lead is delivered and billed
only with an owner verified for its own parcel, a property address and a mailing address.

The owner is read from the same county Fact Sheet page that gives the mailing address
(src/scrapers/enrichment/clark_pic.py), judged in memory, and only the verdict is stored in
``enrichment_data.owner_evidence`` (never returned by the API):
    source       "clark_pic"
    pin          the parcel the page answered for (clark_pin)
    match        verified | different | absent
    party_fp     fingerprint of the party it was judged for: a renamed row is judged again
    observed_at  when the county gave the answer (UTC ISO)
The county owner's name is never stored or logged.

A foreclosure names its borrower and a transfer-on-death deed its living owner, so an owner who
is somebody else is ``different`` (the property was sold, or the parcel is wrong). A death
filing names the person who died: heirs and trusts holding the title are expected, so any owner
on record verifies it. A probate row with no recognised subtype is held to the stricter rule.
"""
from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

from sqlalchemy import text

from src.api.lead_actionability import DELIVERY_EXCLUDED_KEY, NO_ADDRESS, NOT_QUALIFIED
from src.api.lead_qualification import (
    CLARK_EVIDENCE_SOURCE,
    CLARK_STRICT_TYPES,
    EVIDENCE_KEY,
    POLICY_CLARK_STRICT,
    POLICY_KEY,
    clark_pin,
    party_fingerprint,
)
from src.config import settings
from src.scrapers.probate import ProbateSignal
from src.utils.logger import setup_logger

_logger = setup_logger("worker.clark_owner_evidence")

# How old a county answer may be and still name the owner at a charge.
FRESH_DAYS = 30
_DEATH_SUBTYPES = (ProbateSignal.DEATH_INHERITANCE.value, ProbateSignal.NONPROBATE_TRANSFER.value)

_ATTEMPTS_KEY = "clark_owner_attempts"
_LAST_AT_KEY = "clark_owner_last_at"
_MAX_ATTEMPTS = 5
# Parcels per tick; the reader's own pace and call budget are the tighter bound.
_RECHECK_PARCELS = 25

_OBJECT = "(enrichment_data IS NULL OR jsonb_typeof(enrichment_data::jsonb) IN ('object', 'null'))"
_STAMP_SQL = text(f"""
    UPDATE results SET enrichment_data = (
        (CASE WHEN jsonb_typeof(enrichment_data::jsonb) = 'object'
              THEN enrichment_data::jsonb ELSE '{{}}'::jsonb END)
        || jsonb_build_object('{POLICY_KEY}', '{POLICY_CLARK_STRICT}'))::json
    WHERE job_id = CAST(:jid AS uuid) AND user_id = CAST(:uid AS uuid) AND {_OBJECT}
""")  # noqa: S608 -- splices only module constants; every value is bound
_COUNT_SQL = text(f"""
    SELECT count(*) FILTER (WHERE enrichment_data->>'{POLICY_KEY}' = '{POLICY_CLARK_STRICT}') AS stamped,
           count(*) AS total
    FROM results WHERE job_id = CAST(:jid AS uuid) AND user_id = CAST(:uid AS uuid)
""")  # noqa: S608 -- splices only module constants; every value is bound


def applies(county: str | None, record_type: str | None, state: str | None = "WA") -> bool:
    return ((county or "").strip().lower() == "clark" and (state or "").strip().upper() == "WA"
            and record_type in CLARK_STRICT_TYPES)


def run_is_stamped(db, job_id: str, user_id) -> bool:
    """True when any row of the run is under clark_strict_v1."""
    return db.execute(_COUNT_SQL, {"jid": job_id, "uid": str(user_id)}).one().stamped > 0


def prepare_run(db, job_id: str, user_id: str, *, county: str | None,
                record_type: str | None, enabled: bool) -> bool:
    """Put a Clark run under clark_strict_v1 before its claim transfer and hold; True if it is.

    All rows or none, whatever position the switch was in when an earlier attempt inserted
    some of them; a run already stamped stays under the policy. A row that cannot carry the
    stamp raises, and the caller fails the attempt unbilled. Does not commit."""
    if not applies(county, record_type):
        return False
    if not (enabled or run_is_stamped(db, job_id, user_id)):
        return False
    params = {"jid": job_id, "uid": str(user_id)}
    db.execute(_STAMP_SQL, params)
    counts = db.execute(_COUNT_SQL, params).one()
    if counts.stamped != counts.total:
        raise RuntimeError("a row of this Clark run cannot carry clark_strict_v1")
    return True


def judge(*, party_name, parcel_id, record_type, enrichment_data, owner: str | None,
          now: datetime | None = None) -> dict:
    """``{owner_evidence: verdict}`` for a row, or {} when the page's owner was not read.

    ``owner`` is the Fact Sheet's owner for exactly this parcel; "" when it names nobody."""
    pin = clark_pin(parcel_id)
    if owner is None or pin is None:
        return {}
    from src.scrapers.enrichment.king_parcel_repair import owner_matches_party
    from src.workers.king_owner_evidence import same_owner

    ed = enrichment_data if isinstance(enrichment_data, dict) else {}
    any_owner = record_type == "death_certificate" or (
        record_type == "probate" and ed.get("lead_subtype") in _DEATH_SUBTYPES)
    if not owner.strip():
        match = "absent"
    elif any_owner or same_owner(owner, party_name, owner_matches_party):
        match = "verified"
    else:
        match = "different"
    return {EVIDENCE_KEY: {
        "source": CLARK_EVIDENCE_SOURCE, "pin": pin, "match": match,
        "party_fp": party_fingerprint(party_name),
        "observed_at": (now or datetime.now(UTC)).isoformat(timespec="seconds")}}


def fresh_since(now: datetime | None = None) -> str:
    """The oldest ``observed_at`` a charge may rest on (compared as text: one UTC format)."""
    return ((now or datetime.now(UTC)) - timedelta(days=FRESH_DAYS)).isoformat(timespec="seconds")


# A held row that already has its mailing address but no usable verdict: the mailing sweep never
# asks about it again (its address was copied from an earlier run, the verdict expired before
# the account had quota, or the party changed). A settled "different"/"absent" is not re-asked.
_EV = f"(r.enrichment_data->'{EVIDENCE_KEY}')"
_WAITING_SQL = text(f"""
    SELECT r.id::text AS id, r.user_id::text AS user_id, r.parcel_id, r.party_name,
           r.enrichment_data, sc.record_type
    FROM results r JOIN jobs j ON j.id = r.job_id AND j.user_id = r.user_id AND j.status = 'done'
    JOIN scraper_configs sc ON sc.id = j.scraper_config_id AND sc.user_id = j.user_id
    WHERE lower(btrim(sc.county)) = 'clark' AND upper(btrim(sc.state)) = 'WA'
      AND r.is_duplicate = false AND r.privacy_suppressed_at IS NULL
      AND r.mailing_address IS NOT NULL AND r.parcel_id IS NOT NULL
      AND (CASE WHEN strpos(r.enrichment_data::text, '"{DELIVERY_EXCLUDED_KEY}"') = 0 THEN false
                WHEN pg_input_is_valid(r.enrichment_data::text, 'jsonb') THEN (
            r.enrichment_data->>'{POLICY_KEY}' = '{POLICY_CLARK_STRICT}'
        AND r.enrichment_data->>'{DELIVERY_EXCLUDED_KEY}' IN ('{NOT_QUALIFIED}', '{NO_ADDRESS}')
        AND (CASE WHEN r.enrichment_data->>'{_ATTEMPTS_KEY}' ~ '^[0-9]$'
                  THEN CAST(r.enrichment_data->>'{_ATTEMPTS_KEY}' AS int) ELSE 0 END) < {_MAX_ATTEMPTS}
        AND ({_EV} IS NULL
             OR COALESCE({_EV}->>'party_fp', '')
                <> COALESCE(encode(sha256(convert_to(r.party_name, 'UTF8')), 'hex'), '')
             OR ({_EV}->>'match' = 'verified'
                 AND COALESCE({_EV}->>'observed_at', '') COLLATE "C" <= :since)))
           ELSE false END)
    ORDER BY COALESCE(r.enrichment_data->>'{_LAST_AT_KEY}', ''), r.created_at, r.id
    LIMIT {_RECHECK_PARCELS}
""")  # noqa: S608 -- splices only module constants; every value is bound
_WRITE_SQL = text(f"""
    UPDATE results SET enrichment_data = (enrichment_data::jsonb || CAST(:patch AS jsonb))::json
    WHERE id = CAST(:rid AS uuid) AND user_id = CAST(:uid AS uuid)
      AND parcel_id = :pid AND party_name IS NOT DISTINCT FROM :party
      AND privacy_suppressed_at IS NULL
      AND enrichment_data->>'{POLICY_KEY}' = '{POLICY_CLARK_STRICT}'
      AND jsonb_typeof(enrichment_data::jsonb) = 'object'
""")  # noqa: S608 -- splices only module constants; every value is bound


def recheck_waiting() -> int:
    """Ask the county again for held rows that have an address but no usable verdict; how many
    rows got one. Runs inside the mailing recovery tick, under its single-flight lock, and
    through the same paced reader. Spends an attempt only when the county was asked."""
    from src.db.session import system_sync_session
    from src.scrapers.enrichment.county_gis import has_mailing_source
    from src.scrapers.enrichment.snohomish_assessor_roll import SOURCE_UNAVAILABLE

    if not (settings.CLARK_STRICT_LATE_DELIVERY_ENABLED and settings.GIS_ENRICHMENT_ENABLED
            and has_mailing_source("clark", "WA")):
        return 0
    with system_sync_session() as db:
        rows = db.execute(_WAITING_SQL, {"since": fresh_since()}).all()
        db.rollback()                            # no transaction is open while the county answers
    if not rows:
        return 0
    from src.scrapers.enrichment import clark_pic

    answers = clark_pic.resolve_mailing(list(dict.fromkeys(r.parcel_id for r in rows)))
    judged, now = 0, datetime.now(UTC)
    with system_sync_session() as db:
        for row in rows:
            answer = answers.get(row.parcel_id)
            if answer is None or answer.outcome == SOURCE_UNAVAILABLE:
                continue                         # never asked
            ed = row.enrichment_data if isinstance(row.enrichment_data, dict) else {}
            verdict = judge(party_name=row.party_name, parcel_id=row.parcel_id,
                            record_type=row.record_type, enrichment_data=ed,
                            owner=answer.owner_of_record, now=now)
            attempts = ed.get(_ATTEMPTS_KEY)
            patch = {**verdict, _LAST_AT_KEY: now.isoformat(timespec="seconds"),
                     _ATTEMPTS_KEY: 0 if verdict else (attempts if isinstance(attempts, int) else 0) + 1}
            written = db.execute(_WRITE_SQL, {
                "rid": row.id, "uid": row.user_id, "pid": row.parcel_id, "party": row.party_name,
                "patch": json.dumps(patch)}).rowcount
            judged += written if verdict else 0
        db.commit()
    _logger.info("Clark owner recheck: %d of %d waiting row(s) judged", judged, len(rows))
    return judged
