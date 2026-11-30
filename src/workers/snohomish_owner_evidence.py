"""Shadow owner-of-record evidence for Snohomish leads (Phase 2a, no billing effect).

Strict qualification needs a VERIFIED owner: the lead's party (a notice grantor, a
treasurer taxpayer) must be the Assessor's Owner of record for the lead's own parcel.
This records that evidence on each row of a finished Snohomish job, per row and
independently of mailing (mailing enrichment only visits rows missing an address).
Nothing reads it to hold, bill, deliver or export; it exists to measure the match yield
before the policy is switched on. It runs as its own Celery task, off the delivery path,
so it can never delay or fail a customer's run (Codex 2026-11-28).

Stored under ``enrichment_data.owner_evidence`` (stripped from every API response,
src/api/schemas.py INTERNAL_ENRICHMENT_KEYS):
    source     "snohomish_owner_roll"
    revision   the roll revision that answered (dates the evidence)
    pin        the 14-digit parcel the evidence is about
    match      verified | review | mismatch | absent | unavailable | no_parcel
    checked_at ISO timestamp
No name is stored or logged: the owner index holds keyed hashes only, and the lead's own
party is hashed with the same key just for the comparison.
"""
from __future__ import annotations

import json
from datetime import UTC, datetime

from sqlalchemy import text

from src.api.lead_qualification import (
    EVIDENCE_KEY,
    EVIDENCE_SOURCE,
    party_fingerprint,
    snohomish_pin,
)
from src.utils.logger import setup_logger
from src.utils.owner_name_match import match_parties, parse_parties

_logger = setup_logger("worker.snohomish_owner_evidence")

COUNTY = "snohomish"
RECORD_TYPES = frozenset({"pre_foreclosure", "trustee_sale", "tax_delinquent"})
SOURCE = EVIDENCE_SOURCE
ABSENT = "absent"
UNAVAILABLE = "unavailable"
NO_PARCEL = "no_parcel"

# One statement for the whole job. A row is written only if its parcel and party are still
# the ones the evidence was computed from, and only if enrichment_data is an object or
# null (anything else is left alone rather than rebuilt and lost).
_WRITE_SQL = text("""
    UPDATE results r SET enrichment_data = (
        (CASE WHEN jsonb_typeof(r.enrichment_data::jsonb) = 'object'
              THEN r.enrichment_data::jsonb ELSE '{}'::jsonb END)
        || jsonb_build_object(:key, e.evidence))::json
    FROM jsonb_to_recordset(CAST(:rows AS jsonb))
         AS e(id uuid, parcel_id text, party_name text, evidence jsonb)
    WHERE r.id = e.id AND r.job_id = CAST(:job_id AS uuid)
      AND r.user_id = CAST(:user_id AS uuid)
      AND coalesce(r.parcel_id, '') = e.parcel_id
      AND coalesce(r.party_name, '') = e.party_name
      AND (r.enrichment_data IS NULL
           OR jsonb_typeof(r.enrichment_data::jsonb) IN ('object', 'null'))
""")


def applies(county: str | None, record_type: str | None) -> bool:
    return (county or "").strip().lower() == COUNTY and record_type in RECORD_TYPES


def record_owner_evidence(db, job_id: str, user_id: str, *, published_only: bool = False
                          ) -> dict[str, int]:
    """Write owner evidence on every row of ``job_id`` owned by ``user_id``; return counts
    per match outcome. Filtered by user_id as well as RLS (belt and suspenders). The caller
    commits.

    ``published_only`` is the run path (strict qualification, before the hold step): it
    reads only the already published owner index within its time budget and never
    downloads or builds (snohomish_owner_roll.resolve_owners_published). The backfill
    task after DONE may build. Each record names the parcel (``pin``, the policy's own
    normalisation) and the exact party (``party_fp``) it was computed for, so evidence
    for another parcel or a later-renamed party never counts."""
    from src.scrapers.enrichment import snohomish_owner_roll as owners

    resolve = owners.resolve_owners_published if published_only else owners.resolve_owners

    rows = db.execute(
        text("SELECT id::text, parcel_id, party_name FROM results "
             "WHERE job_id = :j AND user_id = :u"),
        {"j": job_id, "u": user_id},
    ).all()
    if not rows:
        return {}
    pins = {r[0]: snohomish_pin(r[1]) for r in rows}
    answers = resolve(sorted({p for p in pins.values() if p}))
    h = owners.hasher()
    now = datetime.now(UTC).isoformat()
    counts: dict[str, int] = {}
    payload = []
    for row_id, parcel_id, party in rows:
        pin = pins[row_id]
        answer = answers.get(pin) if pin else None
        if pin is None:
            match, revision = NO_PARCEL, None
        elif answer is None or answer.outcome == owners.SOURCE_UNAVAILABLE:
            match, revision = UNAVAILABLE, getattr(answer, "revision", None)
        elif answer.outcome != owners.FOUND:
            match, revision = ABSENT, answer.revision
        else:
            lead = parse_parties(party, surname_first=False, hasher=h)
            match, revision = match_parties(lead, list(answer.parties)), answer.revision
        payload.append({
            "id": row_id, "parcel_id": parcel_id or "", "party_name": party or "",
            "evidence": {"source": SOURCE, "revision": revision, "pin": pin,
                         "party_fp": party_fingerprint(party), "match": match,
                         "checked_at": now},
        })
        counts[match] = counts.get(match, 0) + 1
    db.execute(_WRITE_SQL, {"key": EVIDENCE_KEY, "rows": json.dumps(payload),
                            "job_id": job_id, "user_id": user_id})
    _logger.info("Snohomish owner evidence for job %s: %s", job_id, counts)
    return counts


def record_owner_evidence_for_user(job_id: str, user_id: str) -> dict[str, int]:
    """The task body: the job's own tenant session, so RLS scopes every read and write."""
    from src.db.session import rls_sync_session

    with rls_sync_session(user_id) as db:
        counts = record_owner_evidence(db, job_id, user_id)
        db.commit()
    return counts


try:  # pragma: no cover -- registration only
    from src.workers import app

    @app.task(name="src.workers.snohomish_owner_evidence.record_owner_evidence_task",
              ignore_result=True, soft_time_limit=300, time_limit=360)
    def record_owner_evidence_task(job_id: str, user_id: str) -> None:
        """Shadow evidence for one finished job. Failure is logged, never retried into
        the customer's run."""
        try:
            record_owner_evidence_for_user(job_id, user_id)
        except Exception as exc:  # noqa: BLE001 -- shadow evidence never surfaces
            _logger.warning("Snohomish owner evidence failed for job %s: %s",
                            job_id, type(exc).__name__)
except Exception as exc:  # pragma: no cover -- import-time safety only
    _logger.error("Owner evidence task NOT registered: %s", str(exc)[:120], exc_info=exc)
