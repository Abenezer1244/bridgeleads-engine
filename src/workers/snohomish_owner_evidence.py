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
      -- The backfill after DONE never rewrites a row under snohomish_v1: its evidence is
      -- what the run qualified and billed on, and claim transfer reads it (Codex 2b-ii).
      AND NOT (CAST(:skip_policy AS boolean)
               AND COALESCE(r.enrichment_data->>CAST(:policy_key AS text), '')
                   = CAST(:policy AS text))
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
    from src.api.lead_qualification import POLICY_KEY, POLICY_SNOHOMISH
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
                            "job_id": job_id, "user_id": user_id,
                            "skip_policy": not published_only, "policy_key": POLICY_KEY,
                            "policy": POLICY_SNOHOMISH})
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


# ─── strict qualification on the run path (phase 2b) ─────────────────────────

# Rows of this run the insert did not stamp (an earlier attempt inserted them with the
# switch in the other position). Adds stamps only, never removes one: a run with any
# stamped row is wholly under the policy, whatever the switch says now. The record type
# is the config's, for every row.
_REPAIR_STAMPS_SQL = text("""
    UPDATE results SET enrichment_data = (
        (CASE WHEN jsonb_typeof(enrichment_data::jsonb) = 'object'
              THEN enrichment_data::jsonb ELSE '{}'::jsonb END)
        || jsonb_build_object(CAST(:policy_key AS text), CAST(:policy AS text),
                              CAST(:rt_key AS text), CAST(:rt AS text)))::json
    WHERE job_id = CAST(:job_id AS uuid) AND user_id = CAST(:user_id AS uuid)
      AND (enrichment_data IS NULL
           OR jsonb_typeof(enrichment_data::jsonb) IN ('object', 'null'))
      AND COALESCE(enrichment_data->>CAST(:policy_key AS text), '') = ''
""")
# Any row of the run not stamped snohomish_v1 for the config's record type: enrichment that
# is not a JSON object, or another policy. Such a row would be judged by no policy at all.
_UNSTAMPED_SQL = text("""
    SELECT EXISTS (SELECT 1 FROM results
                   WHERE job_id = CAST(:job_id AS uuid) AND user_id = CAST(:user_id AS uuid)
                     AND (COALESCE(enrichment_data->>CAST(:policy_key AS text), '')
                              <> CAST(:policy AS text)
                          OR (enrichment_data->>CAST(:rt_key AS text))
                              IS DISTINCT FROM CAST(:rt AS text)))
""")
# A no_address hold an earlier attempt of the run made under the legacy rule (switch off):
# under snohomish_v1 the qualification hold decides every row, no-address ones included,
# so the stale mark goes and the hold step recomputes it (Codex 2b-ii).
_CLEAR_LEGACY_NO_ADDRESS_SQL = text("""
    UPDATE results SET enrichment_data =
        (enrichment_data::jsonb - CAST(:excluded_key AS text))::json
    WHERE job_id = CAST(:job_id AS uuid) AND user_id = CAST(:user_id AS uuid)
      AND jsonb_typeof(enrichment_data::jsonb) = 'object'
      AND enrichment_data->>CAST(:policy_key AS text) = CAST(:policy AS text)
      AND enrichment_data->>CAST(:excluded_key AS text) = CAST(:no_address AS text)
""")
_STAMPED_SQL = text("""
    SELECT EXISTS (SELECT 1 FROM results
                   WHERE job_id = CAST(:job_id AS uuid) AND user_id = CAST(:user_id AS uuid)
                     AND enrichment_data->>CAST(:policy_key AS text) = CAST(:policy AS text))
""")


def prepare_run(db, job_id: str, user_id: str, *, county: str | None,
                record_type: str | None, enabled: bool) -> bool:
    """Get a Snohomish run ready for its qualification hold; True when it is under
    snohomish_v1 (some row of it is stamped). Runs before the claim transfer, which reads
    actionability, so that step and the hold both see current owner evidence (Codex).

    The run is under the policy when the switch is on, or when an earlier attempt already
    stamped any row of it (all-or-nothing: a mixed run would leave its unstamped rows
    outside both this hold and the no-address hold). Then every row is stamped; a row that
    cannot be (enrichment not a JSON object, another policy) raises, and the caller fails
    the attempt unbilled. A legacy no_address hold from an earlier attempt is cleared, so
    the qualification hold decides it afresh. Then writes owner evidence for every row from the PUBLISHED owner
    index only (never a download or build on the customer's run). Does not commit."""
    params = _params(job_id, user_id, record_type)
    stamped = run_is_stamped(db, job_id, user_id)
    if not (stamped or (enabled and applies(county, record_type))):
        return False
    if applies(county, record_type):
        db.execute(_REPAIR_STAMPS_SQL, params)
    if db.execute(_UNSTAMPED_SQL, params).scalar():
        raise RuntimeError("a row of this Snohomish run cannot carry snohomish_v1")
    from src.api.lead_actionability import DELIVERY_EXCLUDED_KEY, NO_ADDRESS

    db.execute(_CLEAR_LEGACY_NO_ADDRESS_SQL,
               {**params, "excluded_key": DELIVERY_EXCLUDED_KEY, "no_address": NO_ADDRESS})
    record_owner_evidence(db, job_id, str(user_id), published_only=True)
    return True


def _params(job_id: str, user_id, record_type: str | None) -> dict:
    from src.api.lead_qualification import POLICY_KEY, POLICY_RECORD_TYPE_KEY, POLICY_SNOHOMISH

    return {"job_id": job_id, "user_id": str(user_id), "policy_key": POLICY_KEY,
            "policy": POLICY_SNOHOMISH, "rt_key": POLICY_RECORD_TYPE_KEY, "rt": record_type}


def run_is_stamped(db, job_id: str, user_id) -> bool:
    """True when any row of the run carries snohomish_v1."""
    return bool(db.execute(_STAMPED_SQL, _params(job_id, user_id, None)).scalar())
