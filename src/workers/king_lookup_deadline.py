"""Ends King owner, property and mailing lookups that were never answered.

The recovery sweeps give a lookup up after five ANSWERS, and charge nothing for a parcel
they never reached: a source outage, a full queue or a parcel no sweep can ask about left a
lead "still looking" forever. After DEADLINE_DAYS of waiting it is settled as ``gave_up``,
the outcome the sweeps already use, so the lead reads as missing rather than pending.

The clock starts at the first tick that sees the lead waiting, never at the run's date: a
backlog older than this rule still gets the full wait. No county request, no name or
address written, nothing delivered or billed.
"""
from __future__ import annotations

from sqlalchemy import text

from src.api.lead_actionability import DELIVERY_EXCLUDED_KEY, NO_ADDRESS, NOT_QUALIFIED
from src.api.lead_qualification import (
    EVIDENCE_KEY,
    POLICY_CODE_VIOLATION,
    POLICY_KEY,
    POLICY_KING_STRICT,
)
from src.utils.logger import setup_logger
from src.workers import cv_owner_recovery

_logger = setup_logger("worker.king_lookup_deadline")

# The owner sweep asks about 2,400 parcels a day, so 30 days covers a backlog of ~72,000.
DEADLINE_DAYS = 30
SINCE_KEY = "king_lookup_waiting_since"
_BATCH_ROWS = 5000

_NO_NAME = "(r.party_name IS NULL OR btrim(r.party_name) = '')"
_E = "r.enrichment_data::jsonb"

# kind -> (still waiting, what a settled row says). Keys and outcomes are each sweep's own.
_KINDS: dict[str, tuple[str, str]] = {
    "mailing": (
        f"r.mailing_address IS NULL AND {_E}->>'mailing_lookup_deferred' = 'true'",
        '{"mailing_lookup_deferred": false, "mailing_recovery_outcome": "gave_up"}'),
    "property": (
        f"coalesce(btrim(r.property_address), '') IN ('', '(enrichment unavailable)') "
        f"AND {_E}->>'property_lookup_deferred' = 'true'",
        '{"property_lookup_deferred": false, "property_lookup_outcome": "gave_up"}'),
    "tax_owner": (
        f"sc.record_type = 'tax_delinquent' AND {_NO_NAME} "
        f"AND coalesce({_E}->>'owner_lookup_outcome', '') <> 'not_on_record' "
        f"AND coalesce({_E}->>'owner_recovery_outcome', '') NOT IN "
        "('found', 'not_on_record', 'parcel_mismatch', 'gave_up', 'privacy_withheld')",
        '{"owner_lookup_deferred": false, "owner_recovery_outcome": "gave_up"}'),
    "case_owner": (
        f"sc.record_type = 'code_violation' AND {cv_owner_recovery._ELIGIBLE_ROW}",
        '{"cv_owner_recovery_outcome": "gave_up"}'),
    # A case located by its address: its mailing came from the county file or not at all.
    # shortcut: the mailing sweep asks only about printed parcels, so this is never asked
    # again; teach that sweep the located PIN if these leads turn out to matter.
    "case_mailing": (
        f"{_E}->>'{POLICY_KEY}' = '{POLICY_CODE_VIOLATION}' AND r.mailing_address IS NULL "
        f"AND coalesce({_E}->>'mailing_lookup_deferred', '') <> 'true' "
        f"AND {_E}->>'mailing_recovery_outcome' IS NULL",
        '{"mailing_recovery_outcome": "gave_up"}'),
    # Held for an owner check no sweep makes yet; a county answer stored later still counts.
    "owner_check": (
        f"{_E}->>'{POLICY_KEY}' = '{POLICY_KING_STRICT}' "
        f"AND {_E}->>'{DELIVERY_EXCLUDED_KEY}' IN ('{NOT_QUALIFIED}', '{NO_ADDRESS}') "
        f"AND {_E}->'{EVIDENCE_KEY}'->>'match' = 'pending' "
        f"AND coalesce({_E}->>'owner_recovery_outcome', '') <> 'gave_up'",
        '{"owner_recovery_outcome": "gave_up"}'),
}

# One pass per kind: start the clock on a row that has none, settle one whose time is up.
# A document jsonb would refuse reads as not waiting (CASE fixes the order).
_SQL = """
WITH due AS (
    SELECT r.id FROM results r
    JOIN jobs j ON j.id = r.job_id
    JOIN scraper_configs sc ON sc.id = j.scraper_config_id
    WHERE j.status = 'done' AND lower(sc.county) = 'king' AND upper(sc.state) = 'WA'
      AND r.privacy_suppressed_at IS NULL
      AND CASE WHEN pg_input_is_valid(r.enrichment_data::text, 'jsonb')
                AND json_typeof(r.enrichment_data) = 'object'
               THEN ({waiting})
                AND (NOT (r.enrichment_data::jsonb ? :since)
                     OR (r.enrichment_data::jsonb->>:since)::timestamptz
                        < now() - make_interval(days => :days))
               ELSE false END
    ORDER BY r.id LIMIT :batch
    FOR UPDATE OF r SKIP LOCKED
)
UPDATE results r SET enrichment_data = (CASE WHEN r.enrichment_data::jsonb ? :since
        THEN r.enrichment_data::jsonb || CAST(:settled AS jsonb)
        ELSE r.enrichment_data::jsonb || jsonb_build_object(CAST(:since AS text), now()) END)::json
FROM due WHERE r.id = due.id
RETURNING (r.enrichment_data::jsonb @> CAST(:settled AS jsonb)) AS settled
"""


def settle_overdue_lookups() -> dict[str, int]:
    """One bounded pass. How many lookups of each kind reached their final state."""
    from src.db.session import system_sync_session

    stats: dict[str, int] = {}
    with system_sync_session() as db:
        for kind, (waiting, settled) in _KINDS.items():
            params = {"since": SINCE_KEY, "days": DEADLINE_DAYS, "settled": settled, "batch": _BATCH_ROWS}
            if ":max_attempts" in waiting:
                params["max_attempts"] = cv_owner_recovery._MAX_ATTEMPTS
            rows = db.execute(text(_SQL.format(waiting=waiting)), params).all()
            db.commit()
            stats[kind] = sum(1 for r in rows if r.settled)
    if any(stats.values()):
        _logger.warning("King lookups ended without an answer after %d days: %s", DEADLINE_DAYS, stats)
    return stats


try:  # pragma: no cover -- registration only
    from src.workers import app

    @app.task(name="src.workers.king_lookup_deadline.settle_overdue_king_lookups")
    def settle_overdue_king_lookups() -> dict:
        """Beat entry point: see settle_overdue_lookups."""
        return settle_overdue_lookups()
except Exception as exc:  # pragma: no cover -- import-time safety only
    _logger.error("King lookup deadline task NOT registered: %s", str(exc)[:120])
