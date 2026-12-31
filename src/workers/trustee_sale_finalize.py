"""Trustee Sale finalizer — populate Result auction columns DIRECTLY from source.

Unlike ``pre_foreclosure`` (``nts_matcher_task``, fuzzy parcel/address match), a
``trustee_sale`` lead IS a specific ``nts_notices`` row: the scraper stamped that
row's id + auction fields into ``enrichment_data["nts_source"]``. This writes
``results.auction_date`` / ``default_amount`` / ``nts_notice_id`` + the
``enrichment_data["nts"]`` blob (the SAME shape ``pre_foreclosure`` produces, so
exports/UI are byte-identical), keyed on that known id — no matching, no ambiguity.

FAIL-CLOSED (Codex High): if any of the job's ``trustee_sale`` results ends without
``auction_date`` + ``nts_notice_id``, raise ``TrusteeSaleFinalizeError``. The scraper
only emits notices with ``auction_date >= today``, so a NULL here means the pipeline
broke — never deliver an Auction Lead with blank auction/default/trustee data (the
exact bug this feature exists to prevent). The worker runs this BEFORE billing, so a
raise fails the job without charging the user.
"""
from __future__ import annotations

import json
from collections import defaultdict
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import text as _sa_text

from src.config.constants import NTS_SOURCES_WITHOUT_AMOUNT
from src.utils.logger import setup_logger
from src.workers.tasks_helpers.dedup import (
    _GROUP_COLUMNS,
    _apply_survivor_merge,
    _merged_survivor_fields,
    _repoint_claim_anchor,
    auction_survivor_sort_key,
)

_logger = setup_logger("workers.trustee_sale_finalize")


class TrusteeSaleFinalizeError(RuntimeError):
    """A trustee_sale job could not be fully populated with auction data."""


# A blank amount worth an alert: one from a source that does publish amounts.
_UNEXPECTED_NULL = "COALESCE(enrichment_data->'nts'->>'source', '') <> ALL(:no_amount)"


def _nts_update_params(row_id: Any, src: dict) -> dict:
    """Build the UPDATE params for one result from its ``nts_source`` blob.

    Pure (no DB) so the fail-closed contract is unit-testable. Raises
    ``TrusteeSaleFinalizeError`` if ``notice_id`` is missing — the one field the
    scraper always sets and the finalizer cannot proceed without.
    """
    notice_id = src.get("notice_id")
    if not notice_id:
        raise TrusteeSaleFinalizeError(
            f"result {row_id} has no enrichment_data['nts_source']['notice_id'] — "
            "trustee_sale scraper contract broken (cannot populate auction data)"
        )
    # Same blob shape nts_matcher_task._write_match writes, so export/UI read
    # enrichment_data['nts'] identically. confidence=1.0: exact source row, not fuzzy.
    nts_blob = {
        "ts_number": src.get("ts_number"),
        "trustee": src.get("trustee"),
        "beneficiary": src.get("beneficiary"),
        "auction_time": src.get("auction_time"),
        "auction_location": src.get("auction_location"),
        "source": src.get("source"),
        "source_url": src.get("source_url"),
        "matched_at": datetime.now(UTC).isoformat(),
        "confidence": 1.0,
        # Snapshots frozen before migration 128 carry none: unknown, never principal.
        "amount_basis": src.get("amount_basis"),
    }
    return {
        "auction_date": src.get("auction_date"),
        "default_amount": src.get("default_amount"),
        "notice_id": notice_id,
        "nts": json.dumps(nts_blob),
        "rid": row_id,
    }


def _sibling_duplicate_ids(rows: list[dict]) -> list:
    """Ids to mark duplicate so each ``dedup_hash`` keeps ONE (soonest-auction) row.

    Thin view over _sibling_groups, kept because the ids alone are what the
    is_duplicate write needs and what the unit tests assert on.
    """
    return [
        loser.get("id")
        for _survivor, losers in _sibling_groups(rows)
        for loser in losers
    ]


def _sibling_groups(rows: list[dict]) -> list:
    """``(survivor, losers)`` per ``dedup_hash``, survivor = soonest auction.

    Groups by ``dedup_hash`` — the app-wide billing key (parcel|address) — because the
    product decision (2026-07-03) is that Auction Leads dedups EXACTLY like every other
    list, no more aggressively. The shared cross-job scan enforces one-per-hash ACROSS
    jobs but leaves same-JOB rows sharing a hash all is_duplicate=false, so this
    collapses them. Pure (no DB) so the rule is unit-testable. Each row is a dict with
    ``id`` / ``dedup_hash`` / ``auction_date``.
    """
    groups: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        groups[row.get("dedup_hash")].append(row)
    collapsed: list = []
    for grp in groups.values():
        if len(grp) <= 1:
            continue
        # Keep the most-urgent (soonest auction_date; None sorts last), stable by id.
        # The key lives in dedup.py so the post-enrichment reconciliation re-ranks
        # these groups by THIS rule and not by the actionability one (Codex).
        ordered = sorted(grp, key=auction_survivor_sort_key)
        collapsed.append((ordered[0], ordered[1:]))
    return collapsed


def finalize_trustee_sale_job(db, job_id: str, user_id: Any) -> int:
    """Populate auction columns on every trustee_sale Result of ``job_id``.

    Returns the number of same-parcel siblings NEWLY collapsed to duplicates (marked
    same_run in the DB, where billing and the run-count breakdown count them). Raises
    ``TrusteeSaleFinalizeError`` if a result is missing its ``nts_source`` contract, or
    if any result still lacks ``auction_date`` / ``nts_notice_id`` after the pass
    (fail-closed). Does NOT commit — the caller's transaction owns the write (committed
    with billing).
    """
    from src.workers.nts_matcher_task import take_nts_cancel_lock_shared

    take_nts_cancel_lock_shared(db)  # a concurrent Benton cancellation lands first or waits
    rows = db.execute(
        _sa_text(
            "SELECT id, enrichment_data FROM results "
            "WHERE job_id = :jid AND user_id = CAST(:uid AS uuid)"
        ),
        {"jid": job_id, "uid": str(user_id)},
    ).fetchall()

    populated = 0
    for row in rows:
        enrichment = row.enrichment_data or {}
        if isinstance(enrichment, str):  # JSON column may deserialize as text
            enrichment = json.loads(enrichment)
        src = (enrichment or {}).get("nts_source") or {}
        params = _nts_update_params(row.id, src)
        res = db.execute(
            _sa_text(
                """
                UPDATE results SET
                    auction_date = :auction_date,
                    default_amount = :default_amount,
                    nts_match_confidence = 1.0,
                    nts_notice_id = :notice_id,
                    enrichment_data = COALESCE(enrichment_data, '{}'::json)::jsonb
                                      || jsonb_build_object('nts', CAST(:nts AS jsonb))
                WHERE id = :rid
                  -- Never from a notice a privacy rule withholds (migration 132), nor
                  -- one a recorded Discontinuance cancelled (migration 156): a retry
                  -- must not restore a cancelled sale from the snapshot.
                  AND NOT EXISTS (SELECT 1 FROM nts_notices n
                                  WHERE n.id = CAST(:notice_id AS uuid)
                                    AND (n.privacy_suppression_id IS NOT NULL
                                         OR n.cancelled_at IS NOT NULL))
                """
            ),
            params,
        )
        populated += res.rowcount or 0

    # Collapse same-dedup_hash siblings to ONE billed lead. The scraper gives each
    # notice a distinct insert fingerprint so both SURVIVE insert (never silently drop
    # a real auction), but the shared cross-job dedup scan leaves same-JOB rows sharing
    # a dedup_hash all is_duplicate=false (it only records the hash was claimed once),
    # so without this BOTH would bill. dedup_hash IS the app-wide billing key
    # (parcel|address) — trustee_sale dedups EXACTLY like every other list, no more
    # aggressively (product decision 2026-07-03); cross-job dedup is already handled by
    # the shared delivered_records claim on the same key. Only rows still
    # is_duplicate=false are candidates, so the count is NET-NEW. Runs before billing.
    sib_rows = db.execute(
        _sa_text(
            f"SELECT {_GROUP_COLUMNS} FROM results "
            "WHERE job_id = :jid AND user_id = CAST(:uid AS uuid) "
            "AND dedup_hash IS NOT NULL AND is_duplicate = false"
        ),
        {"jid": job_id, "uid": str(user_id)},
    ).fetchall()
    sib_groups = _sibling_groups([dict(r._mapping) for r in sib_rows])
    dup_ids = [loser.get("id") for _s, losers in sib_groups for loser in losers]
    collapsed = len(dup_ids)
    if dup_ids:
        # duplicate_reason='same_run' (migration 089): these rows were NEVER
        # delivered before — they are two notices on one property inside THIS
        # run, collapsed so the property bills once. The cross-job dedup above
        # left them is_duplicate=false, so nothing here is a prior delivery.
        # Without the distinction the results page told the user they had
        # "already received" leads it was showing them for the first time.
        # duplicate_source_job_id is this job: the collapse is self-inflicted,
        # and pointing at the run the user is already looking at is the honest
        # answer.
        db.execute(
            _sa_text(
                "UPDATE results SET is_duplicate = true, "
                "  duplicate_reason = 'same_run', "
                "  duplicate_source_job_id = :jid, "
                "  duplicate_source_at = NULL "
                "WHERE id = ANY(CAST(:ids AS uuid[])) "
                "  AND user_id = CAST(:uid AS uuid)"
            ),
            {"ids": [str(i) for i in dup_ids], "jid": job_id, "uid": str(user_id)},
        )
        # Carry the losers' source-only facts onto the survivor, and point the
        # dedup claim at the row that actually survived. The claim's
        # first_result_id comes from whichever row PostgreSQL reached first in
        # the cross-job batched upsert, which has nothing to do with the
        # soonest-auction rule above — so without this the claim can name a row
        # this collapse just flagged is_duplicate, and
        # _reuse_enrichment_for_duplicates would then copy enrichment FROM a
        # suppressed row (Codex).
        for survivor, losers in sib_groups:
            _apply_survivor_merge(
                db,
                user_id,
                survivor.get("id"),
                _merged_survivor_fields(survivor, [survivor] + losers, "trustee_sale"),
            )
            _repoint_claim_anchor(
                db,
                user_id,
                survivor.get("dedup_hash"),
                survivor.get("id"),
                [loser.get("id") for loser in losers],
            )

    # Fail-closed verification: no trustee_sale result may reach delivery without the
    # two load-bearing fields — auction_date (the urgency signal + freshness gate) and
    # nts_notice_id (the source identity). These are exactly the fields is_valid_nts
    # gates on, so this contract matches the codebase's own definition of a usable NTS
    # notice. default_amount (principal_owing) and trustee are DELIBERATELY excluded:
    # both are nullable in nts_notices and optional throughout the NTS system (the
    # crawler and _write_match accept null principal_owing; the UI/CSV render "—"), so
    # a parser that couldn't extract an amount must not drop a real upcoming auction or
    # fail the whole job. Requiring them here would contradict is_valid_nts and diverge
    # from pre_foreclosure. (Codex flagged the gap; kept optional by is_valid_nts.)
    missing = db.execute(
        _sa_text(
            "SELECT count(*) FROM results "
            "WHERE job_id = :jid AND user_id = CAST(:uid AS uuid) "
            "AND (auction_date IS NULL OR nts_notice_id IS NULL)"
        ),
        {"jid": job_id, "uid": str(user_id)},
    ).scalar() or 0
    if missing:
        raise TrusteeSaleFinalizeError(
            f"{missing} trustee_sale result(s) still missing auction_date/nts_notice_id "
            f"after finalize (job {job_id}) — refusing to deliver blank Auction Leads"
        )

    # Observability for the OPTIONAL field (2026-09-02): a NULL default_amount is a
    # valid source outcome, but an amount-PARSER regression looks exactly the same and
    # shipped silently for weeks. Warn + ops-alert (per-county cooldown in
    # send_ops_alert) on ANY null amount in the job — never raise (Codex).
    null_amounts = db.execute(
        _sa_text(
            "SELECT id, nts_notice_id FROM results "
            "WHERE job_id = :jid AND user_id = CAST(:uid AS uuid) "
            f"AND is_duplicate = false AND default_amount IS NULL AND {_UNEXPECTED_NULL} "
            "ORDER BY created_at LIMIT 5"
        ),
        {"jid": job_id, "uid": str(user_id), "no_amount": sorted(NTS_SOURCES_WITHOUT_AMOUNT)},
    ).fetchall()
    if null_amounts:
        total_null = db.execute(
            _sa_text(
                "SELECT count(*) FROM results WHERE job_id = :jid "
                "AND user_id = CAST(:uid AS uuid) AND is_duplicate = false "
                f"AND default_amount IS NULL AND {_UNEXPECTED_NULL}"
            ),
            {"jid": job_id, "uid": str(user_id), "no_amount": sorted(NTS_SOURCES_WITHOUT_AMOUNT)},
        ).scalar() or 0
        scope = db.execute(
            _sa_text(
                "SELECT sc.county, sc.state FROM jobs j "
                "JOIN scraper_configs sc ON sc.id = j.scraper_config_id WHERE j.id = :jid"
            ),
            {"jid": job_id},
        ).fetchone()
        county = f"{scope.county}/{scope.state}" if scope else "?"
        subject, body = null_amount_alert(
            job_id, county, total_null, len(rows),
            [str(r.nts_notice_id) for r in null_amounts],
        )
        _logger.warning("%s — %s", subject, body)
        from src.workers.ops_alerts import send_ops_alert
        send_ops_alert("trustee_sale_null_amount", county, subject, body)

    _logger.info(
        "Job %s: trustee_sale finalize populated %d leads, collapsed %d same-parcel siblings",
        job_id, populated, collapsed,
    )
    return collapsed


def null_amount_alert(
    job_id: str, county: str, null_count: int, total: int, notice_ids: list[str],
) -> tuple[str, str]:
    """(subject, body) for the null-amount warning. Pure so the wording is testable.

    Carries what an operator needs to tell a legitimate source omission from a
    parser gap: county, job, counts, and the source notice ids to re-check.
    """
    subject = f"Auction leads without Principal Owing: {null_count}/{total} ({county})"
    body = (
        f"Job {job_id} ({county}) delivered {null_count} of {total} trustee_sale lead(s) "
        f"with no default_amount. This is allowed (the notice may state no sum owing) "
        f"but it is also the signature of a section-IV parser gap, so check the source "
        f"notices for these nts_notices ids: {', '.join(notice_ids) or 'n/a'}. "
        f"If the source states an amount, fix the parser and run "
        f"scripts/repair_trustee_sale_from_notices.py."
    )
    return subject, body
