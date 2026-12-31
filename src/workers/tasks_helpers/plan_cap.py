"""Which of a job's leads the plan quota delivers, and which it marks over quota.

Lives outside tasks.py so the tests run the statement the job runs, not a copy.
"""

import json

from sqlalchemy import text as sa_text

from src.api.lead_actionability import (
    DELIVERY_EXCLUDED_KEY,
    NO_ADDRESS,
    NOT_QUALIFIED,
    OVER_QUOTA,
    address_actionable_sql,
    deliverable_before_cap_sql,
)
from src.api.lead_qualification import (
    FOUR_FIELD_POLICIES,
    HOLD_KEY,
    POLICIES,
    POLICY_BENTON_STRICT,
    POLICY_CLARK_STRICT,
    POLICY_COWLITZ_STRICT,
    POLICY_KEY,
    POLICY_KING_STRICT,
    POLICY_KING_TAX_OWNER,
    hold_record,
    qualified_sql,
)
from src.scrapers.king_cv_sources import settled_sql
from src.workers.tasks_helpers import claim_scope

# Every record type without its own order below ranks by who and when, which also keeps
# an estate's records together.
_DEFAULT_RANK_ORDER = "party_name, date_recorded, id"

# Tax delinquent: the largest balance first (owner decision 2026-09-14), the older
# delinquency on a tie, then a stable key. The default order was wrong for tax
# twice over: a tax lead has no date, and a King tax lead's owner name comes from
# a slow per-parcel lookup that reaches a few hundred parcels, so the delivered set
# was "whichever rows happened to get a name" followed by random UUID order.
# Every column here is fixed at scrape time, so the ranking cannot move while
# enrichment runs or between a job and its watchdog re-run.
_TAX_RANK_ORDER = (
    "delinquent_amount DESC NULLS LAST, delinquent_bill_year ASC NULLS LAST, parcel_id, id"
)


# Code violation: open cases before cases the city already settled, the newest case
# first, then a stable key. King (Seattle SDCI) code violations carry no owner at
# scrape time and get one only for exactly located parcels inside a time budget, so
# ranking by party_name would let enrichment timing decide which leads are billed.
# Settled statuses (SDCI "Completed" / "Open Duplicate", King County Accela voided and
# no-violation cases; the same set auto skip trace skips) rank last, they are not
# removed. The bucket is scoped by source (src/scrapers/king_cv_sources SETTLED_STATUSES):
# Tacoma uses other status words. Every input is fixed at scrape time, so a watchdog
# re-run ranks the same way.
_CODE_VIOLATION_RANK_ORDER = (
    f"CASE WHEN {settled_sql('enrichment_data')} THEN 1 ELSE 0 END,"
    " date_recorded_parsed DESC NULLS LAST, id"
)

_RANK_ORDER_BY_RECORD_TYPE = {
    "tax_delinquent": _TAX_RANK_ORDER,
    "code_violation": _CODE_VIOLATION_RANK_ORDER,
}


def cap_rank_order_sql(record_type: str | None) -> str:
    """ORDER BY body the plan cap ranks a job's deliverable leads by."""
    return _RANK_ORDER_BY_RECORD_TYPE.get(record_type or "", _DEFAULT_RANK_ORDER)


def mark_over_quota_rows(db, *, job_id: str, user_id: str, remaining: int,
                         record_type: str | None) -> list[str]:
    """Mark every deliverable lead ranked past ``remaining`` over quota; return their ids.

    Ranks the job's non-duplicate rows that are deliverable ON ADDRESS and qualified
    (deliverable_before_cap_sql, deliberately not the full rule: a row this job already
    marked over quota must still be ranked, or a re-run would renumber the survivors and
    mark a second batch). Rows with no address, and code violations held by
    mark_not_qualified_rows, are never ranked, never marked over quota and never billed,
    so the quota is spent only on leads that can be delivered. The caller clears this
    job's previous marks first and commits.
    """
    statement = (  # noqa: S608 -- splices only the module ORDER BY constants and address_actionable_sql; every value is bound
        "WITH ranked AS ("
        "  SELECT id, row_number() OVER (ORDER BY {order}) AS rn"
        "  FROM results"
        "  WHERE job_id = :jid AND user_id = CAST(:uid AS uuid)"
        "    AND is_duplicate = false"
        "    AND {addr_rule}"
        ") "
        "UPDATE results r SET enrichment_data ="
        "  (CASE WHEN jsonb_typeof(COALESCE(r.enrichment_data, '{{}}')::jsonb) = 'object'"
        "        THEN COALESCE(r.enrichment_data, '{{}}')::jsonb ELSE '{{}}'::jsonb END"
        "   || jsonb_build_object(:key, :reason))::json "
        "FROM ranked WHERE r.id = ranked.id AND ranked.rn > :remaining "
        "RETURNING r.id"
    ).format(order=cap_rank_order_sql(record_type), addr_rule=deliverable_before_cap_sql("results"))
    return [
        str(row[0]) for row in db.execute(
            sa_text(statement),
            {"jid": job_id, "uid": str(user_id), "key": DELIVERY_EXCLUDED_KEY,
             "reason": OVER_QUOTA, "remaining": remaining},
        ).fetchall()
    ]



_ED_OBJECT = ("(CASE WHEN jsonb_typeof(COALESCE(enrichment_data, '{}')::jsonb) = 'object' "
              "THEN COALESCE(enrichment_data, '{}')::jsonb ELSE '{}'::jsonb END)")
_CLEAR_HOLDS_SQL = (  # splices only module constants; every value is bound
    # The frozen reasons go with the mark, so a re-run that qualifies the row leaves neither.
    f"UPDATE results SET enrichment_data = ({_ED_OBJECT} - :key - '{HOLD_KEY}')::json "  # noqa: S608
    "WHERE job_id = :jid AND user_id = CAST(:uid AS uuid) "
    "  AND enrichment_data->>:key = :reason"
)
_HOLD_SQL = (  # splices only module constants; every value is bound
    f"UPDATE results SET enrichment_data = ({_ED_OBJECT} || jsonb_build_object(CAST(:key AS text), CAST(:reason AS text)))::json "  # noqa: S608
    "WHERE job_id = :jid AND user_id = CAST(:uid AS uuid) "
    "  AND (is_duplicate = false OR duplicate_reason = 'same_run') "
    # A row the run already held for having no address keeps that hold (King tax runs
    # both steps): the no-address sweeps and late delivery read it.
    f"  AND COALESCE(enrichment_data->>:key, '') <> '{NO_ADDRESS}' "
    f"  AND NOT {qualified_sql('results')} "
    f"RETURNING id, dedup_hash, is_duplicate, {address_actionable_sql('results')} AS has_address, "
    # The columns qualification_reasons reads (both policies), so the reasons are frozen
    # from this row as held.
    "  party_name, parcel_id, property_address, mailing_address, date_recorded, "
    "  auction_date, delinquent_amount, delinquent_bill_year, enrichment_data"
)
_FREEZE_REASONS_SQL = (  # splices only module constants; every value is bound
    f"UPDATE results SET enrichment_data = ({_ED_OBJECT} || jsonb_build_object('{HOLD_KEY}', v.hold))::json "  # noqa: S608
    "FROM jsonb_to_recordset(CAST(:payload AS jsonb)) AS v(id uuid, hold jsonb) "
    "WHERE results.id = v.id AND results.job_id = :jid AND results.user_id = CAST(:uid AS uuid)"
)
_HOLD_SIBLINGS_SQL = (  # splices only module constants; every value is bound
    f"UPDATE results SET enrichment_data = ({_ED_OBJECT} || jsonb_build_object(CAST(:key AS text), CAST(:reason AS text)))::json "  # noqa: S608
    "WHERE job_id = :jid AND user_id = CAST(:uid AS uuid) "
    "  AND duplicate_reason = 'same_run' "
    "  AND dedup_hash = ANY(CAST(:hashes AS text[])) "
    # Siblings under any qualification policy (they share the survivor's run and type). A
    # sibling already held for having no address keeps that hold, as the survivor does.
    f"  AND enrichment_data->>'{POLICY_KEY}' IN ({', '.join(repr(p) for p in POLICIES)}) "
    f"  AND COALESCE(enrichment_data->>:key, '') NOT IN (:reason, '{NO_ADDRESS}')"
)


# A King, Asotin, Columbia, Clark, Benton or Cowlitz prior-run copy (king_tax_owner_v1 and the strict policies) of a lead whose claim holder is still HELD repeats a lead
# nobody delivered: it is held with the same mark, so it is listed as held back, never
# as "already delivered" (Codex). Decided by the worker, which can read the claims; the
# API role cannot. Frozen with the run like every hold. Only the claim that applies to
# this run's record type counts (claim_scope, #703).
def _hold_copies_of_held_sql() -> str:
    policies = ", ".join(
        f"'{p}'" for p in (POLICY_KING_TAX_OWNER, POLICY_KING_STRICT, POLICY_CLARK_STRICT,
                             POLICY_BENTON_STRICT, POLICY_COWLITZ_STRICT,
                             *FOUR_FIELD_POLICIES))
    return (
        f"UPDATE results r SET enrichment_data = ({_ED_OBJECT.replace('enrichment_data', 'r.enrichment_data')} "  # noqa: S608 - module constants only; every value is bound
        "  || jsonb_build_object(CAST(:key AS text), CAST(:reason AS text)))::json "
        "WHERE r.job_id = :jid AND r.user_id = CAST(:uid AS uuid) "
        "  AND r.is_duplicate = true AND COALESCE(r.duplicate_reason, 'prior_run') = 'prior_run' "
        f"  AND r.enrichment_data->>'{POLICY_KEY}' IN ({policies}) "
        "  AND COALESCE(r.enrichment_data->>:key, '') = '' "
        "  AND EXISTS (SELECT 1 FROM delivered_records d JOIN results h ON h.id = d.first_result_id "
        "              JOIN jobs hj ON hj.id = h.job_id AND hj.user_id = h.user_id "
        "              WHERE d.user_id = r.user_id AND d.dedup_hash = r.dedup_hash "
        f"                AND {claim_scope.applies_sql('d', claim_scope.run_type_sql('r.job_id'))} "
        "                AND h.user_id = r.user_id AND h.id <> r.id "
        # The holder is an older row: a document jsonb rejects cannot be read, so it reads
        # as not held (how every copy was treated before this hold), never fails the run
        # (Codex; the same guard as dedup's claim transfer).
        "                AND CASE WHEN COALESCE(pg_input_is_valid(h.enrichment_data::text, 'jsonb'), true) "
        f"                    THEN (COALESCE(h.enrichment_data->>:key, '') IN (:reason, '{NO_ADDRESS}') "
        # Its run is still going and it cannot qualify yet: that run is about to hold it
        # (two runs overlapping, Codex). Wrong only toward "held back", never "delivered".
        f"                          OR (hj.status NOT IN ('done', 'failed', 'cancelled') "
        f"                              AND NOT {qualified_sql('h')})) "
        "                    ELSE false END)"
    )


def mark_not_qualified_rows(db, *, job_id: str, user_id: str) -> int:
    """Hold this job's code violations that are not qualified leads; return how many.

    Runs after enrichment and the claim transfer, before the quota reservation and the
    cap, for EVERY plan (an unlimited account is never capped but must still not receive
    an unqualified lead). A held row carries delivery_excluded_reason = 'not_qualified',
    which lead_actionability treats like over_quota: not listed, exported, counted,
    billed, skip traced or pushed. The decision is frozen with the run: a sweep naming
    the owner later does not unhold it; the next run takes the claim and delivers it.

    Idempotent for a watchdog re-run: this job's previous holds are cleared first, so a
    row the re-run enriched is decided again. A row with no address is held too (Codex
    final pass): a sweep that later finds its address and owner must not put it in this
    finished run either. It still reports in the no_address bucket, which the run
    breakdown checks first, and is not counted in the return value (the run log names
    no-address records on its own line). A held survivor's same-run siblings are held
    with it, because lists and the batch export keep duplicates and would otherwise
    deliver the property through a sibling. Does not commit.
    """
    params = {"jid": job_id, "uid": str(user_id), "key": DELIVERY_EXCLUDED_KEY,
              "reason": NOT_QUALIFIED}
    db.execute(sa_text(_CLEAR_HOLDS_SQL), params)
    held = db.execute(sa_text(_HOLD_SQL), params).fetchall()
    # Freeze WHY with the hold: a sweep may complete the row later, and the Results page
    # must still say why this run held it. One statement for the run; same-run siblings
    # are never listed on their own, so they carry only the mark.
    frozen = [{"id": str(row.id), "hold": hold_record(row)} for row in held if not row.is_duplicate]
    if frozen:
        db.execute(sa_text(_FREEZE_REASONS_SQL), {**params, "payload": json.dumps(frozen)})
    survivor_hashes = [row.dedup_hash for row in held if row.dedup_hash and not row.is_duplicate]
    if survivor_hashes:
        db.execute(sa_text(_HOLD_SIBLINGS_SQL), {**params, "hashes": survivor_hashes})
    copies = db.execute(sa_text(_hold_copies_of_held_sql()), params).rowcount
    return sum(1 for row in held if not row.is_duplicate and row.has_address) + copies


_HOLD_NO_ADDRESS_SQL = (  # splices only module constants; every value is bound
    f"UPDATE results SET enrichment_data = ({_ED_OBJECT} || jsonb_build_object(CAST(:key AS text), CAST(:reason AS text)))::json "  # noqa: S608
    "WHERE job_id = :jid AND user_id = CAST(:uid AS uuid) "
    "  AND is_duplicate = false "
    f"  AND NOT {address_actionable_sql('results')} "
    "RETURNING dedup_hash"
)
_HOLD_NO_ADDRESS_SIBLINGS_SQL = (  # splices only module constants; every value is bound
    f"UPDATE results SET enrichment_data = ({_ED_OBJECT} || jsonb_build_object(CAST(:key AS text), CAST(:reason AS text)))::json "  # noqa: S608
    "WHERE job_id = :jid AND user_id = CAST(:uid AS uuid) "
    "  AND duplicate_reason = 'same_run' "
    "  AND dedup_hash = ANY(CAST(:hashes AS text[])) "
    "  AND COALESCE(enrichment_data->>:key, '') <> :reason"
)


def mark_no_address_rows(db, *, job_id: str, user_id: str) -> int:
    """Hold this job's rows that have no usable address as it delivers; return how many.

    For every record type except code violation (mark_not_qualified_rows already holds
    those, no-address ones included). A held row carries delivery_excluded_reason =
    'no_address', which lead_actionability treats like over_quota: not listed as a lead,
    exported, counted, billed, skip traced or pushed. The decision is frozen with the run,
    because the background mailing sweep can find an address hours later and the row
    would otherwise become a lead of this finished run that was never billed or sent
    (owner, 2026-11-15). It keeps its claim, so a later run can still take and deliver it.

    Same-run siblings of a held row are held with it, even one with an address: lists
    and the batch export keep duplicates and would otherwise deliver the property through
    a sibling (Codex). Idempotent for a watchdog re-run: this job's previous no_address
    holds are cleared first, so a row the re-run found an address for is decided again.
    Does not commit.
    """
    params = {"jid": job_id, "uid": str(user_id), "key": DELIVERY_EXCLUDED_KEY,
              "reason": NO_ADDRESS}
    db.execute(sa_text(_CLEAR_HOLDS_SQL), params)
    held = db.execute(sa_text(_HOLD_NO_ADDRESS_SQL), params).fetchall()
    hashes = [row.dedup_hash for row in held if row.dedup_hash]
    if hashes:
        db.execute(sa_text(_HOLD_NO_ADDRESS_SIBLINGS_SQL), {**params, "hashes": hashes})
    return len(held)
