"""Segment routes: Phase 3 combine / overlap lead targeting.

First slice — INTERSECTION ("on both lists"): the properties a user has on ALL
of 2+ record-type lists (e.g. probate AND pre_foreclosure) — the
highest-motivation sellers. STRONG-IDENTITY ONLY: overlap is keyed on the
post-enrichment parcel/address hash (property_key); weak name/date rows are
excluded by design and the API says so (identity_strength="strong").

Flow (per the Codex-reviewed design):
  1. users_overlap(user_id, record_types) -> property_keys on ALL selected
     lists (indexed Phase 1 membership lookup, not a results self-join).
  2. Join results -> jobs -> scraper_configs on those keys, constrained to the
     selected record_types (user_id+property_key alone could pull an unrelated
     newer row), optionally filtered by county.
  3. Pick ONE representative row per property via a window function
     (contactable first, then most recent job, then id), and aggregate
     matched_record_types + overlap_count per property.

Tenant-scoped via RLS (get_rls_db) AND an explicit user_id filter (belt +
suspenders). All exported fields pass sanitize_for_csv.

Union (inclusive, strong + weak) is a deliberately separate later slice.
"""
import io
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

from fastapi import APIRouter, Depends, Request
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.background import BackgroundTask
from starlette.responses import Response

from src.api.auth import CurrentUser
from src.api.deps import get_rls_db
from src.api.download_tracking import mark_leads_downloaded
from src.api.entitlements import (
    overlap_allowed,
    overlap_violation,
    plan_limit_http,
)
from src.api.errors import no_store_errors
from src.api.lead_actionability import actionable_sql
from src.api.middleware import rate_limit
from src.api.results_sort import auction_date_fallback_sql, filing_date_sql
from src.api.schemas import (
    SegmentIntersectionRequest,
    SegmentIntersectionResponse,
    SegmentLeadRow,
    SegmentUnionRequest,
    SegmentUnionResponse,
)
from src.api.tax_filters import TAX_CAP_BIND, tax_cap_min_year, tax_cap_sql

# Human-readable record-type labels for the CSV `lists` column. ONE map, shared
# with src/workers/batch_export.py: both files used to carry an identical private
# copy of it. The fallback still title-cases an unknown slug so an export never
# shows a raw token.
from src.config.constants import NTS_SOURCES_WITHOUT_AMOUNT
from src.config.constants import record_type_label as _label
from src.scrapers.king_tax_state import stored_sql as _king_tax_sql
from src.utils.contact_decode import clean_phone_type, decode_array, decode_scalar
from src.utils.lead_export import PROBATE_SUBTYPE_AGG_SQL, write_lead_csv_with_overlap
from src.utils.logger import setup_logger
from src.utils.owner_basis import KING_RUN_SQL, basis_sql
from src.utils.owner_pending import is_king_tax, owner_name_pending

_logger = setup_logger("api.segments")

async def _require_overlap_plan(current_user: CurrentUser) -> None:
    """Overlap and intersection lists are a Business and Agency line.

    This router shipped with authentication and tenant scoping but no plan
    dependency at all, so a Starter bearer token reached the whole thing by
    calling the API directly. The plan cards sell "All record types +
    overlap/intersection" on Business and Agency, and the pricing strategy gates
    the distress-list overlap there deliberately.

    A router-level dependency rather than a check per handler: there are four
    endpoints (two previews, two exports) and adding a fifth without the gate is
    exactly how the hole would come back.
    """
    if not overlap_allowed(current_user.plan):
        raise plan_limit_http(overlap_violation(current_user.plan))


# Every query below joins `jobs` with `j.status = 'done'`. A run that never
# finished delivered nothing: its rows were not charged, not emailed, and cannot
# be downloaded, because /download requires an export_key a failed run never
# wrote. Surfacing them in Lists offered leads the customer does not actually
# have. Found 2026-09-08 alongside the same gap in analytics — one King
# tax_delinquent run that scraped 17,157 records and then failed on the plan cap
# was putting 8,819 of them in front of its owner through this path.
#
# Duplicates are still KEPT here, deliberately and separately: a lead whose only
# contactable row happens to be a duplicate must not vanish from a list. That
# rule is about is_duplicate; this one is about whether the run happened at all.

router = APIRouter(
    prefix="/segments",
    tags=["segments"],
    dependencies=[Depends(_require_overlap_plan)],
)



def _filing_sort_key(date_recorded: str | None) -> int:
    """-(ordinal) of a 'M/D/YYYY' filing date so the most recent sorts first;
    unparseable/blank -> 0 (sorts after real dates). Used for hottest-first."""
    if not date_recorded:
        return 0
    try:
        m, d, y = date_recorded.strip().split("/")
        return -date(int(y), int(m), int(d)).toordinal()
    except (ValueError, OverflowError):
        return 0


def _segment_csv_response(rows: list, filename_slug: str, user_id: str) -> Response:
    """Render decoded segment rows to the unified dialer-ready overlap CSV.

    Sort is hottest-first: most lists -> contactable (has phone/email) -> most
    recent filing date -> stable. Routes through the canonical lead_export builder
    (first/last + address split + 10-digit phone + sanitization) so the Lists CSV
    and the per-job CSV share one format. `counties` is the representative row's
    county (segments pick one row per property).
    """
    ordered = sorted(
        rows,
        key=lambda r: (
            -(r.overlap_count or 0),
            0 if (r.phone or r.email) else 1,
            _filing_sort_key(None if r.date_is_auction_date else r.date_recorded),
        ),
    )
    pairs = [
        (
            r,
            {
                "lists_count": r.overlap_count,
                "lists": "; ".join(_label(t) for t in (r.matched_record_types or [])),
                "counties": r.county,
            },
        )
        for r in ordered
    ]
    output = io.StringIO()
    write_lead_csv_with_overlap(pairs, output)
    return Response(
        content=output.getvalue().encode("utf-8"),
        media_type="text/csv",
        headers={
            "Content-Disposition": f'attachment; filename="{filename_slug}.csv"',
            "Cache-Control": "private, no-store",
        },
        # A Lists CSV is leads in the user's hands just as much as a per-job one,
        # so it counts toward activation. Recorded after the bytes are sent, and
        # only when there was something in it: an empty segment export is a
        # header row, and counting it would let a user with no jobs at all
        # register as having downloaded leads.
        background=(
            BackgroundTask(mark_leads_downloaded, user_id) if ordered else None
        ),
    )

# An auction date a scraper stood in for a missing notice date (trustee_sale,
# Snohomish pre_foreclosure) is not a filing date (owner decision 2026-09-15): rows
# carry it as date_is_auction_date, and a filing-date window never matches it. The
# rule is results_sort's, rendered once. Only those two record types' scrapers write
# the origin keys it reads, so the CASE skips the (large) expression for every other
# row. Braces are doubled because the templates below go through str.format.
# What a lead's amount is; for a blank one, whether its source publishes amounts at all.
_AMOUNT_BASIS_SQL = (
    "(CASE WHEN r.default_amount IS NULL AND r.enrichment_data->'nts'->>'source' IN ("
    + ", ".join(f"'{s}'" for s in sorted(NTS_SOURCES_WITHOUT_AMOUNT))
    + ") THEN 'not_published' ELSE r.enrichment_data->'nts'->>'amount_basis' END)"
)
# A King tax row's balance facts, from the same row as its amount (lead_export).
_KING_TAX_SQL = _king_tax_sql("r.enrichment_data")
_OWNER_BASIS_SQL = basis_sql("r.party_name", "r.enrichment_data", KING_RUN_SQL)
_STAND_IN_SQL = (
    "(CASE WHEN sc.record_type IN ('trustee_sale', 'pre_foreclosure') THEN "
    + auction_date_fallback_sql("r")
    + " ELSE FALSE END)"
).replace("{", "{{").replace("}", "}}")

# The filing date a window filters on: the same date the Results page sorts on, so a
# real "Month D, YYYY" notice date is placed in time instead of skipped as undated.
_FILING_DATE_SQL = filing_date_sql("r").replace("{", "{{").replace("}", "}}")

# Representative rows returned in the JSON preview. The CSV export returns the
# full set up to EXPORT_CAP (defensive bound — intersections are inherently
# small, but never stream an unbounded result into memory).
PREVIEW_CAP = 500
EXPORT_CAP = 50_000

# Final SELECT is assembled with a fixed optional county clause (no user data is
# interpolated — values are bound params). array_agg(DISTINCT ...) cannot run as
# a WINDOW aggregate in Postgres, so the per-property aggregate and the
# representative-row ranking live in two separate CTEs.
#
# Overlap is sourced from property_list_membership (the indexed Phase 1 rollup —
# the design's overlap source) as an inline subquery, NOT materialized into
# Python: pushing it into SQL keeps the LIMIT bound effective and avoids shipping
# a full property_key array back into the query (Codex P2). The membership
# subquery decides overlap county-agnostically; the agg HAVING then re-checks
# that the intersection STILL holds within the county-filtered candidate scope,
# so a county filter can't return a property that is only on one list there
# (Codex P2). :n is the count of distinct selected record types.
_INTERSECTION_SQL = f"""
WITH candidates AS (
    SELECT r.id, r.date_recorded, r.party_name, r.parcel_id, r.property_address,
           r.mailing_address, r.property_city, r.property_state, r.property_zip,
           r.phone, r.phone_type, r.email,
           r.phones, r.emails, r.property_key,
           -- Auction data (NTS Tier 1). OVERLAP_LEAD_COLUMNS promises
           -- auction_date / days_to_auction / default_amount, and
           -- build_overlap_export_row reads them off the row with getattr,
           -- so omitting them here is indistinguishable from NULL: the Lists
           -- CSV printed three auction headers over three permanently empty
           -- columns. batch_export.py was fixed for this; segments was not.
           r.auction_date, r.default_amount,
           -- What the amount is (migration 128), from the same row as the amount.
           {_AMOUNT_BASIS_SQL} AS default_amount_basis,
           -- The rest of what OVERLAP_LEAD_COLUMNS promises. Same silent
           -- failure as the auction pair: absent from the SELECT reads as
           -- NULL through getattr, so these printed headers over empty
           -- columns too. (Owner flags are deliberately NOT here - the
           -- combined CSV does not promise them.)
           r.doc_type, r.heirs, r.legal_description,
           r.delinquent_amount, r.delinquent_bill_year,
           -- A tax listing's minimum bid: never a balance (lead_export._minimum_bid).
           -- Tax rows only: another type's enrichment never supplies one (Codex).
           CASE WHEN sc.record_type = 'tax_delinquent'
                THEN r.enrichment_data->>'foreclosure_minimum_bid' END AS foreclosure_minimum_bid,
           {_KING_TAX_SQL} AS king_tax, {_OWNER_BASIS_SQL} AS owner_name_basis,
           r.enrichment_data->>'lead_subtype' AS lead_subtype,
           -- Owner lookup state, for owner_name_pending (src/utils/owner_pending.py).
           r.enrichment_data->>'owner_lookup_outcome' AS owner_lookup_outcome,
           r.enrichment_data->>'owner_recovery_outcome' AS owner_recovery_outcome,
           r.enrichment_data->>'owner_recovery_attempts' AS owner_recovery_attempts,
           sc.record_type, sc.county, sc.state, j.created_at AS job_created_at,
           {_STAND_IN_SQL} AS date_is_auction_date
    FROM results r
    JOIN jobs j ON j.id = r.job_id AND j.user_id = :uid AND j.status = 'done'
    JOIN scraper_configs sc ON sc.id = j.scraper_config_id AND sc.user_id = :uid
    WHERE r.user_id = :uid
      AND r.property_key IS NOT NULL
      AND sc.record_type = ANY(:types)
      -- Hard 18-month tax-delinquent cap (self-scoping: NULL bill_year rows pass).
      AND {tax_cap_sql('r')} AND {actionable_sql('r')}
      AND r.property_key IN (
          SELECT property_key
          FROM property_list_membership
          WHERE user_id = :uid AND record_type = ANY(:types)
          GROUP BY property_key
          HAVING count(DISTINCT record_type) = :n
      )
      {{county_clause}}
),
agg AS (
    SELECT property_key,
           array_agg(DISTINCT record_type ORDER BY record_type) AS matched_record_types,
           count(DISTINCT record_type) AS overlap_count,
           {PROBATE_SUBTYPE_AGG_SQL}
    FROM candidates
    GROUP BY property_key
    HAVING count(DISTINCT record_type) = :n
),
ranked AS (
    SELECT c.*,
           row_number() OVER (
               PARTITION BY c.property_key
               ORDER BY (CASE WHEN c.phone IS NOT NULL OR c.email IS NOT NULL
                              THEN 0 ELSE 1 END),
                        c.job_created_at DESC NULLS LAST,
                        c.id DESC
           ) AS rn
    FROM candidates c
)
SELECT rk.id, rk.date_recorded, rk.party_name, rk.parcel_id, rk.property_address,
       rk.mailing_address, rk.property_city, rk.property_state, rk.property_zip,
       rk.county, rk.state, rk.phone, rk.phone_type, rk.email,
       rk.phones, rk.emails, rk.date_is_auction_date,
       rk.auction_date, rk.default_amount, rk.default_amount_basis,
       rk.doc_type, rk.heirs, rk.legal_description,
       -- record_type is SELECTed into the CTE but was never projected, so the
       -- exporter saw None and name_order_for() returned None, which makes
       -- split_first_person yield blanks by contract. First Name / Last Name
       -- are promised columns and were permanently empty in every Lists CSV.
       -- `matched_record_types` stays the source for the `lists` column; this
       -- is the representative row's own type, which is what name order needs.
       rk.record_type,
       rk.owner_lookup_outcome, rk.owner_recovery_outcome, rk.owner_recovery_attempts,
       rk.delinquent_amount, rk.delinquent_bill_year, rk.king_tax, rk.owner_name_basis,
       -- From the property's own newest tax row, whichever row represents it: for a
       -- bid-only listing (Cowlitz) it is the lead's only tax amount (Codex High).
       (SELECT c2.foreclosure_minimum_bid FROM candidates c2
         WHERE c2.property_key = rk.property_key AND c2.foreclosure_minimum_bid IS NOT NULL
         ORDER BY c2.job_created_at DESC NULLS LAST, c2.id DESC
         LIMIT 1) AS foreclosure_minimum_bid,
       a.matched_record_types, a.overlap_count, a.lead_subtype
FROM ranked rk
JOIN agg a ON a.property_key = rk.property_key
WHERE rk.rn = 1
ORDER BY a.overlap_count DESC, rk.property_address NULLS LAST, rk.id
LIMIT :limit
"""

# UNION ("combine"): every lead on ANY selected record type, merged + deduped,
# NEVER dropping weak leads (contrast intersection). No membership — union is a
# direct per-user results scan filtered by record_type. Dedup bucket:
#   COALESCE(property_key, dedup_hash, 'id:'||id) — strong rows dedupe by
#   property_key; weak rows fall back to dedup_hash (name|date); rows with
#   neither stand alone by id. NO prefix on the hash branches so a strong row
#   whose property_key was not yet backfilled (it still carries the strong hash
#   in dedup_hash) coalesces with a backfilled row for the same property by hash
#   VALUE (Codex). identity_strength is per-bucket via bool_or(property_key IS
#   NOT NULL): a bucket is strong iff some row proves strong identity.
#
# CAVEAT (documented, not hidden — Codex): dedup_hash is PRE-enrichment and
# property_key is POST-enrichment, so for strong rows where enrichment changed
# the parcel/address, an un-backfilled historical row (property_key NULL) can
# still split from / mislabel vs a backfilled row. Run
# scripts/backfill_result_property_key.py for fully accurate union; forward rows
# are always correct. Weak dedup is name|date (not property identity), so weak
# buckets can merge same-name/date leads across types — intended, do not
# overclaim overlap_count for weak rows.
_UNION_SQL = f"""
WITH candidates AS (
    SELECT r.id, r.date_recorded, r.party_name, r.parcel_id, r.property_address,
           r.mailing_address, r.property_city, r.property_state, r.property_zip,
           r.phone, r.phone_type, r.email,
           r.phones, r.emails,
           r.property_key, r.is_duplicate,
           -- Auction data (NTS Tier 1). OVERLAP_LEAD_COLUMNS promises
           -- auction_date / days_to_auction / default_amount, and
           -- build_overlap_export_row reads them off the row with getattr,
           -- so omitting them here is indistinguishable from NULL: the Lists
           -- CSV printed three auction headers over three permanently empty
           -- columns. batch_export.py was fixed for this; segments was not.
           r.auction_date, r.default_amount,
           -- What the amount is (migration 128), from the same row as the amount.
           {_AMOUNT_BASIS_SQL} AS default_amount_basis,
           -- The rest of what OVERLAP_LEAD_COLUMNS promises. Same silent
           -- failure as the auction pair: absent from the SELECT reads as
           -- NULL through getattr, so these printed headers over empty
           -- columns too. (Owner flags are deliberately NOT here - the
           -- combined CSV does not promise them.)
           r.doc_type, r.heirs, r.legal_description,
           r.delinquent_amount, r.delinquent_bill_year,
           -- A tax listing's minimum bid: never a balance (lead_export._minimum_bid).
           -- Tax rows only: another type's enrichment never supplies one (Codex).
           CASE WHEN sc.record_type = 'tax_delinquent'
                THEN r.enrichment_data->>'foreclosure_minimum_bid' END AS foreclosure_minimum_bid,
           {_KING_TAX_SQL} AS king_tax, {_OWNER_BASIS_SQL} AS owner_name_basis,
           r.enrichment_data->>'lead_subtype' AS lead_subtype,
           -- Owner lookup state, for owner_name_pending (src/utils/owner_pending.py).
           r.enrichment_data->>'owner_lookup_outcome' AS owner_lookup_outcome,
           r.enrichment_data->>'owner_recovery_outcome' AS owner_recovery_outcome,
           r.enrichment_data->>'owner_recovery_attempts' AS owner_recovery_attempts,
           sc.record_type, sc.county, sc.state, j.created_at AS job_created_at,
           {_STAND_IN_SQL} AS date_is_auction_date,
           COALESCE(r.property_key, r.dedup_hash, 'id:' || r.id::text) AS bucket
    FROM results r
    JOIN jobs j ON j.id = r.job_id AND j.user_id = :uid AND j.status = 'done'
    JOIN scraper_configs sc ON sc.id = j.scraper_config_id AND sc.user_id = :uid
    WHERE r.user_id = :uid
      AND sc.record_type = ANY(:types)
      -- Hard 18-month tax-delinquent cap (self-scoping: NULL bill_year rows pass).
      AND {tax_cap_sql('r')} AND {actionable_sql('r')}
      -- Optional filing-date window (migration 049 date_recorded_parsed). When no
      -- window is requested :require_date is FALSE and from/to are NULL, so all
      -- three predicates pass and behavior is identical to the all-time query.
      -- When a window IS active, NULL filing dates are excluded (can't be placed
      -- in time) and reported separately via excluded_no_date_count.
      AND (CAST(:filing_from AS date) IS NULL OR {_FILING_DATE_SQL} >= CAST(:filing_from AS date))
      AND (CAST(:filing_to AS date) IS NULL OR {_FILING_DATE_SQL} <= CAST(:filing_to AS date))
      AND (CAST(:require_date AS boolean) = FALSE OR {_FILING_DATE_SQL} IS NOT NULL)
      -- Cheap necessary conditions on the parsed column. SQL text order does not fix
      -- evaluation order, but these give the planner cheap quals to apply before the
      -- costlier checks: measured with EXPLAIN (ANALYZE) on a 92k-row account, the
      -- windowed query ran ~580 ms without them and ~207 ms with them. They cannot
      -- change the result: a row with a parsed date outside the window fails the
      -- exact predicate above too, and a row with no date text has no filing date.
      AND (CAST(:filing_from AS date) IS NULL OR r.date_recorded_parsed IS NULL
           OR r.date_recorded_parsed >= CAST(:filing_from AS date))
      AND (CAST(:filing_to AS date) IS NULL OR r.date_recorded_parsed IS NULL
           OR r.date_recorded_parsed <= CAST(:filing_to AS date))
      AND (CAST(:require_date AS boolean) = FALSE OR r.date_recorded IS NOT NULL)
      AND (CAST(:require_date AS boolean) = FALSE OR NOT {_STAND_IN_SQL})
      -- Tied to the bounds too, not only require_date: a stand-in parses to its
      -- auction date, so any active bound must never place it in the window.
      AND ((CAST(:filing_from AS date) IS NULL AND CAST(:filing_to AS date) IS NULL)
           OR NOT {_STAND_IN_SQL})
      {{county_clause}}
),
agg AS (
    SELECT bucket,
           array_agg(DISTINCT record_type ORDER BY record_type) AS matched_record_types,
           count(DISTINCT record_type) AS overlap_count,
           {PROBATE_SUBTYPE_AGG_SQL},
           CASE WHEN bool_or(property_key IS NOT NULL) THEN 'strong' ELSE 'weak' END
               AS identity_strength
    FROM candidates
    GROUP BY bucket
),
ranked AS (
    SELECT c.*,
           row_number() OVER (
               PARTITION BY c.bucket
               -- Contactable FIRST so we never drop an available phone/email by
               -- preferring an older non-duplicate row that was never skip-traced
               -- over a newer duplicate that has contact data (Codex); matches
               -- the intersection ranking. is_duplicate only breaks ties among
               -- equally-contactable rows (prefer the original lead).
               ORDER BY (CASE WHEN c.phone IS NOT NULL OR c.email IS NOT NULL
                              THEN 0 ELSE 1 END),
                        c.is_duplicate ASC,
                        c.job_created_at DESC NULLS LAST,
                        c.id DESC
           ) AS rn
    FROM candidates c
)
SELECT rk.id, rk.date_recorded, rk.party_name, rk.parcel_id, rk.property_address,
       rk.mailing_address, rk.property_city, rk.property_state, rk.property_zip,
       rk.county, rk.state, rk.phone, rk.phone_type, rk.email,
       rk.phones, rk.emails, rk.date_is_auction_date,
       rk.auction_date, rk.default_amount, rk.default_amount_basis,
       rk.doc_type, rk.heirs, rk.legal_description,
       -- record_type is SELECTed into the CTE but was never projected, so the
       -- exporter saw None and name_order_for() returned None, which makes
       -- split_first_person yield blanks by contract. First Name / Last Name
       -- are promised columns and were permanently empty in every Lists CSV.
       -- `matched_record_types` stays the source for the `lists` column; this
       -- is the representative row's own type, which is what name order needs.
       rk.record_type,
       rk.owner_lookup_outcome, rk.owner_recovery_outcome, rk.owner_recovery_attempts,
       rk.delinquent_amount, rk.delinquent_bill_year, rk.king_tax, rk.owner_name_basis,
       -- From the property's own newest tax row, whichever row represents it: for a
       -- bid-only listing (Cowlitz) it is the lead's only tax amount (Codex High).
       (SELECT c2.foreclosure_minimum_bid FROM candidates c2
         WHERE c2.bucket = rk.bucket AND c2.foreclosure_minimum_bid IS NOT NULL
         ORDER BY c2.job_created_at DESC NULLS LAST, c2.id DESC
         LIMIT 1) AS foreclosure_minimum_bid,
       a.matched_record_types, a.overlap_count, a.identity_strength, a.lead_subtype
FROM ranked rk
JOIN agg a ON a.bucket = rk.bucket
WHERE rk.rn = 1
ORDER BY a.overlap_count DESC, a.identity_strength, rk.property_address NULLS LAST, rk.id
LIMIT :limit
"""

# INTERSECTION, DATE-WINDOWED variant. The all-time intersection above uses the
# property_list_membership rollup, which carries OUR scrape timestamps — NOT the
# county filing date — so it CANNOT honor a filing-date window (Codex P1). When a
# window is requested we compute overlap from `results` directly: candidates are
# date-filtered first, then a property qualifies only if it appears on all :n
# selected record types WITHIN that window. Strong-identity only (property_key).
_INTERSECTION_DATED_SQL = f"""
WITH candidates AS (
    SELECT r.id, r.date_recorded, r.party_name, r.parcel_id, r.property_address,
           r.mailing_address, r.property_city, r.property_state, r.property_zip,
           r.phone, r.phone_type, r.email,
           r.phones, r.emails, r.property_key,
           -- Auction data (NTS Tier 1). OVERLAP_LEAD_COLUMNS promises
           -- auction_date / days_to_auction / default_amount, and
           -- build_overlap_export_row reads them off the row with getattr,
           -- so omitting them here is indistinguishable from NULL: the Lists
           -- CSV printed three auction headers over three permanently empty
           -- columns. batch_export.py was fixed for this; segments was not.
           r.auction_date, r.default_amount,
           -- What the amount is (migration 128), from the same row as the amount.
           {_AMOUNT_BASIS_SQL} AS default_amount_basis,
           -- The rest of what OVERLAP_LEAD_COLUMNS promises. Same silent
           -- failure as the auction pair: absent from the SELECT reads as
           -- NULL through getattr, so these printed headers over empty
           -- columns too. (Owner flags are deliberately NOT here - the
           -- combined CSV does not promise them.)
           r.doc_type, r.heirs, r.legal_description,
           r.delinquent_amount, r.delinquent_bill_year,
           -- A tax listing's minimum bid: never a balance (lead_export._minimum_bid).
           -- Tax rows only: another type's enrichment never supplies one (Codex).
           CASE WHEN sc.record_type = 'tax_delinquent'
                THEN r.enrichment_data->>'foreclosure_minimum_bid' END AS foreclosure_minimum_bid,
           {_KING_TAX_SQL} AS king_tax, {_OWNER_BASIS_SQL} AS owner_name_basis,
           r.enrichment_data->>'lead_subtype' AS lead_subtype,
           -- Owner lookup state, for owner_name_pending (src/utils/owner_pending.py).
           r.enrichment_data->>'owner_lookup_outcome' AS owner_lookup_outcome,
           r.enrichment_data->>'owner_recovery_outcome' AS owner_recovery_outcome,
           r.enrichment_data->>'owner_recovery_attempts' AS owner_recovery_attempts,
           sc.record_type, sc.county, sc.state, j.created_at AS job_created_at,
           {_STAND_IN_SQL} AS date_is_auction_date
    FROM results r
    JOIN jobs j ON j.id = r.job_id AND j.user_id = :uid AND j.status = 'done'
    JOIN scraper_configs sc ON sc.id = j.scraper_config_id AND sc.user_id = :uid
    WHERE r.user_id = :uid
      AND r.property_key IS NOT NULL
      AND {_FILING_DATE_SQL} IS NOT NULL
      AND NOT {_STAND_IN_SQL}
      AND sc.record_type = ANY(:types)
      -- Hard 18-month tax-delinquent cap (self-scoping: NULL bill_year rows pass).
      AND {tax_cap_sql('r')} AND {actionable_sql('r')}
      AND (CAST(:filing_from AS date) IS NULL OR {_FILING_DATE_SQL} >= CAST(:filing_from AS date))
      AND (CAST(:filing_to AS date) IS NULL OR {_FILING_DATE_SQL} <= CAST(:filing_to AS date))
      {{county_clause}}
),
agg AS (
    SELECT property_key,
           array_agg(DISTINCT record_type ORDER BY record_type) AS matched_record_types,
           count(DISTINCT record_type) AS overlap_count,
           {PROBATE_SUBTYPE_AGG_SQL}
    FROM candidates
    GROUP BY property_key
    HAVING count(DISTINCT record_type) = :n
),
ranked AS (
    SELECT c.*,
           row_number() OVER (
               PARTITION BY c.property_key
               ORDER BY (CASE WHEN c.phone IS NOT NULL OR c.email IS NOT NULL
                              THEN 0 ELSE 1 END),
                        c.job_created_at DESC NULLS LAST,
                        c.id DESC
           ) AS rn
    FROM candidates c
)
SELECT rk.id, rk.date_recorded, rk.party_name, rk.parcel_id, rk.property_address,
       rk.mailing_address, rk.property_city, rk.property_state, rk.property_zip,
       rk.county, rk.state, rk.phone, rk.phone_type, rk.email,
       rk.phones, rk.emails, rk.date_is_auction_date,
       rk.auction_date, rk.default_amount, rk.default_amount_basis,
       rk.doc_type, rk.heirs, rk.legal_description,
       -- record_type is SELECTed into the CTE but was never projected, so the
       -- exporter saw None and name_order_for() returned None, which makes
       -- split_first_person yield blanks by contract. First Name / Last Name
       -- are promised columns and were permanently empty in every Lists CSV.
       -- `matched_record_types` stays the source for the `lists` column; this
       -- is the representative row's own type, which is what name order needs.
       rk.record_type,
       rk.owner_lookup_outcome, rk.owner_recovery_outcome, rk.owner_recovery_attempts,
       rk.delinquent_amount, rk.delinquent_bill_year, rk.king_tax, rk.owner_name_basis,
       -- From the property's own newest tax row, whichever row represents it: for a
       -- bid-only listing (Cowlitz) it is the lead's only tax amount (Codex High).
       (SELECT c2.foreclosure_minimum_bid FROM candidates c2
         WHERE c2.property_key = rk.property_key AND c2.foreclosure_minimum_bid IS NOT NULL
         ORDER BY c2.job_created_at DESC NULLS LAST, c2.id DESC
         LIMIT 1) AS foreclosure_minimum_bid,
       a.matched_record_types, a.overlap_count, a.lead_subtype
FROM ranked rk
JOIN agg a ON a.property_key = rk.property_key
WHERE rk.rn = 1
ORDER BY a.overlap_count DESC, rk.property_address NULLS LAST, rk.id
LIMIT :limit
"""


def _resolve_filing_window(
    lookback_days: int | None,
    filing_from: date | None,
    filing_to: date | None,
) -> tuple[date | None, date | None, bool]:
    """Resolve the optional filing-date window to (from, to, require_date).

    Precedence (Codex P2): an explicit filing_from/filing_to wins over
    lookback_days. lookback_days is the preset path: filing_from = today - days.
    require_date is True when ANY window is active (then NULL filing dates are
    excluded). All-None => (None, None, False) = today's all-time behavior.
    """
    if filing_from is not None or filing_to is not None:
        return filing_from, filing_to, True
    if lookback_days is not None:
        return datetime.now(UTC).date() - timedelta(days=lookback_days), None, True
    return None, None, False


_EXCLUDED_NO_DATE_SQL = f"""
SELECT count(*)
FROM results r
JOIN jobs j ON j.id = r.job_id AND j.user_id = :uid AND j.status = 'done'
JOIN scraper_configs sc ON sc.id = j.scraper_config_id AND sc.user_id = :uid
WHERE r.user_id = :uid
  AND sc.record_type = ANY(:types)
  -- A stand-in auction date is no filing date either.
  AND ({_FILING_DATE_SQL} IS NULL OR {_STAND_IN_SQL})
  -- Hard 18-month tax-delinquent cap (self-scoping: NULL bill_year rows pass), so
  -- this "skipped (no filing date)" count matches the capped candidate scope.
  AND {tax_cap_sql('r')} AND {actionable_sql('r')}
  {{pk_clause}}
  {{county_clause}}
"""


async def _count_excluded_no_date(
    db: AsyncSession,
    user_id: str,
    record_types: list[str],
    counties: list[str] | None,
    require_property_key: bool,
    today: date,
) -> int:
    """Count in-scope leads skipped because their filing date is NULL/unparseable.

    Only called when a window is active. Row-level count over the same base
    filters (user + record_types + counties [+ property_key for intersection]);
    surfaces a "N skipped (no filing date)" heads-up. In practice ~0 (the spike
    found date_recorded ~100% parseable)."""
    county_clause = "AND sc.county = ANY(:counties)" if counties else ""
    pk_clause = "AND r.property_key IS NOT NULL" if require_property_key else ""
    # Only fixed clause fragments are interpolated (no user data — values are bound
    # params), matching the .format pattern used for the other queries in this file.
    sql = text(_EXCLUDED_NO_DATE_SQL.format(pk_clause=pk_clause, county_clause=county_clause))
    params: dict = {
        "uid": user_id,
        "types": record_types,
        # Hard 18-month tax-delinquent cap — bound for the tax_cap_sql fragment.
        # `today` is the SAME frozen value the caller used for the capped candidate
        # query, so this heads-up count can't drift from it at a UTC year boundary.
        TAX_CAP_BIND: tax_cap_min_year(today),
    }
    if counties:
        params["counties"] = counties
    return int((await db.execute(sql, params)).scalar_one())


def _decrypt_pii_rows(rows: list) -> list:
    """Decrypt the encrypted phone/email columns of a raw-SQL result.

    The segment queries are raw ``text()`` so the ``EncryptedString`` /
    ``EncryptedJSON`` types do NOT run — ``phone``/``email`` come back as
    ``fe1:`` ciphertext and ``phones``/``emails`` as encrypted JSON text.
    Decrypt them here, centrally, so every consumer (preview + export,
    intersection + union) receives plaintext and none can forget. Returns
    ``SimpleNamespace`` rows so existing attribute access (``r.phone``,
    ``r.party_name``, ...) is unchanged.
    ``party_name``/addresses are out of H3 scope (plaintext) and pass through.

    Through the one contact decoder (UX 3.8s2): a value that cannot be read
    (tolerant mode used to hand ciphertext back as-is; strict raised and failed the
    whole request) becomes None and logs a WARNING with the lead id and field,
    never the value. ``phone_type`` is a plain column, but no column type cleans it
    on ``text()``, so it goes through ``clean_phone_type`` here.

    The contactability ranking + ``ORDER BY`` already ran in SQL over ciphertext,
    so a malformed non-NULL contact can win its bucket; its value then reads absent
    and no sibling's contact is substituted (accepted; decode-aware ranking is
    backlog).
    """
    out = []
    for r in rows:
        data = dict(r._mapping)
        lead = str(data.get("id"))
        data["phone"], _ = decode_scalar(data.get("phone"), field="phone", lead_id=lead)
        data["email"], _ = decode_scalar(data.get("email"), field="email", lead_id=lead)
        data["phone_type"], _ = clean_phone_type(data.get("phone_type"), lead_id=lead)
        # The CSV builder reads phone_2/3 + email_2/3 from these arrays.
        for kind in ("phones", "emails"):
            data[kind], _ = decode_array(data.get(kind), kind=kind, lead_id=lead)
        out.append(SimpleNamespace(**data))
    return out


async def _fetch_intersection(
    db: AsyncSession,
    user_id: str,
    record_types: list[str],
    counties: list[str] | None,
    limit: int,
    lookback_days: int | None = None,
    filing_from: date | None = None,
    filing_to: date | None = None,
) -> tuple[list, int]:
    """Return (representative lead rows for properties on ALL `record_types`,
    excluded_no_date_count).

    No window => the fast membership-backed all-time query (unchanged). A window
    => the results-based `_INTERSECTION_DATED_SQL` (the membership rollup has no
    filing date — Codex P1) and a count of NULL-filing-date in-scope leads.
    `db` is RLS-bound to the user. `record_types` is pre-validated to 2+ distinct,
    so len() == the distinct-type count.
    """
    ff, ft, require_date = _resolve_filing_window(lookback_days, filing_from, filing_to)
    county_clause = ""
    # Freeze today (UTC) for the whole request so the hard tax cap and any optional
    # months filter never drift mid-query (tax_filters contract).
    today = datetime.now(UTC).date()
    params: dict = {
        "uid": user_id,
        "types": record_types,
        # Distinct count so a duplicate type can't make HAVING = :n unsatisfiable
        # (the schema already dedupes; this is defense-in-depth — Codex P2).
        "n": len(set(record_types)),
        "limit": limit,
        # Hard 18-month tax-delinquent cap — bound for the tax_cap_sql fragment.
        TAX_CAP_BIND: tax_cap_min_year(today),
    }
    if counties:
        county_clause = "AND sc.county = ANY(:counties)"
        params["counties"] = counties

    if require_date:
        params["filing_from"] = ff
        params["filing_to"] = ft
        sql = text(_INTERSECTION_DATED_SQL.format(county_clause=county_clause))
        result = await db.execute(sql, params)
        rows = _decrypt_pii_rows(result.fetchall())
        excluded = await _count_excluded_no_date(
            db, user_id, record_types, counties, require_property_key=True, today=today
        )
        return rows, excluded

    sql = text(_INTERSECTION_SQL.format(county_clause=county_clause))
    result = await db.execute(sql, params)
    return _decrypt_pii_rows(result.fetchall()), 0


@router.post("/intersection", response_model=SegmentIntersectionResponse)
async def intersection_preview(
    body: SegmentIntersectionRequest,
    request: Request,
    response: Response,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> SegmentIntersectionResponse:
    """JSON preview of the intersection ('on both lists'), capped at PREVIEW_CAP.

    Strong-identity only — the response says so via identity_strength.
    """
    with no_store_errors():
        # Contacts in the body: no cache may keep it (errors: no_store_errors()).
        response.headers["Cache-Control"] = "no-store"
        await rate_limit(request, zone="general", identifier=current_user.id)

        # Fetch one extra row to detect truncation without a second count query.
        rows, excluded_no_date = await _fetch_intersection(
            db, str(current_user.id), body.record_types, body.counties, PREVIEW_CAP + 1,
            body.lookback_days, body.filing_from, body.filing_to,
        )
        truncated = len(rows) > PREVIEW_CAP
        rows = rows[:PREVIEW_CAP]

        return SegmentIntersectionResponse(
            record_types=body.record_types,
            counties=body.counties,
            property_count=len(rows),
            truncated=truncated,
            excluded_no_date_count=excluded_no_date,
            rows=[
                SegmentLeadRow(
                    id=str(r.id),
                    date_recorded=r.date_recorded,
                    party_name=r.party_name,
                    parcel_id=r.parcel_id,
                    property_address=r.property_address,
                    mailing_address=r.mailing_address,
                    county=r.county,
                    state=r.state,
                    phone=r.phone,
                    phone_type=r.phone_type,
                    email=r.email,
                    matched_record_types=list(r.matched_record_types or []),
                    overlap_count=r.overlap_count,
                    date_is_auction_date=bool(r.date_is_auction_date),
                    owner_name_pending=_owner_pending(r),
                )
                for r in rows
            ],
        )


@router.post("/intersection/export")
async def intersection_export(
    body: SegmentIntersectionRequest,
    request: Request,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> Response:
    """CSV export of the intersection. One representative lead per property,
    with matched_record_types + overlap_count columns. CSV-injection sanitized.
    """
    with no_store_errors():
        await rate_limit(request, zone="export", identifier=current_user.id)  # audit #4 S4-03

        rows, _excluded = await _fetch_intersection(
            db, str(current_user.id), body.record_types, body.counties, EXPORT_CAP,
            body.lookback_days, body.filing_from, body.filing_to,
        )
        if len(rows) >= EXPORT_CAP:
            _logger.warning(
                "Intersection export hit EXPORT_CAP=%d for user %s (types=%s) — truncated",
                EXPORT_CAP, current_user.id, body.record_types,
            )

        types_slug = "_".join(body.record_types)[:60]
        return _segment_csv_response(
            rows, f"bridgeleads_overlap_{types_slug}", str(current_user.id)
        )


async def _fetch_union(
    db: AsyncSession,
    user_id: str,
    record_types: list[str],
    counties: list[str] | None,
    limit: int,
    lookback_days: int | None = None,
    filing_from: date | None = None,
    filing_to: date | None = None,
) -> tuple[list, int]:
    """Return (one representative deduped lead per bucket across `record_types`,
    excluded_no_date_count).

    Inclusive: strong rows deduped by property_key, weak by dedup_hash, neither
    kept as singletons — no lead dropped. Optional filing-date window via the
    same `_UNION_SQL` (predicates no-op when no window). `db` is RLS-bound.
    """
    ff, ft, require_date = _resolve_filing_window(lookback_days, filing_from, filing_to)
    # Freeze today (UTC) for the whole request so the hard tax cap never drifts.
    today = datetime.now(UTC).date()
    params: dict = {
        "uid": user_id,
        "types": record_types,
        "limit": limit,
        "filing_from": ff,
        "filing_to": ft,
        "require_date": require_date,
        # Hard 18-month tax-delinquent cap — bound for the tax_cap_sql fragment.
        TAX_CAP_BIND: tax_cap_min_year(today),
    }
    county_clause = ""
    if counties:
        county_clause = "AND sc.county = ANY(:counties)"
        params["counties"] = counties

    sql = text(_UNION_SQL.format(county_clause=county_clause))
    result = await db.execute(sql, params)
    rows = _decrypt_pii_rows(result.fetchall())
    excluded = (
        await _count_excluded_no_date(
            db, user_id, record_types, counties, require_property_key=False, today=today
        )
        if require_date
        else 0
    )
    return rows, excluded


def _owner_pending(r) -> bool:
    """The shown (representative) row is a King tax lead still waiting on its owner."""
    return is_king_tax(r.county, r.record_type) and owner_name_pending(
        r.party_name, r.parcel_id,
        {k: getattr(r, k) for k in
         ("owner_lookup_outcome", "owner_recovery_outcome", "owner_recovery_attempts")})


def _union_rows(rows: list) -> list[SegmentLeadRow]:
    return [
        SegmentLeadRow(
            id=str(r.id),
            date_recorded=r.date_recorded,
            party_name=r.party_name,
            parcel_id=r.parcel_id,
            property_address=r.property_address,
            mailing_address=r.mailing_address,
            county=r.county,
            state=r.state,
            phone=r.phone,
            phone_type=r.phone_type,
            email=r.email,
            matched_record_types=list(r.matched_record_types or []),
            overlap_count=r.overlap_count,
            date_is_auction_date=bool(r.date_is_auction_date),
            identity_strength=r.identity_strength,
            owner_name_pending=_owner_pending(r),
        )
        for r in rows
    ]


@router.post("/union", response_model=SegmentUnionResponse)
async def union_preview(
    body: SegmentUnionRequest,
    request: Request,
    response: Response,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> SegmentUnionResponse:
    """JSON preview of the combined ('union') deduped lead set, capped at
    PREVIEW_CAP. Inclusive — each row carries its identity_strength."""
    with no_store_errors():
        # Contacts in the body: no cache may keep it (errors: no_store_errors()).
        response.headers["Cache-Control"] = "no-store"
        await rate_limit(request, zone="general", identifier=current_user.id)

        rows, excluded_no_date = await _fetch_union(
            db, str(current_user.id), body.record_types, body.counties, PREVIEW_CAP + 1,
            body.lookback_days, body.filing_from, body.filing_to,
        )
        truncated = len(rows) > PREVIEW_CAP
        rows = rows[:PREVIEW_CAP]

        return SegmentUnionResponse(
            record_types=body.record_types,
            counties=body.counties,
            lead_count=len(rows),
            truncated=truncated,
            excluded_no_date_count=excluded_no_date,
            rows=_union_rows(rows),
        )


@router.post("/union/export")
async def union_export(
    body: SegmentUnionRequest,
    request: Request,
    current_user: CurrentUser,
    db: AsyncSession = Depends(get_rls_db),
) -> Response:
    """CSV export of the combined ('union') deduped lead set. Adds an
    identity_strength column (strong|weak). CSV-injection sanitized."""
    with no_store_errors():
        await rate_limit(request, zone="export", identifier=current_user.id)  # audit #4 S4-03

        rows, _excluded = await _fetch_union(
            db, str(current_user.id), body.record_types, body.counties, EXPORT_CAP,
            body.lookback_days, body.filing_from, body.filing_to,
        )
        if len(rows) >= EXPORT_CAP:
            _logger.warning(
                "Union export hit EXPORT_CAP=%d for user %s (types=%s) — truncated",
                EXPORT_CAP, current_user.id, body.record_types,
            )

        types_slug = "_".join(body.record_types)[:60]
        return _segment_csv_response(
            rows, f"bridgeleads_combined_{types_slug}", str(current_user.id)
        )
