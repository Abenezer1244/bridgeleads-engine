"""Trustee Sale ("Auction Leads") — record type ``trustee_sale``.

Turns the shared ``nts_notices`` auction-data cache into a deliverable lead list.
Unlike ``pre_foreclosure`` (which comes from the recorder index and gets auction
data *matched* on afterward by ``nts_matcher_task``), a ``trustee_sale`` lead IS a
published Notice of Trustee Sale — so its source is a single, known ``nts_notices``
row. Every lead therefore has a real auction date + amount owing by construction.

Only counties with an NTS crawler feeding the cache have data: Pierce (Tacoma Daily
Index), Snohomish (Snoho Tribune), King (Queen Anne News), Clark (The Columbian
classifieds), Asotin (Lewiston Tribune on nwmarket.com), Benton and Chelan (the county
recorder's own recorded notices; Chelan's are OCR'd and operator-reviewed) — mirrors
``nts_matcher_task.NTS_MATCH_COUNTIES``. A county with no
notices yields zero leads (the SELECT returns nothing), never an error.

DB-backed, not a portal: like ``snohomish_wa_pre_foreclosure`` / ``snohomish_wa_
tax_delinquent`` it overrides the Playwright lifecycle to no-ops and reads the DB
inside ``scrape()``. The worker (``_run_scraper``) only passes ``record_type`` to
the constructor — never ``county`` — so county identity lives on thin per-county
subclasses (the King-alias precedent), one allowlisted module for all three.

The scraper stashes the source notice id + auction fields in
``enrichment_data["nts_source"]``; the deterministic post-persist finalizer
(``trustee_sale_finalize``) reads that to populate ``results.auction_date`` /
``default_amount`` / ``nts_notice_id`` directly (keyed on the known notice id — no
fuzzy matching). See ``tasks/todo.md``.
"""
from __future__ import annotations

import hashlib
import re
from datetime import UTC, date, datetime, timedelta

from sqlalchemy import func, select

from src.db.models import NtsNotice
from src.db.session import system_sync_session
from src.scrapers.base_scraper import BridgeScraper, ScrapedRecord
from src.scrapers.enrichment.source_health import get_source_state
from src.scrapers.preforeclosure import strip_vesting_clause
from src.scrapers.reliability import ScraperExecutionError, SourceUnavailableError
from src.utils.lead_signals import auction_reference_date
from src.utils.logger import setup_logger

_logger = setup_logger("scraper.trustee_sale")

RECORD_TYPE = "trustee_sale"

# The generated results.date_recorded_parsed column (result_parse_filing_date) ONLY
# accepts M/D/YYYY; any other format (incl. ISO) parses to NULL and drops the row from
# date-windowed Lists/overlap + blanks its freshness signal.
_MDY_RE = re.compile(r"^\d{1,2}/\d{1,2}/\d{4}$")

# ── cache freshness ──────────────────────────────────────────────────────────
# This scraper only READS nts_notices; the daily NTS crawler fills it. A crawler
# that stops working leaves an empty or shrinking cache, and an empty result used
# to finish the job DONE with "0 leads", indistinguishable from a week with no
# trustee sales. The crawler now records a heartbeat (external_source_health,
# key below, status always 'healthy' so the source canary never probes it) after
# every run that actually READ its source, whether or not the issue held a sale.
_CRAWL_HEARTBEAT_PREFIX = "nts_crawl:"
# The crawler runs daily, so three missed days is a failing crawler, not a gap.
_CRAWL_STALE_AFTER = timedelta(days=3)
# Before a county's first heartbeat (e.g. right after this shipped) fall back to the
# newest fetched_at. That timestamp only moves on writes, so a sale-free issue does
# not move it: 15 days tolerates one empty weekly issue plus timing (Codex).
_CACHE_FALLBACK_STALE_AFTER = timedelta(days=15)


def nts_crawl_heartbeat_key(county: str) -> str:
    """external_source_health key for a county's NTS crawler heartbeat."""
    return f"{_CRAWL_HEARTBEAT_PREFIX}{county.strip().lower()}"


def cache_staleness_reason(
    last_crawl_success: datetime | None,
    last_fetched_at: datetime | None,
    now: datetime,
) -> str | None:
    """Why the county's NTS cache cannot be trusted right now, or None if fresh.

    Pure. The heartbeat wins when present; the fetched_at fallback is only for a
    county that has never recorded one.
    """
    if last_crawl_success is not None:
        age = now - last_crawl_success
        if age > _CRAWL_STALE_AFTER:
            return (
                f"the NTS crawler has not read its source since "
                f"{last_crawl_success.date().isoformat()} ({age.days} days)"
            )
        return None
    if last_fetched_at is None:
        return "the NTS cache has never been filled for this county"
    age = now - last_fetched_at
    if age > _CACHE_FALLBACK_STALE_AFTER:
        return (
            f"no NTS notice has been refreshed since "
            f"{last_fetched_at.date().isoformat()} ({age.days} days)"
        )
    return None

# NOTE: there is deliberately NO minimum-span floor. An earlier draft clamped a
# same-day/inverted window up to 7 days, which Codex correctly called another silent
# lead-loss mode — a malformed saved range or a date-helper regression would have
# quietly become "next week only". A non-positive span now falls back to the legacy
# behavior (every upcoming auction) and says so in the log.


def _filing_date_mdy(notice: NtsNotice) -> str | None:
    """A parseable M/D/YYYY filing date for ``date_recorded``.

    nts_notices.nod_date is a free-form parser string of unreliable format, so use it
    only when it already matches M/D/YYYY; otherwise fall back to the notice's real
    ``auction_date`` (a Date, always present — the scrape filters auction_date>=today)
    formatted M/D/YYYY.
    """
    nod = (notice.nod_date or "").strip()
    if _MDY_RE.match(nod):
        return nod
    d = notice.auction_date
    return f"{d.month}/{d.day}/{d.year}" if d else None


def _window_span_days(date_from: str | None, date_to: str | None) -> int | None:
    """The requested window's LENGTH in days, or None when there is no usable window.

    The job stores a resolved M/D/YYYY pair (src/workers/tasks_helpers/dates.py). Only
    the span is meaningful for trustee_sale — the absolute dates are backward-looking
    and would match nothing. Returns None (= no horizon, every upcoming auction) rather
    than guessing when either bound is missing or unparseable, so a malformed window can
    never silently shrink a user's results to zero.

    A zero or inverted span also returns None. Honoring it literally would deliver only
    auctions happening today, and clamping it to some floor would silently become "next
    week only" — both are lead loss dressed up as a filter. Falling back to the legacy
    all-upcoming behavior is the only option that cannot lose a lead (Codex).
    """
    a, b = _parse_mdy(date_from), _parse_mdy(date_to)
    if a is None or b is None:
        return None
    span = (b - a).days
    if span <= 0:
        _logger.warning(
            "trustee_sale: window %r..%r has a non-positive span — ignoring it and "
            "returning every upcoming auction", date_from, date_to,
        )
        return None
    return span


def _parse_mdy(value: str | None) -> date | None:
    if not value or not _MDY_RE.match(value.strip()):
        return None
    try:
        m, d, y = (int(p) for p in value.strip().split("/"))
        return date(y, m, d)
    except ValueError:
        return None


def _record_from_notice(notice: NtsNotice) -> ScrapedRecord:
    """Build a trustee_sale ScrapedRecord from one active nts_notices row.

    Auction data is carried in ``enrichment_data["nts_source"]`` (with the source
    notice id) so the finalizer can write the typed Result columns deterministically
    — the scraper never touches ``results`` and ScrapedRecord has no auction fields.
    """
    rec = ScrapedRecord()
    # grantor = the motivated owner; strip the legal vesting boilerplate the same way
    # the pre_foreclosure leads do so the name shows just the owner(s).
    rec.party_name = BridgeScraper.clean(strip_vesting_clause(notice.grantor))
    rec.property_address = notice.property_address
    rec.parcel_id = notice.parcel
    rec.doc_type = "Notice of Trustee Sale"
    rec.date_recorded = _filing_date_mdy(notice)
    # Per-notice identity as the within-job idempotency key (Result.raw_html_hash,
    # String(32)). _source_fingerprint excludes enrichment_data, so without this two
    # active notices on the same property/date with different TS#s would collide on
    # ON CONFLICT and the 2nd lead would be dropped (Codex P2). Stable across re-runs
    # (same source+ts_number), so a job re-run still no-op-conflicts idempotently.
    # NOTE: this only guards the within-job insert. CROSS-JOB billing dedup
    # (dedup_hash -> delivered_records) intentionally stays parcel|address for
    # trustee_sale too (product decision 2026-07-03), matching the whole app's "one
    # charge per property across all lists" model — so a property already delivered on
    # another list won't re-bill as an auction lead (its auction date/amount still
    # reaches that lead via the pre_foreclosure NTS matcher). trustee_sale dedups
    # EXACTLY like every other list (parcel|address), no more aggressively — same-hash
    # siblings within a job collapse in finalize_trustee_sale_job (the shared cross-job
    # scan alone misses same-JOB siblings); cross-job is the existing delivered_records
    # claim. Do NOT make dedup notice- or parcel-only here without revisiting that decision.
    rec.raw_html_hash = hashlib.sha256(
        f"nts|{notice.source}|{notice.ts_number}".encode()
    ).hexdigest()[:32]
    _auction_iso = notice.auction_date.isoformat() if notice.auction_date else None
    rec.enrichment_data = {
        "source": notice.source,
        "county": notice.county,
        "state": notice.state,
        # nts_source is the finalizer's contract: notice_id is REQUIRED (fail-closed).
        "nts_source": {
            "notice_id": notice.id,
            "auction_date": _auction_iso,
            "default_amount": (
                str(notice.principal_owing) if notice.principal_owing is not None else None
            ),
            # Frozen with the amount it describes (migration 128); None = unknown.
            "amount_basis": notice.principal_owing_basis,
            "ts_number": notice.ts_number,
            "trustee": notice.trustee,
            "beneficiary": notice.beneficiary,
            "auction_time": notice.auction_time,
            "auction_location": notice.auction_location,
            "source": notice.source,
            "source_url": notice.source_url,
            # The address the notice printed, when property_address is the parcel's
            # current site address instead (migration 164); None otherwise.
            "address_on_notice": (
                notice.address_on_notice if notice.address_source == "assessor_situs" else None
            ),
        },
    }
    return rec


def _named_leads(records: list[ScrapedRecord], county: str) -> list[ScrapedRecord]:
    """The leads that name their owner. A notice whose grantor was not read is held,
    never delivered as an anonymous auction lead; it stays in nts_notices, so the
    pre_foreclosure matcher still dates that property's lead."""
    held = [r for r in records if not r.party_name]
    if held:
        _logger.warning(
            "trustee_sale %s: %d auction lead(s) held, no owner name read from the notice: parcels %s",
            county, len(held), ", ".join(r.parcel_id or "?" for r in held),
        )
    return [r for r in records if r.party_name]


class _TrusteeSaleScraper(BridgeScraper):
    """Base: read active, future-dated NTS notices for ``COUNTY`` into leads.

    Not registered directly — the county subclasses below carry ``COUNTY`` because
    the worker never passes county to the constructor.
    """

    COUNTY: str = ""  # lowercase county slug, set by subclass
    # Set when the county's cache source is known NOT to carry its trustee sales, so a
    # healthy crawler heartbeat cannot vouch for an empty list. The run fails with
    # this reason instead of reporting a zero (permanent: retrying cannot fix it).
    SOURCE_UNAVAILABLE: str | None = None

    def __init__(self, record_type: str = RECORD_TYPE) -> None:
        super().__init__()
        if not self.COUNTY:
            # A bare _TrusteeSaleScraper can't know its county — always a wiring bug.
            raise ValueError(
                "TrusteeSaleScraper requires a county subclass (COUNTY unset)"
            )

    @classmethod
    def collection_scope(cls, record_type: str):
        """SHOW descriptor — trustee_sale surfaces published Notice-of-Trustee-Sale only."""
        from src.scrapers.doc_scope import CollectionScope, DocTypeItem

        if record_type != RECORD_TYPE:
            return None
        return CollectionScope(
            kind="document_type",
            items=(DocTypeItem(label="Notice of Trustee Sale", exact=True),),
            note="Published trustee-sale auction notices (county legal newspaper).",
        )

    async def scrape(self, date_from: str, date_to: str) -> list[ScrapedRecord]:
        # Published by the worker as a job-log warning (enrich._run_scraper).
        self.scrape_warnings: list[str] = []
        # The requested window is applied FORWARD, by LENGTH (2026-09-03).
        #
        # nts_notices is a snapshot of UPCOMING sales and a lead's date_recorded is its
        # FUTURE auction date, so the window's absolute dates are always in the past and
        # applying them literally would drop every active sale. Previously both bounds
        # were discarded outright — which meant a job asking for 06/04..09/02 delivered a
        # row dated 9/4/2026 and the control the user set did nothing.
        #
        # So we keep the user's INTENT (how much data) and flip the DIRECTION: a 90-day
        # window means "auctions in the next 90 days". date_recorded then always falls
        # inside the window the user asked for, instead of provably outside it. An
        # unparseable/absent window keeps the old behavior (every upcoming auction).
        if self.SOURCE_UNAVAILABLE:
            raise SourceUnavailableError(
                self.COUNTY, "nts_cache", self.SOURCE_UNAVAILABLE, record_type=RECORD_TYPE,
            )
        self.report_stage("searching")
        today = auction_reference_date()   # county-local, not UTC — see lead_signals
        span = _window_span_days(date_from, date_to)
        horizon = today + timedelta(days=span) if span is not None else None

        with system_sync_session() as db:
            # Read under the cancellation lock, shared: an operator's address refresh
            # (exclusive) either sees this job running and refuses, or commits before
            # this read, so a run never delivers an address a refresh has since replaced
            # (Codex P1). Held only for this read transaction.
            from src.workers.nts_matcher_task import take_nts_cancel_lock_shared

            take_nts_cancel_lock_shared(db)
            conditions = [
                func.lower(NtsNotice.county) == self.COUNTY,
                NtsNotice.is_active.is_(True),
                # A privacy-withheld notice (132) is inactive too; never built from.
                NtsNotice.privacy_suppression_id.is_(None),
                NtsNotice.cancelled_at.is_(None),
                NtsNotice.auction_date.isnot(None),
                NtsNotice.auction_date >= today,
            ]
            if horizon is not None:
                conditions.append(NtsNotice.auction_date <= horizon)
            notices = (
                db.execute(
                    select(NtsNotice)
                    .where(*conditions)
                    .order_by(NtsNotice.auction_date.asc())
                )
                .scalars()
                .all()
            )
            # The horizon must never cost a lead SILENTLY (Codex High). Measured
            # 2026-09-03: every trustee_sale config runs rolling_90 and the furthest
            # auction anywhere is 29 days out, so nothing is excluded today — but a
            # shorter window on a longer-dated county would, and the operator has to be
            # able to see that rather than wonder where the leads went.
            # Freshness inputs, read in the same session. max(fetched_at) spans
            # inactive rows too: an expired history still proves the crawler ran.
            heartbeat = get_source_state(db, nts_crawl_heartbeat_key(self.COUNTY))
            last_fetched_at = db.execute(
                select(func.max(NtsNotice.fetched_at)).where(
                    func.lower(NtsNotice.county) == self.COUNTY
                )
            ).scalar_one()
            beyond = 0
            if horizon is not None:
                beyond = db.execute(
                    select(func.count()).select_from(NtsNotice).where(
                        *conditions[:-1], NtsNotice.auction_date > horizon
                    )
                ).scalar_one()
            source_gap = self._source_gap(db, datetime.now(UTC))
        _logger.info(
            "trustee_sale %s: auctions %s..%s (%s) -> %d notice(s)",
            self.COUNTY, today, horizon or "no horizon",
            f"{span}d forward window" if span is not None else "full upcoming",
            len(notices),
        )
        if beyond:
            _logger.warning(
                "trustee_sale %s: %d active auction(s) fall BEYOND the %dd window "
                "(after %s) and were excluded — widen the scrape window to include them",
                self.COUNTY, beyond, span, horizon,
            )

        records = _named_leads([_record_from_notice(n) for n in notices], self.COUNTY)
        unread = cache_staleness_reason(
            (heartbeat or {}).get("last_success_at"), last_fetched_at, datetime.now(UTC)
        )
        stale = unread or source_gap
        if stale and not records:
            # An empty result from a cache nobody is refreshing is not "no sales".
            raise ScraperExecutionError(
                self.COUNTY, "nts_cache",
                f"0 auction leads, and {stale}. Refusing to report an empty list "
                "that may only mean the crawler is failing",
                record_type=RECORD_TYPE,
                # Not read lately, or read and waiting for a person: different jobs to do.
                health_state="source_unavailable" if unread else "data_quality_failure",
            )
        if stale:
            # Real upcoming sales are still worth delivering; say the list may be short,
            # to the customer too (the detailed reason stays in the worker log).
            self.scrape_warnings.append(
                "Some upcoming trustee sales may be missing from these results: "
                "our copy of the legal notices was not refreshed on schedule."
            )
            _logger.warning(
                "trustee_sale %s: delivering %d notice(s) from a stale cache: %s",
                self.COUNTY, len(records), stale,
            )
        if not records:
            _logger.warning(
                "trustee_sale %s: 0 active future-dated NTS notices (no auction leads this run)",
                self.COUNTY,
            )
        _logger.info(
            "trustee_sale %s complete — %d active notices → %d auction leads",
            self.COUNTY,
            len(notices),
            len(records),
        )
        if self.on_progress:
            # No unit denominator: this connector does one search, so "1 of 1"
            # would be a made-up 100% arriving the instant the run ends. The
            # record count is real and is what the Records tile reads.
            self.on_progress(0, 0, len(records))
        return records

    def _source_gap(self, db, now: datetime) -> str | None:
        """Why this county's cache is known to lack notices its source holds, beyond
        crawl freshness, or None. Counties whose crawl writes notices directly have none."""
        return None

    async def __aenter__(self) -> _TrusteeSaleScraper:
        return self

    async def __aexit__(self, *args) -> None:
        pass


class PierceWATrusteeSaleScraper(_TrusteeSaleScraper):
    """Pierce County (WA) auction leads — Tacoma Daily Index NTS cache."""

    COUNTY = "pierce"


class SnohomishWATrusteeSaleScraper(_TrusteeSaleScraper):
    """Snohomish County (WA) auction leads — Snohomish County Tribune NTS cache."""

    COUNTY = "snohomish"


class KingWATrusteeSaleScraper(_TrusteeSaleScraper):
    """King County (WA) auction leads — Queen Anne & Magnolia News NTS cache."""

    COUNTY = "king"


class ClarkWATrusteeSaleScraper(_TrusteeSaleScraper):
    """Clark County (WA) auction leads — on hold (owner decision 2026-11-14).

    The Columbian classifieds carry almost no Clark trustee sales (2 ever, last
    2026-07-28; 0 of 21 live ads on 2026-11-14) while the recorder records ~29 a
    month, so its cache cannot prove "no sales". Clark notices come back through the
    recorder images + OCR review pipeline (tasks/clark-wa-seven.md)."""

    COUNTY = "clark"
    SOURCE_UNAVAILABLE = (
        "Auction leads for Clark County are temporarily unavailable: the current "
        "notice source does not carry Clark trustee sales. No leads were charged."
    )


class BentonWATrusteeSaleScraper(_TrusteeSaleScraper):
    """Benton County (WA) auction leads — notices read off the county recorder's own
    recorded images (src/scrapers/sources/nts_benton_crawl.py), not a newspaper."""

    COUNTY = "benton"

    @classmethod
    def collection_scope(cls, record_type: str):
        from src.scrapers.doc_scope import CollectionScope, DocTypeItem

        if record_type != RECORD_TYPE:
            return None
        return CollectionScope(
            kind="document_type",
            items=(DocTypeItem(label="Notice of Trustee Sale", exact=True),),
            note="Recorded trustee-sale notices read from the Benton County Auditor's recorded documents.",
        )


class DouglasWATrusteeSaleScraper(_TrusteeSaleScraper):
    """Douglas County (WA) auction leads — the sale date the recorder typed into each
    recorded notice's free detail page (src/scrapers/sources/nts_douglas_recorder.py);
    the recorded images themselves are sold, not read."""

    COUNTY = "douglas"

    @classmethod
    def collection_scope(cls, record_type: str):
        from src.scrapers.doc_scope import CollectionScope, DocTypeItem

        if record_type != RECORD_TYPE:
            return None
        return CollectionScope(
            kind="document_type",
            items=(DocTypeItem(label="Notice of Trustee Sale", exact=True),),
            note="Recorded trustee-sale notices from the Douglas County Auditor's recording index.",
        )


class ChelanWATrusteeSaleScraper(_TrusteeSaleScraper):
    """Chelan County (WA) auction leads — recorded notices (scan-only, OCR'd), each one
    checked by an operator against its recorded image before it is a notice
    (nts_crawler.approve_recorder_document), not a newspaper."""

    COUNTY = "chelan"

    def _source_gap(self, db, now: datetime) -> str | None:
        # A recording not yet reviewed (or not readable) is a sale missing from the cache,
        # however fresh the crawl is (Codex): checked here, at delivery time.
        from src.workers.nts_crawler import chelan_unresolved_reason

        return chelan_unresolved_reason(db, now)

    @classmethod
    def collection_scope(cls, record_type: str):
        from src.scrapers.doc_scope import CollectionScope, DocTypeItem

        if record_type != RECORD_TYPE:
            return None
        return CollectionScope(
            kind="document_type",
            items=(DocTypeItem(label="Notice of Trustee Sale", exact=True),),
            note="Recorded trustee-sale notices from the Chelan County Auditor's recorded documents, "
                 "each reviewed against its recorded image.",
        )


class CowlitzWATrusteeSaleScraper(_TrusteeSaleScraper):
    """Cowlitz County (WA) auction leads: recorded notices (CCITT scans from the
    Laserfiche viewer, OCR'd), each one checked by an operator against its recorded
    image before it is a notice (nts_crawler.approve_recorder_document)."""

    COUNTY = "cowlitz"

    def _source_gap(self, db, now: datetime) -> str | None:
        # A recording not yet reviewed (or not readable) is a sale missing from the cache,
        # however fresh the crawl is: checked here, at delivery time (as Chelan).
        from src.workers.nts_crawler import recorder_unresolved_reason

        return recorder_unresolved_reason(db, now, "cowlitz")

    @classmethod
    def collection_scope(cls, record_type: str):
        from src.scrapers.doc_scope import CollectionScope, DocTypeItem

        if record_type != RECORD_TYPE:
            return None
        return CollectionScope(
            kind="document_type",
            items=(DocTypeItem(label="Notice of Trustee Sale", exact=True),),
            note="Recorded trustee-sale notices from the Cowlitz County Auditor's recorded documents, "
                 "each reviewed against its recorded image.",
        )


class AsotinWATrusteeSaleScraper(_TrusteeSaleScraper):
    """Asotin County (WA) auction leads — Lewiston Tribune (nwmarket.com) NTS cache."""

    COUNTY = "asotin"
