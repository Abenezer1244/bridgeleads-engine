"""King County (WA) — Tax Delinquent scraper via Socrata Open Data API.

Source: King County Open Data — "Delinquent Taxes" dataset (Socrata id dsv3-ct3e
on data.kingcounty.gov). EVERY row in this dataset is an unpaid (delinquent)
receivable line — the dataset is pre-filtered to delinquent items. A single
parcel has MULTIPLE rows: one per charge type per bill year.

`receivable_type` is the CHARGE CATEGORY, not a delinquency flag. Decoded from
King's own dictionary (dataset dyps-vajd, "Real Property Tax Receivable
Attributes Descriptions"): R=Real Property Levy, N=Noxious Weed, V=Conservation
District, U=Surface Water Mgmt, X=Surface Water Bond, E=Fire District, F=Forest
Patrol, D=Drainage District, I=Irrigation District, C=Personal Property Certified
to Real, O=Omitted Levy, W=Open Space/Timber Withdrawal — all PRINCIPAL charges
billed on the property-tax bill — and A=Abatement (a credit/adjustment, NOT money
owed; rows show huge billed / $0 paid and MUST be excluded).

Total delinquent owed for a parcel = SUM(billed - paid) across all its included
charge lines, across all its delinquent years. This MATCHES Snohomish's
methodology (sum the balance across a parcel's delinquent years), so the
platform-wide "amount owed" filter means the same thing in both counties.

⚠️ HISTORY: a prior version filtered `receivable_type='D'`, mis-reading D as
"Delinquent" — it captured ~0.6% of delinquent parcels and reported a tiny
drainage line instead of the real balance. This file replaces that logic.

No penalty/interest is exposed by this dataset (King computes those at payment
time), so the figure is PRINCIPAL ONLY — label it "Total Delinquent Tax Balance
(principal only, excludes penalties & interest)". No browser automation — pure
HTTP GET. Owner name + address are enriched downstream via GIS + eRealProperty.
"""

import random
import re
import time
from collections import defaultdict
from datetime import UTC, date, datetime
from decimal import Decimal

import requests

from src.api.middleware.security import add_scrape_domain
from src.api.tax_filters import TAX_CAP_EXEMPT_SOURCES, tax_cap_min_year
from src.config import settings
from src.scrapers import king_tax_state as tax
from src.scrapers.base_scraper import BridgeScraper, ScrapedRecord
from src.scrapers.reliability import TransientScrapeError
from src.utils.logger import setup_logger
from src.utils.safe_http import safe_get

_logger = setup_logger("scraper.king_wa_tax_delinquent")

_API_URL = "https://data.kingcounty.gov/resource/dsv3-ct3e.json"
# When the county last republished the rows: the only date the balances can carry.
_META_URL = "https://data.kingcounty.gov/api/views/dsv3-ct3e.json"
_HEADERS = {"User-Agent": "Mozilla/5.0 BridgeLeads/1.0"}
_SOURCE = tax.SOURCE

add_scrape_domain("data.kingcounty.gov")

# The Socrata source has no owner column, so a tax row ships with this synthetic
# party_name until enrichment (eRealProperty) swaps in the real owner. The
# producer (`tax_placeholder_party`) and the matcher (`is_tax_placeholder_party`,
# used by the enrichment overwrite gate) MUST stay in sync — keep them together.
_TAX_PLACEHOLDER_PREFIX = "Tax Delinquent"
# Exact shape of `tax_placeholder_party` output: prefix, a "$<amount>" clause, and
# a closing "(Parcel <id>)". Requiring the dollar amount stops a real owner name
# that merely starts with the prefix from being matched. The separator is `.*?`
# (not the literal em dash) so source/DB encoding of the dash can never break it.
_TAX_PLACEHOLDER_RE = re.compile(
    r"^Tax Delinquent\b.*?\$[\d,]+ owed \(Parcel [^)]+\)$"
)


def tax_placeholder_party(amount: Decimal, parcel: str) -> str:
    """Synthetic party_name for a King tax-delinquent row (no owner at scrape)."""
    return f"{_TAX_PLACEHOLDER_PREFIX} — ${amount:,.0f} owed (Parcel {parcel})"


def is_tax_placeholder_party(party_name: str | None) -> bool:
    """True iff party_name is the placeholder `tax_placeholder_party` produces.

    Anchored full-shape match (prefix + "$amount" + "(Parcel id)"), so a real
    owner name that happens to start with "Tax Delinquent" is never clobbered.
    """
    return bool(_TAX_PLACEHOLDER_RE.match(party_name or ""))


def is_parcel_legal_placeholder(legal_description: str | None, parcel_id: str | None) -> bool:
    """True iff legal_description is the parcel-number stand-in this scraper sets.

    The King Socrata tax feed has no legal description (it's a tax-receivable roll),
    so `scrape()` stores the parcel number in `legal_description` as a placeholder
    (`rec.legal_description = parcel`). A real legal description is then available
    from eRealProperty enrichment. This predicate gates that overwrite: only a row
    whose legal_description is STILL just its own parcel is eligible to be replaced,
    so a real legal description is never clobbered (mirrors the party_name gate).
    """
    if not legal_description or not parcel_id:
        return False
    p = parcel_id.strip()
    # Require a non-empty parcel so whitespace-only values ("   ") don't collapse
    # to "" == "" and falsely report a stand-in.
    return bool(p) and legal_description.strip() == p

# Charge types whose (billed - paid) is real principal owed on the tax bill.
# Allowlist (fail-closed for money): anything NOT here and NOT abatement is an
# UNKNOWN code → excluded from the sum + alerted, never silently summed.
_CHARGE_TYPES_INCLUDED = frozenset({
    "R",  # Real Property Levy (main tax)
    "N",  # Noxious Weed Assessment
    "V",  # Conservation District fee
    "U",  # Surface Water Management fee
    "X",  # Surface Water Bond fee
    "E",  # Fire District fee
    "F",  # Forest Patrol Assessment
    "D",  # Drainage Benefit Assessment
    "I",  # Irrigation District fee
    "C",  # Personal Property Certified to Real
    "O",  # Real Property Omitted Levy
    "W",  # Open Space / Timber Withdrawal
})
_CHARGE_TYPE_ABATEMENT = "A"  # credit/adjustment — EXCLUDE from owed sum

# King real-property tax account = 12 numeric digits; parcel = first 10
# (Major 6 + Minor 4). Reject anything else (malformed / personal property).
_ACCOUNT_LEN = 12
_PARCEL_LEN = 10

# delinquent_amount is bounded by the Result column / filter contract.
_AMOUNT_MAX = Decimal("99999999.99")

_PAGE_SIZE = 5000

# Structural-canary threshold: only a scan of at least this many rows that emits
# 0 parcels is worth interrogating (a tiny scan legitimately yields nothing).
_CANARY_MIN_ROWS = 100

# Per-page fetch retries for transient Socrata failures (read timeout / 429 /
# 5xx). Backoff seconds, indexed by attempt; jittered to desync shared-IP retries.
_RETRY_BACKOFF = (1, 3, 7)
# Whole-scan budget, under the worker's 30-minute scrape timeout (tasks.py), which
# cannot fire while a synchronous fetch blocks the event loop.
_SCAN_BUDGET_S = 25 * 60
_RETRY_STATUS = frozenset({429, 500, 502, 503, 504})


def is_parse_break(stats: dict, n_emitted: int) -> bool:
    """True iff a 0-parcel result indicates a parse/source break, not a business empty.

    Structural canary (Codex-reviewed funnel). Only meaningful when the scan
    emitted nothing from a sizeable row set; returns False otherwise. RAISE-worthy
    when:
      * ``aggregated_parcels == 0`` — rows were scanned but NONE parsed into a
        candidate parcel, i.e. every row hit a row-level gate (malformed account,
        abatement, unknown charge type). That is schema/format drift.
      * every candidate overflowed (``overflow == aggregated_parcels > 0``) — an
        absurd-value wipeout that signals a unit change or corrupted parse.
    A zero explained by DOCUMENTED business filters (all candidates net-not-owed
    and/or past the recency cap) is legitimate and returns False — crashing on it
    is the bug that failed every King scrape before the cap exemption.
    """
    if n_emitted or stats.get("total_rows", 0) < _CANARY_MIN_ROWS:
        return False
    aggregated = stats.get("aggregated_parcels", 0)
    all_overflowed = aggregated > 0 and stats.get("overflow", 0) == aggregated
    # Nothing emitted while amounts were unreadable: a decode/format break that a
    # business filter does not explain (X1).
    unreadable = stats.get("quarantined_amount_parcels", 0) > 0
    # Every charge in the window was read and is simply not due yet (a January run).
    nothing_parsed = aggregated == 0 and not stats.get("not_yet_due_in_window", 0)
    return nothing_parsed or all_overflowed or unreadable


def _page_params(where: str, offset: int) -> dict:
    """Socrata query params for one page.

    Orders by ``:id`` — the dataset's unique, indexed system row id. This is the
    only stable key for ``$offset`` paging here: the previous
    ``account_number,bill_year`` order is NON-unique (a parcel has many
    same-account/year charge lines), so ties reorder at page boundaries and
    ``$offset`` can skip or duplicate the exact rows being summed — undercounting,
    overcounting, or flipping a parcel across the owed>0 threshold. ``:id`` is
    unique + indexed → correct paging AND ~24x faster (no server-side sort of the
    filtered set). Aggregation is order-independent (parcel-keyed over the full
    stream), so row order never affects the emitted records.
    """
    return {
        "$where": where,
        "$order": ":id",
        "$limit": _PAGE_SIZE,
        "$offset": offset,
    }


def _is_retryable(exc: Exception) -> bool:
    """True for transient HTTP failures worth re-attempting (read timeout /
    connection drop / 429 / 5xx); False for SSRF (ValueError) and non-transient
    4xx (bad query / forbidden), which a retry can't fix."""
    if isinstance(exc, (requests.exceptions.Timeout, requests.exceptions.ConnectionError)):
        return True
    if isinstance(exc, requests.exceptions.HTTPError) and exc.response is not None:
        return exc.response.status_code in _RETRY_STATUS
    return False


def _parse_cents(raw) -> int | None:
    """Parse a Socrata zero-padded cent string to an int (cents), else None.

    Money is summed in integer cents end-to-end (never float) to avoid drift.
    """
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    neg = s.startswith("-")
    if neg:
        s = s[1:]
    if not s.isdigit():
        return None
    v = int(s)
    return -v if neg else v


def aggregate_delinquent_rows(
    rows, *, start_year: int, effective_end_year: int, cap_min_year: int | None = None,
    as_of: date | None = None, foreclosure=None,
) -> tuple[list[ScrapedRecord], dict]:
    """Aggregate raw Socrata rows into one ScrapedRecord per delinquent parcel.

    Pure (no I/O) so it is unit-testable — ``rows`` is any iterable of row dicts
    (a live paginating generator in prod, a plain list in tests). Accumulates
    fully before emitting: a parcel's charge lines span API pages, so NOTHING is
    emitted mid-stream.

    SELECTION vs TOTALS are deliberately independent:
      * ``start_year``..``effective_end_year`` is the SELECTION window — a parcel
        is emitted only if it has a delinquent charge line somewhere inside it.
      * Its ``delinquent_amount`` and ``bill_year`` are computed over ALL of its
        delinquent years through ``effective_end_year``, window or not.
    Feeding rows only from inside the window therefore UNDERSTATES the balance and
    reports a too-recent oldest year; the caller must query with an upper bound
    only. Years after ``effective_end_year`` are ignored (not yet billed).

    ``cap_min_year`` enforces the 18-month product cap: a parcel is DROPPED when
    its oldest delinquent year (``bill_year``) is older than this year. ``None``
    (the default) disables the cap, keeping the function pure for callers/tests
    that don't want it; the scraper passes ``tax_cap_min_year(today)``. NOTE this
    now compares against the parcel's TRUE oldest year rather than a
    window-clipped one, so a capped caller drops strictly more parcels — correct,
    and inert for King, which is cap-exempt (TAX_CAP_EXEMPT_SOURCES).

    Returns ``(records, stats)``. ``delinquent_amount`` for a parcel =
    SUM(billed - paid) over included charge types and ALL delinquent years,
    floored at 0 at the PARCEL total (not per line). ``bill_year`` = the oldest year that
    still owes money; a paid year never counts, however old its lines.

    ``as_of``: the day the county published these rows. A charge not past its due date then
    is not delinquent and stays out of the balance (king_tax_state.line_is_due). None (the
    date could not be read) judges due dates by today and stores no date.
    ``foreclosure``: the county's current action (ForeclosureAction), or None when it was
    not read; only it can put a parcel in foreclosure.
    """
    agg: dict[str, dict] = {}
    stats = {
        "total_rows": 0,
        "skipped_malformed_acct": 0,
        "abatement_rows": 0,
        "abatement_nonzero": 0,
        "unknown_type_rows": 0,
        "unknown_codes": set(),
        # Candidate parcels formed from >=1 INCLUDED charge line (before the
        # positive-balance / overflow / cap drops). The canary uses this to tell a
        # true parse/source break (rows scanned but NOTHING parsed -> 0 candidates)
        # from a legitimate business-empty (candidates existed but were filtered).
        "aggregated_parcels": 0,
        "net_zero_parcels": 0,  # candidate dropped: net (billed-paid) <= 0
        "overflow": 0,
        "capped_out": 0,
        # Candidate dropped: delinquent, but only in years OUTSIDE the requested
        # window. Its rows were still read (they are what makes the totals of an
        # in-window parcel correct), it simply is not a lead for this job.
        "out_of_window": 0,
        # Parcels with an included charge line whose amount could not be read: never
        # emitted, since its balance would be short by that line (X1).
        "quarantined_amount_parcels": 0,
        "not_yet_due_rows": 0,
        "not_yet_due_in_window": 0,
    }
    due_on = as_of or datetime.now(tax.COUNTY_TZ).date()
    not_due_cents: dict[str, int] = defaultdict(int)
    bad_amount_parcels: set[str] = set()
    bad_in_window: set[str] = set()  # ...with an unreadable line inside the window

    for item in rows:
        stats["total_rows"] += 1
        acct = (item.get("account_number") or "").strip()
        # Real-property gate: 12 numeric digits only. Quarantine the rest
        # (personal property / malformed) — never collapse them into a fake parcel.
        if len(acct) != _ACCOUNT_LEN or not acct.isdigit():
            stats["skipped_malformed_acct"] += 1
            continue

        year_raw = (item.get("bill_year") or "").strip()
        if not year_raw.isdigit():
            stats["skipped_malformed_acct"] += 1
            continue
        year = int(year_raw)
        # Upper bound only. The requested window SELECTS which parcels are leads;
        # it must NOT truncate a selected parcel's balance or its oldest year.
        # Clipping the low side here understated delinquent_amount and reported a
        # too-recent oldest_tax_year for every parcel whose delinquency predates
        # the window (King's feed carries bill_year back to 2002; 3,569 of 17,297
        # accounts have a pre-2025 year). Future years are still excluded so a
        # not-yet-billed year can never inflate the balance.
        if year > effective_end_year:
            continue

        rtype = (item.get("receivable_type") or "").strip().upper()
        billed = _parse_cents(item.get("billed_amount"))
        paid = _parse_cents(item.get("paid_amount"))
        if billed is None or paid is None:
            stats["skipped_malformed_acct"] += 1
            if rtype in _CHARGE_TYPES_INCLUDED:
                bad_amount_parcels.add(acct[:_PARCEL_LEN])
                if year >= start_year:
                    bad_in_window.add(acct[:_PARCEL_LEN])
            continue
        owed_cents = billed - paid

        if rtype == _CHARGE_TYPE_ABATEMENT:
            stats["abatement_rows"] += 1
            if owed_cents != 0:
                stats["abatement_nonzero"] += 1
            continue  # abatement = credit, never summed as owed
        if rtype not in _CHARGE_TYPES_INCLUDED:
            stats["unknown_type_rows"] += 1
            stats["unknown_codes"].add(rtype)
            continue  # fail-closed: unknown code never enters the sum

        parcel = acct[:_PARCEL_LEN]
        if owed_cents > 0 and not tax.line_is_due(year, billed, paid, due_on):
            stats["not_yet_due_rows"] += 1
            stats["not_yet_due_in_window"] += year >= start_year
            not_due_cents[parcel] += owed_cents
            continue
        entry = agg.get(parcel)
        if entry is None:
            entry = {
                "owed_cents": 0,
                "by_type_cents": defaultdict(int),
                "by_year_cents": defaultdict(int),
                "accounts": set(),
                # Net (billed - paid) from the IN-WINDOW years only. Selection is
                # "owes money inside the window" — deliberately the same test the
                # pre-fix code applied to its (window-only) total, so this change
                # corrects the AMOUNT and the OLDEST YEAR without moving a single
                # parcel into or out of the lead set. Mere PRESENCE of an in-window
                # line is not enough: a line that nets to zero is a paid line, and
                # letting it select the parcel would make old debt resurrect a
                # parcel the previous behaviour (correctly) dropped.
                "in_window_cents": 0,
                # Whether the parcel has ANY included charge line inside the
                # window. Tracked separately from the net above so "fully paid
                # inside the window" (net_zero, a real candidate) stays
                # distinguishable from "no in-window activity at all"
                # (out_of_window, never a candidate) — they are different facts
                # and only the first should feed the candidate count.
                "in_window_lines": False,
            }
            agg[parcel] = entry
        entry["owed_cents"] += owed_cents
        if year >= start_year:
            entry["in_window_cents"] += owed_cents
            entry["in_window_lines"] = True
        entry["by_type_cents"][rtype] += owed_cents
        entry["by_year_cents"][year] += owed_cents
        entry["accounts"].add(acct)

    # Candidates = parcels that owe money INSIDE the requested window. Parcels that
    # exist in `agg` only because their pre-window lines were read (they are what
    # makes an in-window parcel's total correct) are NOT candidates. Counting them
    # here would blind the structural canary: during schema drift that breaks only
    # the current window's rows, stale historical rows would keep
    # `aggregated_parcels > 0` and `is_parse_break` would stay silent while the
    # whole current lead set silently vanished.
    stats["aggregated_parcels"] = sum(
        1 for e in agg.values() if e["in_window_lines"]
    )

    records: list[ScrapedRecord] = []
    # Parcels whose ONLY included lines were unreadable never reached `agg`. One
    # with an unreadable line inside the window may be a lead we cannot price, so it
    # is quarantined; one whose unreadable lines all predate the window could never
    # qualify and is ignored, so it cannot fail a legitimate empty scan.
    stats["quarantined_amount_parcels"] = len(bad_in_window - agg.keys())
    for parcel, entry in agg.items():
        # SELECTION, in two steps, so the lead set is EXACTLY what it was before
        # the full-history change — only the reported balance and oldest year move.
        # 1. No in-window charge line at all: the parcel was read only so that an
        #    in-window parcel's total could be correct. Never a lead here.
        # An unreadable IN-window line may be the very charge that selects it.
        if parcel in bad_in_window:
            stats["quarantined_amount_parcels"] += 1
            continue
        if not entry["in_window_lines"]:
            stats["out_of_window"] += 1
            continue
        # 2. In-window lines exist but net to nothing (fully paid / credit-offset).
        #    This is the SAME test the pre-fix code applied to its window-only
        #    total, so old debt can never resurrect a parcel that is square for the
        #    window the user asked about.
        if entry["in_window_cents"] <= 0:
            stats["net_zero_parcels"] += 1
            continue
        # Selected by readable in-window charges, but an older line is unreadable:
        # its balance would be short, so it is held back (after selection, so a
        # parcel that is square for the window stays a legitimate empty).
        if parcel in bad_amount_parcels:
            stats["quarantined_amount_parcels"] += 1
            continue
        # Floor at the PARCEL total (not per line) — preserves partial-payment /
        # credit math within the parcel before clamping. Pre-window credits can
        # still, in principle, cancel an in-window balance.
        total_cents = entry["owed_cents"]
        if total_cents <= 0:
            stats["net_zero_parcels"] += 1
            continue  # net not-owed across all years = not a lead
        amount = (Decimal(total_cents) / 100).quantize(Decimal("0.01"))
        if amount > _AMOUNT_MAX:
            stats["overflow"] += 1
            continue  # quarantine absurd values rather than truncate

        # Never empty: the parcel's net is positive, so some year's is.
        years_sorted = tax.unpaid_years(entry["by_year_cents"])
        bill_year = years_sorted[0]
        # 18-month product cap: drop the whole parcel if its OLDEST unpaid year is
        # further back than the cap allows (opt-in via cap_min_year; None = no cap).
        if cap_min_year is not None and bill_year < cap_min_year:
            stats["capped_out"] += 1
            continue

        rec = ScrapedRecord()
        rec.parcel_id = parcel
        # No owner name in the Socrata tax feed (and King redacts it from bulk
        # downloads). Leave party_name BLANK — honest "not provided" — rather than a
        # synthetic placeholder that reads as a fake name next to the real
        # property/tax data. The real owner name comes from skip-trace (address →
        # name + phone + email) or per-parcel eRealProperty enrichment. The
        # tax_placeholder_party/is_tax_placeholder_party helpers are kept ONLY so the
        # one-time clear-backfill can still recognize and null out historical rows.
        rec.party_name = None
        rec.legal_description = parcel
        # NO DATE. This source is a tax RECEIVABLE ROLL, not a recorder index: it
        # carries a bill YEAR and no filing/recording/delinquency date. The former
        # `01/01/<bill_year>` asserted an event on a specific January 1st that
        # never happened — a fabricated date under a "Date" header, which the
        # frontend already had to paper over with an em-dash and which still
        # reached the CSV export. The real signal is the bill year, surfaced
        # honestly as `oldest_tax_year` / `delinquent_bill_year`.
        rec.date_recorded = None
        rec.enrichment_data = {
            "source": _SOURCE,
            # Source-gated structured fields read by _extract_tax_fields.
            "delinquent_amount": str(amount),
            "bill_year": bill_year,
            "delinquent_years": years_sorted,
            "delinquent_year_count": len(years_sorted),
            "oldest_tax_year": bill_year,
            # Per-charge-type + per-year breakdown (council: keep line items for a
            # future tax-only facet; costs nothing, already parsed).
            "amount_by_charge_type": {
                t: str((Decimal(c) / 100).quantize(Decimal("0.01")))
                for t, c in sorted(entry["by_type_cents"].items())
            },
            "amount_by_year": {
                str(y): str((Decimal(c) / 100).quantize(Decimal("0.01")))
                for y, c in sorted(entry["by_year_cents"].items())
            },
            "account_numbers": sorted(entry["accounts"]),
            **tax.stored_fields(parcel, years_sorted, as_of=as_of, on=due_on, action=foreclosure),
            **({"not_yet_due_amount": str((Decimal(not_due_cents[parcel]) / 100).quantize(Decimal("0.01")))}
               if not_due_cents.get(parcel) else {}),
            "county": "king",
            "state": "WA",
        }
        records.append(rec)

    return records, stats


def recheck_balances(accounts: dict[str, list[str]]) -> dict[str, dict | None]:
    """What each parcel owes now, for a lead about to be delivered late: its fresh
    enrichment fields, or None when the county no longer lists anything past due.

    ``accounts``: parcel -> the tax accounts its balance was summed from. Raises when the
    county cannot be read whole; a lead is then not delivered, never delivered unchecked."""
    wanted = sorted({a for listed in accounts.values() for a in listed
                     if len(a) == _ACCOUNT_LEN and a.isdigit()})
    scraper = KingWATaxDelinquentScraper()
    scraper.scrape_warnings = []
    scraper._deadline = time.monotonic() + settings.DEFAULT_TIMEOUT * settings.MAX_RETRIES
    as_of = scraper._balance_date()
    if tax.balance_status(as_of, datetime.now(tax.COUNTY_TZ).date()) != tax.CURRENT:
        raise RuntimeError("King tax: no current balance date, so nothing can be confirmed as owed now")
    year = datetime.now(tax.COUNTY_TZ).year
    action = scraper._foreclosure_action()
    out: dict[str, dict | None] = dict.fromkeys(accounts)
    rows: list[dict] = []                        # summed together: one parcel's accounts may span two pages
    for i in range(0, len(wanted), 100):
        listed = ",".join(f"'{a}'" for a in wanted[i:i + 100])  # digits only, checked above
        rows.extend(scraper._iter_api_rows(f"account_number in ({listed}) AND bill_year<='{year}'"))
    records, stats = aggregate_delinquent_rows(
        rows, start_year=0, effective_end_year=year, as_of=as_of, foreclosure=action)
    if stats["quarantined_amount_parcels"] or stats["overflow"] or stats["unknown_type_rows"]:
        raise RuntimeError("King tax: a rechecked balance could not be read whole")
    out.update({r.parcel_id: r.enrichment_data for r in records if r.parcel_id in out})
    if wanted and not any(out.values()) and not scraper._fetch_page({"$limit": 1}, 0, 0):
        raise RuntimeError("King tax: the dataset is empty, so nothing is known to be paid")
    return out


class KingWATaxDelinquentScraper(BridgeScraper):
    """Scrapes King County delinquent-tax records from the Socrata open-data API.

    Returns one aggregated record per delinquent PARCEL: delinquent_amount =
    sum of (billed - paid) across all included charge lines and all delinquent
    years; bill_year = oldest delinquent year. No browser automation.
    """

    @classmethod
    def collection_scope(cls, record_type: str):
        """SHOW descriptor — King tax delinquency comes from a dataset, not docs."""
        from src.scrapers.doc_scope import dataset

        if record_type != "tax_delinquent":
            return None
        return dataset(
            "Collected from King County's delinquent-tax open dataset (Socrata); "
            "recorder document-type filtering is not used."
        )

    def __init__(self, record_type: str = "tax_delinquent"):
        super().__init__()
        # Monotonic deadline for the whole scan, set by scrape(). The fetches are
        # synchronous, so the worker's asyncio.wait_for cannot interrupt them (X2).
        self._deadline: float | None = None

    def _balance_date(self) -> date | None:
        """The county-local day the dataset was last republished, or None (warned)."""
        try:
            resp = safe_get(_META_URL, headers=_HEADERS, timeout=settings.DEFAULT_TIMEOUT,
                            deadline=self._deadline)
            resp.raise_for_status()
            as_of = datetime.fromtimestamp(int(resp.json()["rowsUpdatedAt"]), tax.COUNTY_TZ).date()
        except (requests.exceptions.RequestException, ValueError, KeyError, TypeError, OSError) as exc:
            _logger.warning("King tax: balance date unreadable: %s", str(exc)[:120])
            self.scrape_warnings.append(
                "The county did not say when these tax balances were last updated, so they "
                "carry no balance date.")
            return None
        today = datetime.now(tax.COUNTY_TZ).date()
        if tax.balance_status(as_of, today) != tax.CURRENT:
            self.scrape_warnings.append(
                f"The county last updated these tax balances on {as_of:%B %d, %Y}. Some may "
                "have been paid since.")
        return as_of

    def _foreclosure_action(self):
        """The county's current foreclosure filing, or None when it is off or unreadable."""
        if not settings.KING_TAX_FORECLOSURE_LIST_ENABLED:
            return None
        from src.scrapers.sources.king_tax_foreclosure import ForeclosureListError, fetch_action

        try:
            return fetch_action(deadline=self._deadline)
        except (requests.exceptions.RequestException, ForeclosureListError, ValueError) as exc:
            _logger.warning("King tax: foreclosure filing unreadable: %s", str(exc)[:160])
            self.scrape_warnings.append(
                "The county's tax foreclosure filing could not be read, so these results do "
                "not say which properties are in foreclosure.")
            return None

    def _fetch_page(self, params: dict, offset: int, page_num: int) -> list:
        """Fetch one Socrata page with bounded retries on transient failures.

        Retries read-timeout / 429 / 5xx with jittered backoff
        (settings.MAX_RETRIES attempts). A failure that survives all retries — or
        any non-transient error (SSRF ValueError, 4xx) — FAILS LOUD: a partial
        parcel set would ship an incomplete lead list the zero-parcel canary
        can't catch, so the job must fail rather than truncate.
        """
        last_exc: Exception | None = None
        for attempt in range(1, settings.MAX_RETRIES + 1):
            remaining = self._remaining(offset, page_num, last_exc)
            try:
                # S4: safe_http (SSRF defense-in-depth) — re-validates the fixed
                # HTTPS Socrata endpoint each attempt, disables ambient proxy,
                # refuses redirect-to-internal.
                resp = safe_get(_API_URL, params=params, headers=_HEADERS,
                                timeout=min(settings.DEFAULT_TIMEOUT, remaining),
                                deadline=self._deadline)
                resp.raise_for_status()
                return resp.json()
            except Exception as exc:
                last_exc = exc
                if attempt >= settings.MAX_RETRIES or not _is_retryable(exc):
                    break
                wait = _RETRY_BACKOFF[min(attempt - 1, len(_RETRY_BACKOFF) - 1)]
                wait += random.uniform(0, 0.5)  # jitter to desync shared-IP retries
                _logger.warning(
                    "King tax page fetch failed (offset=%d page=%d attempt=%d/%d): %s "
                    "— retrying in %.1fs",
                    offset, page_num + 1, attempt, settings.MAX_RETRIES,
                    str(exc)[:120], wait,
                )
                time.sleep(min(wait, self._remaining(offset, page_num, last_exc)))
        msg = (
            f"King tax delinquent: API page fetch failed at offset {offset} "
            f"(page {page_num + 1}) after {attempt} attempt(s) — "
            f"aborting to avoid a truncated result: {str(last_exc)[:120]}"
        )
        if _is_retryable(last_exc):
            # A Socrata outage (timeout / 429 / 502-504) usually clears within minutes:
            # let the worker re-run the whole job (bounded), never ship a partial set.
            raise TransientScrapeError(
                "king", "socrata", msg, record_type="tax_delinquent") from last_exc
        raise RuntimeError(msg) from last_exc

    def _remaining(self, offset: int, page_num: int,
                   last_exc: Exception | None = None) -> float:
        """Seconds left in the scan budget; raises once it is spent. No deadline
        (a direct call outside scrape) means the request timeout alone applies.
        Spent while retrying a Socrata outage, it stays transient like the outage's
        own final attempt; otherwise it is terminal."""
        if self._deadline is None:
            return float(settings.DEFAULT_TIMEOUT)
        left = self._deadline - time.monotonic()
        if left <= 0:
            msg = (
                f"King tax delinquent: scan exceeded its {_SCAN_BUDGET_S // 60}-minute "
                f"budget at offset {offset} (page {page_num + 1}); aborting rather than "
                "ship a partial parcel set"
            )
            if last_exc is not None and _is_retryable(last_exc):
                raise TransientScrapeError(
                    "king", "socrata", msg, record_type="tax_delinquent") from last_exc
            raise RuntimeError(msg)
        return left

    def _iter_api_rows(self, where: str):
        """Yield rows across all Socrata pages — a parcel's lines may span pages."""
        offset = 0
        page_num = 0
        while True:
            data = self._fetch_page(_page_params(where, offset), offset, page_num)
            if not data:
                break
            yield from data

            page_num += 1
            _logger.info("Fetched %d rows (page=%d, offset=%d)", len(data), page_num, offset)
            if self.on_progress:
                self.on_progress(page_num, 0, None, unit="page")

            if len(data) < _PAGE_SIZE:
                break
            offset += _PAGE_SIZE

    async def scrape(self, date_from: str, date_to: str) -> list[ScrapedRecord]:
        self.report_stage("searching")
        self._deadline = time.monotonic() + _SCAN_BUDGET_S
        # Published by the worker as job-log warnings (enrich._run_scraper).
        self.scrape_warnings: list[str] = []
        start_year = datetime.strptime(date_from, "%m/%d/%Y").year
        end_year = datetime.strptime(date_to, "%m/%d/%Y").year

        # INCLUDE the current year. King's dataset publishes ONLY delinquent
        # receivables, and in WA a missed first-half installment (due Apr 30)
        # accelerates the FULL year's tax to delinquent (RCW 84.56.020) — so a
        # current-year row here is a genuine, fresh, motivated-seller lead and its
        # full (billed - paid) is correctly delinquent, not a not-yet-due overstate.
        # (This differs from Snohomish, whose file lists ALL parcels and therefore
        # MUST exclude the current year to isolate the delinquent ones. The
        # cross-county AMOUNT definition stays identical — sum all charges per
        # parcel — only the delinquency-determination differs, by source shape.)
        # Cap at current_year so a future date_to can't pull not-yet-billed years.
        current_year = datetime.now().year
        effective_end = min(end_year, current_year)

        if effective_end < start_year:
            _logger.info(
                "King WA tax delinquent — requested %d-%d resolves to no billed "
                "years (current year=%d); nothing to scrape",
                start_year, end_year, current_year,
            )
            return []

        # UPPER BOUND ONLY. A parcel's charge lines from BEFORE the window are part
        # of what it owes and set its oldest delinquent year, so they must be
        # fetched and summed even though they do not, on their own, make it a lead.
        # `aggregate_delinquent_rows` applies the window as a SELECTION filter.
        # (A lower bound here silently understated the balance and reported a
        # too-recent oldest year for ~26% of a real King job's leads.)
        where = f"bill_year<='{effective_end}'"
        _logger.info(
            "King WA tax delinquent — leads delinquent in %d-%d; balances summed "
            "across all bill years through %d",
            start_year, effective_end, effective_end,
        )

        # 18-month recency cap. King is EXEMPT (user decision 2026-06-23): its
        # Socrata feed publishes only currently-unpaid receivables, so bill_year is
        # the levy year, not a delinquency-age signal, and the feed lags ~1.5yr — a
        # calendar cap would drop 100% of parcels. Driven by membership in
        # TAX_CAP_EXEMPT_SOURCES so ingestion and the query-side cap (tax_filters)
        # can never disagree. None disables the cap in aggregate_delinquent_rows.
        # Frozen UTC (matching tax_filters.build_tax_conditions) so it can't drift
        # mid-scrape for any non-exempt source.
        cap_min_year = (
            None if _SOURCE in TAX_CAP_EXEMPT_SOURCES
            else tax_cap_min_year(datetime.now(UTC).date())
        )

        records, stats = aggregate_delinquent_rows(
            self._iter_api_rows(where),
            start_year=start_year,
            effective_end_year=effective_end,
            cap_min_year=cap_min_year,
            as_of=self._balance_date(),
            foreclosure=self._foreclosure_action(),
        )

        _logger.info(
            "King WA tax delinquent complete — %d rows scanned, %d candidate parcels, "
            "%d emitted (%d malformed-acct skipped, %d abatement rows, %d unknown-type "
            "rows, %d net-zero, %d overflow, %d capped out, cap_min_year=%s)",
            stats["total_rows"], stats["aggregated_parcels"], len(records),
            stats["skipped_malformed_acct"], stats["abatement_rows"],
            stats["unknown_type_rows"], stats["net_zero_parcels"], stats["overflow"],
            stats["capped_out"], cap_min_year,
        )
        # Alerts (not silent): these signal a possible parse/decode/source change.
        if stats["quarantined_amount_parcels"]:
            n = stats["quarantined_amount_parcels"]
            self.scrape_warnings.append(
                f"{n:,} {'property was' if n == 1 else 'properties were'} left out of "
                "these results: the county's tax data for "
                f"{'it' if n == 1 else 'them'} could not be read, so the balance "
                "would have been wrong."
            )
            _logger.warning(
                "King tax delinquent: %d parcel(s) held back: a charge line's amount "
                "could not be read, so their balance would be short",
                stats["quarantined_amount_parcels"],
            )
        if stats["unknown_type_rows"]:
            _logger.warning(
                "King tax delinquent: %d rows with UNKNOWN receivable_type %s were "
                "EXCLUDED from owed sums — review King's receivable-type dictionary "
                "and update _CHARGE_TYPES_INCLUDED if these are real charges",
                stats["unknown_type_rows"], sorted(stats["unknown_codes"]),
            )
        if stats["abatement_nonzero"]:
            _logger.warning(
                "King tax delinquent: %d abatement (A) rows had nonzero (billed-paid) "
                "— expected ~0; possible parse/source anomaly, verify the dataset",
                stats["abatement_nonzero"],
            )
        if stats["overflow"]:
            _logger.warning(
                "King tax delinquent: %d parcels exceeded $%s and were quarantined",
                stats["overflow"], _AMOUNT_MAX,
            )
        # Structural canary (see is_parse_break): a sizeable scan that emits 0
        # parcels is a BUG only when nothing parsed into a candidate, or every
        # candidate was an absurd overflow — both signal a parse/gate break or a
        # source-format change. A zero from DOCUMENTED business filters (all
        # candidates net-not-owed and/or past the recency cap) is a legitimate
        # empty and must NOT crash the job — that false crash is exactly what
        # failed every King scrape pre-fix, when the cap dropped 100% of parcels.
        if is_parse_break(stats, len(records)):
            raise RuntimeError(
                f"King tax delinquent scanned {stats['total_rows']} rows but "
                f"produced {stats['aggregated_parcels']} candidate parcels "
                f"(overflow={stats['overflow']}, unreadable amounts="
                f"{stats['quarantined_amount_parcels']}) — likely a parse/gate bug or "
                f"source-format change"
            )
        if not records and stats["total_rows"] >= _CANARY_MIN_ROWS:
            _logger.warning(
                "King tax delinquent: %d rows scanned, %d candidate parcels, but 0 "
                "emitted — all removed by business filters (net-zero=%d, capped=%d, "
                "overflow=%d). Legitimate empty, not a parse error.",
                stats["total_rows"], stats["aggregated_parcels"],
                stats["net_zero_parcels"], stats["capped_out"], stats["overflow"],
            )

        if self.on_progress:
            # No unit denominator: this connector does one search, so "1 of 1"
            # would be a made-up 100% arriving the instant the run ends. The
            # record count is real and is what the Records tile reads.
            self.on_progress(0, 0, len(records))
        return records

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass
