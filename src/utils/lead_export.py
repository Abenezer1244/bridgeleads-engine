"""Canonical lead-CSV export — ONE dialer-ready format for every export path.

Both the in-app live download (src/api/routes/jobs.py) and the scheduled/emailed
R2 export (src/utils/data_exporter.py) build their CSV through this module, so the
two outputs can't drift (they used to: the download had dialer-ready split columns
while the scheduled export had a stale set). DataExporter owns file/R2 I/O; this
module owns lead-CSV SEMANTICS (columns, phone normalization, name/address split,
sanitization).

The DNC/TCPA disclaimer is deliberately NOT in the CSV — a `#` line is still a row
to many dialer importers (garbage contact). The notice lives in the delivery email
body + the download UI instead (placement is not compliance — the real obligation
is DNC-registry scrubbing + records, which is the dialer/process layer).

Input is duck-typed: each record may be an ORM object (attribute access) OR a dict
(scheduled exports hand dict lists). Secondary contacts are read from EITHER the
`phones`/`emails` arrays OR already-flattened `phone_2`/`email_2` keys, so dict
exports never silently drop them.
"""
import csv
from collections.abc import Iterable
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from src.api.middleware.security import sanitize_for_csv
from src.config.constants import NTS_SOURCES_WITHOUT_AMOUNT, record_type_label
from src.scrapers.king_tax_state import SHOWN as TAX_BALANCE_COLUMNS
from src.scrapers.king_tax_state import shown_fields as tax_balance_fields
from src.utils.lead_formatting import (
    NAME_ORDER_COMMA_ONLY,
    NAME_ORDER_NATURAL,
    NAME_ORDER_RECORDER,
    normalize_phone_for_dialer,
    parse_property_for_display,
    split_first_person,
)
from src.utils.lead_signals import auction_reference_date, derive_signals
from src.utils.located_parcel import located_parcel_id, parcel_source_label
from src.utils.owner_basis import owner_name_basis
from src.utils.owner_pending import is_king_run
from src.utils.source_dates import is_auction_date_fallback

# Canonical column order. Existing reference/legacy columns first, dialer-import
# split columns + enrichment passthrough appended at END (backward-compatible for
# header-mapped consumers — old importers keep working, new columns are extra).
LEAD_CSV_COLUMNS: list[str] = [
    "date_recorded", "party_name", "heirs", "parcel_id",
    "property_address", "mailing_address", "legal_description", "doc_type",
    "delinquent_amount", "delinquent_bill_year",
    "phone", "phone_type", "email",
    "phone_2", "phone_3", "email_2", "email_3",
    "first_name", "last_name",
    "property_street", "property_city", "property_state", "property_zip",
    # Enrichment passthrough (2026-06-12, gap-analysis Tier 0): structured data
    # we already scrape into enrichment_data but never exported. Blank for record
    # types that don't carry the field (same convention as delinquent_amount).
    "assessed_value", "instrument_number",
    "code_violation_type", "code_violation_status",
    "code_violation_description", "code_violation_last_inspection",
    "tax_billed_amount", "tax_paid_amount", "tax_account_status",
    # Derived signals (Tier 0, src/utils/lead_signals.py): computed at export,
    # never stored. months_delinquent + wa_foreclosure_eligible are tax-only;
    # freshness_days + contactability_score apply to every record type.
    "months_delinquent", "wa_foreclosure_eligible",
    "freshness_days", "contactability_score",
    # Owner-location flags (Tier 0, migration 057): tri-state Yes/No/blank(unknown).
    # No property_state here — it already exists above as the dialer-split column.
    # (Those were the same value until migration 085: the split column now reads
    # the STORED property_state first and only falls back to parsing, so for a
    # street-only property_address they agree where it matters and the stored
    # value wins where the parse has nothing.)
    "absentee_owner", "out_of_state_owner", "owner_state",
    # NTS Tier 1 (migration 059): matched trustee-sale auction data (pre_foreclosure).
    # auction_date + default_amount are stored columns; trustee/ts# from
    # enrichment_data["nts"]; days_to_auction is the derived urgency clock.
    "auction_date", "days_to_auction", "default_amount", "trustee", "ts_number",
    # Probate honesty label (2026-06-23) — APPENDED at end (compatibility contract:
    # new columns are extra/appended so ordinal consumers of the existing fields do
    # not shift, Codex P2). Signal subtype set at insert: probate_death_inheritance
    # vs tod_living_owner_estate_planning vs nonprobate_transfer. Blank for non-probate.
    "lead_subtype",
    # Mailing-address split (2026-07-01, user request): same street/city/state/zip
    # split the property address already gets, for the owner's MAILING address
    # (direct-mail lists need it structured). Appended at END per this file's
    # backward-compat convention. Blank parts mean "couldn't parse confidently" —
    # the full mailing_address column above remains authoritative.
    "mailing_street", "mailing_city", "mailing_state", "mailing_zip",
    # Probate current-owner reconciliation (2026-07-04, user request): the King
    # Assessor's CURRENT owner/taxpayer vs the deceased party_name. Display-only —
    # current_owner is who holds title NOW (often an heir/trust); title_status is a
    # humble scan aid ("Different owner on title" / "Held by trust or entity" / blank).
    # King probate/death only; blank elsewhere. Appended at END (back-compat).
    "current_owner", "title_status",
    # Located parcel provenance (2026-09-14): set when parcel_id was filled from a
    # county parcel-map match because the source had no parcel number. Appended at END.
    "parcel_source",
    # What default_amount is (2026-11-06, migration 128): "Principal" only when the
    # notice labels it so, else "Amount stated in notice" (an unlabelled total, or a
    # figure read before the type was recorded). Blank without an amount. Appended at END.
    "default_amount_type",
    # A tax foreclosure listing's minimum bid (2026-11-17): the redemption total the
    # county will sell for, costs included. Not a balance owed, so never in
    # delinquent_amount (Cowlitz publishes no balance; Benton's balance is separate).
    # Blank elsewhere. Appended at END.
    "foreclosure_minimum_bid",
    # Whether the matched sale is still ahead (2026-11-28, owner decision: a lead whose
    # sale already ran is delivered but flagged, never held back): "Upcoming" / "Today"
    # / "Passed" from days_to_auction's county-local clock; blank without an auction
    # date. Derived at export time, so a regenerated file can move to "Passed".
    "auction_status",
    # What a King tax balance is worth today (2026-12-26): its date, whether it is still
    # current, whether it is confirmed unpaid, what stage the debt is at, and the county's
    # tax sale date. Blank elsewhere. Judged at export time. Appended at END.
    *TAX_BALANCE_COLUMNS,
    # Whose name a King lead shows (2026-12-26, src/utils/owner_basis.py): the taxpayer on
    # the county account, or a name in the filing. Never the legal owner. Appended at END.
    "owner_name_basis",
]


# ── Lean per-record-type export profile ─────────────────────────────────────
# A SINGLE-record-type export drops the columns that record type can NEVER
# populate (a probate CSV shouldn't ship tax/code-violation/auction columns).
# This is STRUCTURAL, not data-driven: a column is dropped for a type only when
# no scraper/enrichment/derived-signal for that type can ever fill it. "All rows
# empty in this export" is NOT a reason to drop — that can mean failed enrichment,
# a view-filter excluding populated rows, or async data (skip-trace/NTS) not landed
# yet (Codex, consult 019f23f0). Combined/batch + segment exports intentionally
# keep the FULL superset (they merge multiple record types) — they never call the
# resolver. Unknown/new record types fall back to FULL so we never silently drop
# data. Only the FIELDNAMES are restricted; build_lead_export_row stays full-width.
#
# Column applicability verified against the scrapers/enrichment/signals:
#   heirs            -> BASE (NOT type-specific). It is a shared "secondary party"
#                       column that many recorded-document types populate: actual
#                       heirs (probate), the other spouse (divorce), AND the
#                       opposite party/company on a pre_foreclosure filing
#                       (orient_pre_foreclosure_party -> record.heirs in clark_wa,
#                       king_wa_probate, pierce_wa_probate). Because it can be
#                       populated by more types than a naive map predicts, it is
#                       kept for EVERY type (dropping it risked customer data loss —
#                       Codex review flagged pre_foreclosure specifically).
#   lead_subtype     -> probate only (set at insert ONLY when record_type=='probate',
#                       tasks.py; blank for every other type incl. death_certificate)
#   tax block        -> tax_delinquent (delinquent_* stored, tax_* enrichment,
#                       months_delinquent/wa_foreclosure_eligible derived)
#   code_violation_* -> code_violation enrichment
#   NTS/auction block-> pre_foreclosure (auction_date/default_amount stored,
#                       trustee/ts_number from enrichment_data["nts"], days_to_auction derived)
_TYPE_EXTRA_COLUMNS: dict[str, tuple[str, ...]] = {
    "probate": ("lead_subtype", "current_owner", "title_status"),
    "death_certificate": ("current_owner", "title_status"),
    "divorce": (),
    "eviction": (),
    "tax_delinquent": (
        "delinquent_amount", "delinquent_bill_year",
        "tax_billed_amount", "tax_paid_amount", "tax_account_status",
        "months_delinquent", "wa_foreclosure_eligible",
        "foreclosure_minimum_bid", *TAX_BALANCE_COLUMNS, "owner_name_basis",
    ),
    "code_violation": (
        "code_violation_type", "code_violation_status",
        "code_violation_description", "code_violation_last_inspection",
        "parcel_source", "owner_name_basis",
    ),
    "pre_foreclosure": (
        "auction_date", "days_to_auction", "default_amount", "trustee", "ts_number",
        "default_amount_type", "auction_status",
    ),
    # trustee_sale (Auction Leads) is sourced FROM the NTS cache, so every row has the
    # same auction block as a matched pre_foreclosure lead. heirs/legal_description are
    # BASE (shared, not per-type droppable — see the note above); they stay present but
    # blank for auction leads, matching how pre_foreclosure handles them.
    "trustee_sale": (
        "auction_date", "days_to_auction", "default_amount", "trustee", "ts_number",
        "default_amount_type", "auction_status",
    ),
}

# BASE = columns common to EVERY type = the canonical set minus every column that
# is type-specific to SOME type. Derived from the map above so the two can't drift.
_ALL_TYPE_SPECIFIC_COLUMNS: frozenset[str] = frozenset(
    col for cols in _TYPE_EXTRA_COLUMNS.values() for col in cols
)
LEAN_BASE_COLUMNS: tuple[str, ...] = tuple(
    c for c in LEAD_CSV_COLUMNS if c not in _ALL_TYPE_SPECIFIC_COLUMNS
)


def auction_status(days: int | None) -> str:
    """The sale's state for the CSV: blank without an auction, else Upcoming/Today/Passed."""
    if days is None:
        return ""
    return "Upcoming" if days > 0 else "Today" if days == 0 else "Passed"


def resolve_lead_export_columns(record_type: str | None) -> list[str]:
    """Ordered CSV columns for a SINGLE-record-type (lean) export.

    Returns the canonical column order filtered to those a record type can ever
    populate. Unknown/None ``record_type`` returns the FULL ``LEAD_CSV_COLUMNS``
    (never silently drop data). The result is always an ordered subset of
    ``LEAD_CSV_COLUMNS`` — callers pass it as ``columns=`` to ``write_lead_csv`` /
    ``DataExporter``. Combined/batch/segment exports do NOT call this (superset).
    """
    if record_type not in _TYPE_EXTRA_COLUMNS:
        return list(LEAD_CSV_COLUMNS)
    allowed = set(LEAN_BASE_COLUMNS) | set(_TYPE_EXTRA_COLUMNS[record_type])
    return [c for c in LEAD_CSV_COLUMNS if c in allowed]


# ── Versioned export layouts ────────────────────────────────────────────────
# legacy_v1 = LEAD_CSV_COLUMNS above, byte-for-byte the headers customers have saved
# importer mappings against (docs/batchdialer-import-guide.md), so it never changes.
# crm_v1 = the same row VALUES under CRM/dialer-import headers in identity ->
# property -> mailing -> contact -> source -> record-specific -> reference order.
# Both layouts read one built row, so they cannot disagree on a value. A scraper
# config selects its layout (deliver.csv_layout); a missing/unknown value is
# legacy_v1, which keeps every pre-existing config exporting exactly as before.
LAYOUT_LEGACY_V1 = "legacy_v1"
LAYOUT_CRM_V1 = "crm_v1"
EXPORT_LAYOUTS: frozenset[str] = frozenset({LAYOUT_LEGACY_V1, LAYOUT_CRM_V1})

_CRM_CORE: tuple[tuple[str, str], ...] = (
    ("first_name", "First Name"), ("last_name", "Last Name"), ("party_name", "Party Name"),
    ("property_street", "Property Address"), ("property_city", "Property City"),
    ("property_state", "Property State"), ("property_zip", "Property Zip"),
    ("mailing_street", "Mailing Address"), ("mailing_city", "Mailing City"),
    ("mailing_state", "Mailing State"), ("mailing_zip", "Mailing Zip"),
    ("phone", "Phone 1"), ("phone_2", "Phone 2"), ("phone_3", "Phone 3"),
    ("email", "Email 1"), ("email_2", "Email 2"), ("email_3", "Email 3"),
    ("parcel_id", "Parcel ID"), ("county", "County"), ("county_state", "County State"),
    ("record_type", "Record Type"), ("date_recorded", "Date Recorded"),
)
_CRM_AUCTION: tuple[tuple[str, str], ...] = (
    ("auction_date", "Auction Date"), ("days_to_auction", "Days To Auction"),
    # default_amount is the notice's principal owing (models.Result, migration 059).
    ("default_amount", "Principal Owing"), ("trustee", "Trustee"), ("ts_number", "TS Number"),
)
_CRM_TAX: tuple[tuple[str, str], ...] = (
    # delinquent_amount = SUM(billed - paid) over every delinquent year; bill_year is
    # the TRUE oldest delinquent year (king_wa_tax_delinquent / snohomish scrapers).
    ("delinquent_amount", "Tax Balance Owed"), ("delinquent_bill_year", "Oldest Tax Year"),
    ("months_delinquent", "Months Delinquent"),
    ("wa_foreclosure_eligible", "WA Foreclosure Eligible"),
    ("tax_billed_amount", "Tax Billed Amount"), ("tax_paid_amount", "Tax Paid Amount"),
    ("tax_account_status", "Tax Account Status"),
)
_CRM_CODE_VIOLATION: tuple[tuple[str, str], ...] = (
    ("case_id", "Case ID"), ("code_violation_type", "Violation Type"),
    ("code_violation_status", "Violation Status"),
    ("code_violation_description", "Violation Description"),
    ("code_violation_last_inspection", "Last Inspection"), ("parcel_source", "Parcel Source"),
)
_CRM_OWNER_ON_TITLE: tuple[tuple[str, str], ...] = (
    ("current_owner", "Current Owner"), ("title_status", "Title Status"),
)
_CRM_TYPE_BLOCKS: dict[str, tuple[tuple[str, str], ...]] = {
    "probate": (("lead_subtype", "Lead Subtype"), *_CRM_OWNER_ON_TITLE),
    "death_certificate": _CRM_OWNER_ON_TITLE,
    "divorce": (),
    "eviction": (),
    "tax_delinquent": _CRM_TAX,
    "code_violation": _CRM_CODE_VIOLATION,
    "pre_foreclosure": _CRM_AUCTION,
    "trustee_sale": _CRM_AUCTION,
}
_CRM_REFERENCE: tuple[tuple[str, str], ...] = (
    ("heirs", "Heirs"), ("property_address", "Full Property Address"),
    ("mailing_address", "Full Mailing Address"), ("legal_description", "Legal Description"),
    ("doc_type", "Doc Type"), ("instrument_number", "Instrument Number"),
    ("phone_type", "Phone 1 Type"), ("assessed_value", "Assessed Value"),
    ("absentee_owner", "Absentee Owner"), ("out_of_state_owner", "Out Of State Owner"),
    ("owner_state", "Owner State"), ("freshness_days", "Freshness Days"),
    ("contactability_score", "Contactability Score"),
)
# Added after crm_v1 shipped, so it follows the reference block instead of joining
# the auction block: every existing column keeps its position.
_CRM_AUCTION_TAIL: tuple[tuple[str, str], ...] = (("default_amount_type", "Amount Type"),)
_CRM_TAX_TAIL: tuple[tuple[str, str], ...] = (("foreclosure_minimum_bid", "Foreclosure Minimum Bid"),)
# Later still, so after both tails: no existing column moves in any layout.
_CRM_AUCTION_STATUS_TAIL: tuple[tuple[str, str], ...] = (("auction_status", "Auction Status"),)
_CRM_TAX_BALANCE_TAIL: tuple[tuple[str, str], ...] = tuple(zip(TAX_BALANCE_COLUMNS, (
    "Tax Balance As Of", "Tax Balance Status", "Tax Payment Status", "Tax Stage", "Tax Sale Date",
), strict=True))
_CRM_OWNER_BASIS_TAIL: tuple[tuple[str, str], ...] = (("owner_name_basis", "Owner Name Source"),)
CRM_V1_LABELS: dict[str, str] = dict(
    (*_CRM_CORE, *_CRM_AUCTION, *_CRM_TAX, *_CRM_CODE_VIOLATION,
     *_CRM_TYPE_BLOCKS["probate"], *_CRM_REFERENCE, *_CRM_AUCTION_TAIL, *_CRM_TAX_TAIL,
     *_CRM_AUCTION_STATUS_TAIL, *_CRM_TAX_BALANCE_TAIL, *_CRM_OWNER_BASIS_TAIL)
)


def resolve_crm_export_columns(record_type: str | None) -> list[str]:
    """Ordered crm_v1 column KEYS: core, then the record type's block, then reference.

    Unknown/None record_type carries EVERY type block (never silently drop data),
    mirroring resolve_lead_export_columns. Keys are row keys; labels come from
    CRM_V1_LABELS, so hidden-field blanking keeps working on internal keys.
    """
    blocks = (
        [_CRM_TYPE_BLOCKS[record_type]]
        if record_type in _CRM_TYPE_BLOCKS
        else [_CRM_AUCTION, _CRM_TAX, _CRM_CODE_VIOLATION, _CRM_TYPE_BLOCKS["probate"]]
    )
    keys: list[str] = []
    tail = (*(_CRM_AUCTION_TAIL if _CRM_AUCTION in blocks else ()),
            *(_CRM_TAX_TAIL if _CRM_TAX in blocks else ()),
            *(_CRM_AUCTION_STATUS_TAIL if _CRM_AUCTION in blocks else ()),
            *(_CRM_TAX_BALANCE_TAIL if _CRM_TAX in blocks else ()),
            *(_CRM_OWNER_BASIS_TAIL if _CRM_TAX in blocks or _CRM_CODE_VIOLATION in blocks else ()))
    for key, _label in (*_CRM_CORE, *(pair for block in blocks for pair in block),
                        *_CRM_REFERENCE, *tail):
        if key not in keys:
            keys.append(key)
    return keys


def resolve_export_layout(
    layout: str | None, record_type: str | None
) -> tuple[list[str], dict[str, str] | None]:
    """(column keys, header labels or None) for a per-job export in ``layout``.

    None labels = the legacy header (the keys themselves). Anything other than
    crm_v1 resolves to legacy_v1: an absent or unrecognized stored value must keep
    exporting the headers that config has always exported.
    """
    if layout == LAYOUT_CRM_V1:
        return resolve_crm_export_columns(record_type), CRM_V1_LABELS
    return resolve_lead_export_columns(record_type), None


def config_export_options(config: Any) -> dict[str, Any]:
    """The write_lead_csv / DataExporter.export keyword arguments for one job's file,
    from its scraper config (anything with fields, deliver, record_type, county,
    state): the user's hidden columns, the config's CSV layout, and the source context
    (a Result carries no county/state/record type, and without the record type the
    party-name order is unknown). None = no config: everything, full superset."""
    if config is None:
        return {}
    layout = config.deliver.get("csv_layout") if isinstance(config.deliver, dict) else None
    columns, labels = resolve_export_layout(layout, config.record_type)
    return {
        "hidden_fields": resolve_hidden_output_fields(config.fields),
        "columns": columns,
        "labels": labels,
        "context": {
            "county": config.county, "state": config.state, "record_type": config.record_type,
        },
    }


# ── Party-name order per source ─────────────────────────────────────────────
# Verified 2026-09-14 against scraper code AND a read-only prod sample: county
# recorder indexes and assessor/treasurer owner names are 'LAST FIRST [MIDDLE]';
# trustee's-sale notices write the grantor 'FIRST [MIDDLE] LAST'. A source missing
# here gets NO first/last (blank beats a reversed name in a dialer).
_NAME_ORDER_BY_RECORD_TYPE: dict[str, str] = {
    "probate": NAME_ORDER_RECORDER,
    "pre_foreclosure": NAME_ORDER_RECORDER,
    "divorce": NAME_ORDER_RECORDER,
    "death_certificate": NAME_ORDER_RECORDER,
    "tax_delinquent": NAME_ORDER_RECORDER,
    "code_violation": NAME_ORDER_RECORDER,
    "trustee_sale": NAME_ORDER_NATURAL,
}
# (county, record_type) exceptions. A None value means party_name is not a person
# name at all for that source.
_NAME_ORDER_OVERRIDES: dict[tuple[str, str], str | None] = {
    # Snohomish pre-foreclosure is parsed from trustee's-sale notices, not a recorder.
    ("snohomish", "pre_foreclosure"): NAME_ORDER_NATURAL,
    # Okanogan probate mixes 'ESTATE OF GLENNA K JONES' with 'JONES, GLENNA K'.
    ("okanogan", "probate"): NAME_ORDER_COMMA_ONLY,
    # Pierce code violations synthesize "{case_type} - {address}" as party_name.
    ("pierce", "code_violation"): None,
}


def name_order_for(record_type: str | None, county: str | None) -> str | None:
    """The declared party_name word order for a source, or None when unknown."""
    rt = (record_type or "").strip().lower()
    key = ((county or "").strip().lower(), rt)
    if key in _NAME_ORDER_OVERRIDES:
        return _NAME_ORDER_OVERRIDES[key]
    return _NAME_ORDER_BY_RECORD_TYPE.get(rt)


# User-controllable OUTPUT visibility (delivery/view preference — NOT scrape scope;
# the scraper always collects everything because the rest of the pipeline needs it).
# Only these three columns may be suppressed from the delivered file. The wizard's
# other four "identity" fields (party_name, parcel_id, property_address,
# date_recorded) are deliberately NOT hideable: they are what make a lead callable,
# mailable, and county-reconcilable, and several are load-bearing for
# enrichment/dedup/skip-trace upstream. Suppression BLANKS the value and KEEPS the
# header, so dialer/webhook consumers bound to a fixed column set never break.
HIDEABLE_OUTPUT_FIELDS: frozenset[str] = frozenset(
    {"mailing_address", "heirs", "legal_description"}
)

# Columns DERIVED from a hideable field: hiding the parent must blank these too,
# or the hide would leak the value through its split columns. Deliberately NOT in
# HIDEABLE_OUTPUT_FIELDS themselves — they are never independently selectable;
# they follow their parent.
_HIDEABLE_DEPENDENT_COLUMNS: dict[str, tuple[str, ...]] = {
    "mailing_address": ("mailing_street", "mailing_city", "mailing_state", "mailing_zip"),
}


def resolve_hidden_output_fields(config_fields: Any) -> set[str]:
    """Which hideable columns the user deselected on a scraper config.

    `config_fields` is the persisted `ScraperConfig.fields` JSON — a dict like
    ``{"party_name": True, ..., "legal_description": False}``. Legacy/empty values
    (None, [], {}) mean "show everything": only an EXPLICIT ``False`` on a hideable
    field suppresses it. Identity fields are never hideable, so a stray ``False`` on
    one is ignored here (the UI should lock them; the backend refuses regardless).
    """
    if not isinstance(config_fields, dict):
        return set()
    return {f for f in HIDEABLE_OUTPUT_FIELDS if config_fields.get(f) is False}


def _apply_visibility(row: dict[str, str], hidden_fields: set[str] | None) -> dict[str, str]:
    """Blank the deselected hideable columns in a built export row (header stays).

    Mutates and returns ``row``. Defensive: intersects with HIDEABLE_OUTPUT_FIELDS
    so a miswired caller can never blank an identity or derived column. A hidden
    field's dependent split columns (_HIDEABLE_DEPENDENT_COLUMNS) are blanked with
    it — hiding mailing_address must not leak it through mailing_street/city/….
    """
    if not hidden_fields:
        return row
    for col in hidden_fields & HIDEABLE_OUTPUT_FIELDS:
        for dep in (col, *_HIDEABLE_DEPENDENT_COLUMNS.get(col, ())):
            if dep in row:
                row[dep] = ""
    return row


def _yes_no_blank(val: object) -> str:
    """Tri-state boolean → Yes / No / '' (blank = unknown). Scannable in a dialer CSV."""
    if val is True:
        return "Yes"
    if val is False:
        return "No"
    return ""


def _enrichment(record: Any) -> dict:
    """The record's enrichment_data as a dict (empty if absent/malformed).

    Read straight from enrichment_data, NOT source-gated like _extract_tax_fields
    in workers/tasks.py. The gate there guards delinquent_amount — a FILTER +
    billing column where a mislabeled value changes what a user sees and pays for.
    These columns are display-only passthrough: a stray value in the wrong column
    is cosmetic, and the keys (instrument_number, billed_amount, last_inspection,
    …) are specific to the scrapers that emit them. Dict exports (segments) may
    not carry enrichment_data at all → blank, which is correct.
    """
    data = _get(record, "enrichment_data")
    return data if isinstance(data, dict) else {}


def _nts(enr: dict) -> dict:
    """The nested 'nts' object the matcher wrote into enrichment_data (or empty)."""
    nts = enr.get("nts")
    return nts if isinstance(nts, dict) else {}


def _amount_type(record: Any, enr: dict) -> str:
    """CSV label for what default_amount is (migration 128). Only a notice that labels
    the figure principal says so; an unlabelled total and an amount read before the
    type was recorded both say what is certain. Segment rows carry no enrichment, so
    their query projects the basis as default_amount_basis."""
    basis = _get(record, "default_amount_basis") or _nts(enr).get("amount_basis")
    if _get(record, "default_amount") is None:
        not_published = (basis == "not_published"
                         or str(_nts(enr).get("source")) in NTS_SOURCES_WITHOUT_AMOUNT)
        return "Not published by the county" if not_published else ""
    return "Principal" if basis == "principal" else "Amount stated in notice"


def _minimum_bid(record: Any, enr: dict) -> str:
    """A tax foreclosure listing's minimum bid as a plain dollar figure, '' when none or
    not a clean amount. SQL-fed rows (segments, batch) project it, read from their tax
    row, so it is taken as given even when another record type represents the
    property; read from enrichment it counts on a tax row only."""
    raw = _get(record, "foreclosure_minimum_bid")
    if raw in (None, ""):
        if _get(record, "record_type") not in (None, "tax_delinquent"):
            return ""
        raw = enr.get("foreclosure_minimum_bid")
    try:
        d = Decimal(str(raw)).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError, TypeError):
        return ""
    return f"{d}" if d.is_finite() and Decimal("0") < d <= Decimal("99999999.99") else ""


def _plain(val: Any) -> str:
    """Plain string for a stored date/numeric column ('' when None). A date renders
    ISO (2026-07-10), a Decimal renders without exponent — both dialer/sheet clean
    and digit-only after rendering, so no CSV-injection escaping is needed."""
    return "" if val in (None, "") else f"{val}"


def _enrich_str(data: dict, *keys: str) -> str:
    """Sanitized string value of the first present enrichment_data key, '' if none.

    Accepts multiple key aliases because supported scrapers store the same datum
    under different names (Codex review): the recorder instrument is
    `instrument_number` (King probate JSON) | `recording_number` (Clark, King
    LandmarkWeb) | `record_number` (King code-violation); the violation category
    is `record_type` (Seattle SDCI) | `case_type` (Tacoma/Pierce).
    """
    for key in keys:
        val = data.get(key)
        if val not in (None, ""):
            return sanitize_for_csv(val)
    return ""


def _enrich_num(data: dict, key: str) -> str:
    """Plain numeric string of enrichment_data[key], '' when absent/non-numeric.

    Accepts numbers or numeric strings (scrapers store either). Renders without
    currency symbols/commas so the value is dialer/spreadsheet clean. Digits-only
    output after coercion is inherently CSV-injection-safe.
    """
    val = data.get(key)
    if val in (None, ""):
        return ""
    try:
        d = Decimal(str(val).replace(",", "").replace("$", "").strip())
    except (InvalidOperation, ValueError, TypeError):
        # Non-numeric (unexpected) — fall back to a sanitized string rather than drop.
        return sanitize_for_csv(val)
    if not d.is_finite():
        return ""
    # Plain decimal string — no scientific notation, no currency formatting.
    return format(d, "f")


def _get(record: Any, name: str) -> Any:
    """Read a field from either a dict (.get) or an ORM/object (getattr)."""
    if isinstance(record, dict):
        return record.get(name)
    return getattr(record, name, None)


def _nth_phone(record: Any, i: int) -> Any:
    """i-th phone (0-based): prefer the `phones` array, fall back to flattened key."""
    phones = _get(record, "phones")
    if isinstance(phones, list) and i < len(phones) and isinstance(phones[i], dict):
        num = phones[i].get("number")
        if isinstance(num, str) and num:
            return num
    return _get(record, f"phone_{i + 1}")  # phone_2 for i=1, phone_3 for i=2


def _nth_email(record: Any, i: int) -> Any:
    """i-th email (0-based): prefer the `emails` array, fall back to flattened key."""
    emails = _get(record, "emails")
    if isinstance(emails, list) and i < len(emails) and isinstance(emails[i], str):
        if emails[i]:
            return emails[i]
    return _get(record, f"email_{i + 1}")  # email_2 for i=1, email_3 for i=2


def _is_synthetic_tax_date(raw_date: Any, bill_year: Any, record_type: Any = None) -> bool:
    """True iff date_recorded is the SYNTHETIC tax date the tax scrapers write —
    the exact string ``f"01/01/{bill_year}"`` (king_wa_tax_delinquent.py + Snohomish).

    Two guards, both required, so the fabricated tax date blanks but a REAL date never
    does (Codex):
      1. record_type: only a ``tax_delinquent`` row's date is synthetic. The batch
         combined export coalesces an overlapping tax hit's delinquent_bill_year onto
         a PROBATE representative row whose date is a real death-cert date — even a
         genuine Jan-1 death date must survive. When record_type is known and is NOT
         tax_delinquent, the date is real regardless of the string. ``None`` (per-job
         Result rows carry no record_type) falls through to the pattern check, keeping
         the existing per-job tax behavior.
      2. exact pattern: keying on ``01/01/{bill_year}`` (not merely "bill_year present")
         is what lets enrich.py's copied bill_year on a real-date duplicate row survive.
    A genuine tax row is unaffected — its date IS "01/01/{bill_year}", so it blanks.
    """
    if bill_year in (None, ""):
        return False
    if record_type is not None and record_type != "tax_delinquent":
        return False
    return str(raw_date).strip() == f"01/01/{bill_year}"


# Human labels for the probate title_status enum (classify_probate_title_status).
# Factual, NOT "transferred" — a name/entity difference is a signal to check, not deed
# proof (Codex). Unknown/empty enum -> blank cell.
_TITLE_STATUS_LABELS: dict[str, str] = {
    "current_owner_name_differs": "Different owner on title",
    "current_owner_entity_or_trust": "Held by trust or entity",
}


def build_lead_export_row(
    record: Any,
    today: date | None = None,
    *,
    auction_today: date | None = None,
    context: dict[str, Any] | None = None,
) -> dict[str, str]:
    """Build one canonical CSV row dict from an ORM Result or a plain dict.

    Parses raw name/address, THEN sanitizes each emitted value (never before
    parsing — escaping changes the string shape). Phones are normalized to bare
    10-digit (digits-only output is inherently CSV-injection-safe). Numerics are
    rendered plainly. Keys cover LEAD_CSV_COLUMNS and every crm_v1 key. `today` is
    injected for the derived freshness/delinquency signals (defaults to UTC today)
    so exports are reproducible and tests don't freeze the clock.

    `context` carries the source (`county`, `state`, `record_type`) for rows that
    don't: a per-job ORM Result has none of them (they live on ScraperConfig), while
    batch/Lists SQL rows select them. The record's own value wins. Without a record
    type the party-name order is unknown, so first/last stay blank.
    """
    if today is None:
        today = datetime.now(UTC).date()
    # Defaults to `today` so a caller that freezes ONE date still gets a deterministic
    # auction clock. The county-local date is injected by the CSV writers below, which
    # are the real entry points — this module never reads a hidden clock of its own.
    if auction_today is None:
        auction_today = today
    ctx = context or {}
    record_type = _get(record, "record_type") or ctx.get("record_type")
    county = _get(record, "county") or ctx.get("county")
    county_state = _get(record, "state") or ctx.get("state")
    first, last = split_first_person(
        _get(record, "party_name"), name_order_for(record_type, county)
    )
    prop = parse_property_for_display(_get(record, "property_address"))
    # Same parser for the mailing address — it is address-generic (validated
    # state/zip, PO-Box/unit aware) despite the property-flavored name. Parts it
    # can't read confidently stay blank; the full mailing_address column is kept.
    mail = parse_property_for_display(_get(record, "mailing_address"))

    amt = _get(record, "delinquent_amount")
    year = _get(record, "delinquent_bill_year")
    enr = _enrichment(record)
    sig = derive_signals(record, today, auction_today=auction_today)

    return {
        # Tax-delinquent rows carry a SYNTHETIC date_recorded ("01/01/{bill_year}")
        # — county tax data has no real per-record event date. Emitting it as a real
        # `date_recorded` ships a fabricated event date into dialers/CRMs that sort,
        # dedupe, and trigger campaigns off it (Codex Critical). The honest tax
        # temporal signal is the separate `delinquent_bill_year` + derived
        # `months_delinquent` columns. `sig` above is derived from the record
        # (date_recorded intact), so only the emitted string is blanked. Blank ONLY
        # the exact synthetic "01/01/{bill_year}" string, not any row that merely has a
        # bill_year — a coalesced overlap row (probate death-cert date + tax bill_year)
        # keeps its real date (Codex).
        # The same holds for the auction date a scraper stood in for a missing notice
        # date (trustee_sale, Snohomish pre_foreclosure): it is not a notice date, and a
        # dialer would read it as one. Column name and stored value are unchanged.
        "date_recorded": (
            ""
            if _is_synthetic_tax_date(
                _get(record, "date_recorded"), year, _get(record, "record_type")
            )
            # A caller that computed the rule in SQL (Lists rows carry no enrichment_data)
            # passes the flag; everyone else gets it from the record itself.
            or _get(record, "date_is_auction_date") is True
            or is_auction_date_fallback(_get(record, "date_recorded"), enr)
            else sanitize_for_csv(_get(record, "date_recorded"))
        ),
        "party_name": sanitize_for_csv(_get(record, "party_name")),
        "heirs": sanitize_for_csv(_get(record, "heirs")),
        # A located parcel (exact map match, never stored as parcel_id) fills the
        # column only when the source gave none; parcel_source says where it came from.
        "parcel_id": sanitize_for_csv(_get(record, "parcel_id") or located_parcel_id(enr)),
        "parcel_source": "" if _get(record, "parcel_id") else parcel_source_label(enr),
        "property_address": sanitize_for_csv(_get(record, "property_address")),
        "mailing_address": sanitize_for_csv(_get(record, "mailing_address")),
        "legal_description": sanitize_for_csv(_get(record, "legal_description")),
        "doc_type": sanitize_for_csv(_get(record, "doc_type")),
        "delinquent_amount": "" if amt is None else f"{amt}",
        "delinquent_bill_year": "" if year is None else f"{year}",
        "phone": normalize_phone_for_dialer(_get(record, "phone")),
        "phone_type": sanitize_for_csv(_get(record, "phone_type")),
        "email": sanitize_for_csv(_get(record, "email")),
        "phone_2": normalize_phone_for_dialer(_nth_phone(record, 1)),
        "phone_3": normalize_phone_for_dialer(_nth_phone(record, 2)),
        "email_2": sanitize_for_csv(_nth_email(record, 1)),
        "email_3": sanitize_for_csv(_nth_email(record, 2)),
        "first_name": sanitize_for_csv(first),
        "last_name": sanitize_for_csv(last),
        "property_street": sanitize_for_csv(prop["street"]),
        # Stored STRUCTURED situs first (migration 085), parsed second. These
        # columns hold what the source actually said the property's city/zip
        # are; parsing property_address is only an inference, and since #188
        # froze property_address to a street-only line for statewide- and
        # assessor-enriched rows, the parse now yields blanks for exactly the
        # rows the structured columns were added to describe. Falling back to
        # the parse keeps every pre-085 row exporting as it always did.
        "property_city": sanitize_for_csv(_get(record, "property_city") or prop["city"]),
        "property_state": sanitize_for_csv(_get(record, "property_state") or prop["state"]),
        "property_zip": sanitize_for_csv(_get(record, "property_zip") or prop["zip"]),
        # Enrichment passthrough (Tier 0): see _enrichment() for why these read
        # the JSON keys directly. Numeric fields rendered plainly; rest sanitized.
        "assessed_value": _enrich_num(enr, "assessed_value"),
        "instrument_number": _enrich_str(
            enr, "instrument_number", "recording_number", "record_number"
        ),
        # Probate honesty label (blank for non-probate). Per-job exports read it from
        # enrichment_data (set at insert in tasks.py); the combined/segment SQL
        # exporters build SimpleNamespaces that don't carry enrichment_data, so they
        # SELECT it as a top-level `lead_subtype` scalar — read whichever is present.
        "lead_subtype": _enrich_str(enr, "lead_subtype") or sanitize_for_csv(_get(record, "lead_subtype")),
        # SDCI's category ("Vacant Building") is the violation; its record_type is only
        # the case kind ("Complaint"), so it is the fallback. Tacoma stores case_type.
        "code_violation_type": _enrich_str(enr, "violation_category", "record_type", "case_type"),
        "code_violation_status": _enrich_str(enr, "status"),
        "code_violation_description": _enrich_str(enr, "description"),
        "code_violation_last_inspection": _enrich_str(enr, "last_inspection"),
        "tax_billed_amount": _enrich_num(enr, "billed_amount"),
        "tax_paid_amount": _enrich_num(enr, "paid_amount"),
        "tax_account_status": _enrich_str(enr, "account_status"),
        "foreclosure_minimum_bid": _minimum_bid(record, enr),
        # SQL-fed rows project the tax row's own fields (king_tax_state.stored_sql), so the
        # date always belongs to the balance beside it. County-local day, like the sale clock.
        **{k: _plain(v) for k, v in tax_balance_fields(
            _get(record, "king_tax") or enr, auction_today).items()},
        # A Lists row projects it: it carries no enrichment of its own.
        "owner_name_basis": _get(record, "owner_name_basis")
        or owner_name_basis(_get(record, "party_name"), enr, king=is_king_run(county, county_state)) or "",
        # Derived signals — blank/Yes rendering keeps the dialer CSV scannable.
        "months_delinquent": "" if sig["months_delinquent"] is None else str(sig["months_delinquent"]),
        "wa_foreclosure_eligible": "Yes" if sig["wa_foreclosure_eligible"] else "",
        "freshness_days": "" if sig["freshness_days"] is None else str(sig["freshness_days"]),
        "contactability_score": str(sig["contactability_score"]),
        # Owner-location flags (stored columns 057): tri-state Yes/No/blank.
        "absentee_owner": _yes_no_blank(_get(record, "absentee_owner")),
        "out_of_state_owner": _yes_no_blank(_get(record, "out_of_state_owner")),
        "owner_state": sanitize_for_csv(_get(record, "owner_state")),
        # NTS auction data (059): stored cols + nts blob in enrichment_data.
        "auction_date": _plain(_get(record, "auction_date")),
        "days_to_auction": "" if sig["days_to_auction"] is None else str(sig["days_to_auction"]),
        "default_amount": _plain(_get(record, "default_amount")),
        "default_amount_type": _amount_type(record, enr),
        "auction_status": auction_status(sig["days_to_auction"]),
        "trustee": _enrich_str(_nts(enr), "trustee"),
        "ts_number": _enrich_str(_nts(enr), "ts_number"),
        # Mailing-address split (kept in sync with the property split above).
        "mailing_street": sanitize_for_csv(mail["street"]),
        "mailing_city": sanitize_for_csv(mail["city"]),
        "mailing_state": sanitize_for_csv(mail["state"]),
        "mailing_zip": sanitize_for_csv(mail["zip"]),
        # Probate current-owner reconciliation (King probate/death, display-only).
        # current_owner is the Assessor's owner NOW; title_status is a factual scan aid.
        "current_owner": _enrich_str(enr, "assessor_current_owner"),
        "title_status": _TITLE_STATUS_LABELS.get(enr.get("title_status"), ""),
        # Source identity (crm_v1). County/state come from the scraper config, so
        # they name the county the lead was pulled from, not the owner's location.
        "county": sanitize_for_csv(str(county).strip().title()) if county else "",
        "county_state": sanitize_for_csv(str(county_state).strip().upper()) if county_state else "",
        "record_type": sanitize_for_csv(record_type_label(record_type)) if record_type else "",
        # Code-enforcement case number: Seattle SDCI stores record_number, Tacoma/
        # Pierce stores case_number (which no column carried before crm_v1).
        "case_id": _enrich_str(enr, "record_number", "case_number"),
    }


def write_lead_csv(
    records: Iterable[Any], filelike, hidden_fields: set[str] | None = None,
    columns: list[str] | None = None,
    *,
    labels: dict[str, str] | None = None,
    context: dict[str, Any] | None = None,
    write_header: bool = True,
    now: datetime | None = None,
) -> None:
    """Write the canonical lead CSV (header + rows) to an open text file/StringIO.

    No footer rows — the machine-import file stays clean (the DNC disclaimer lives
    in the delivery email + download UI). Caller owns opening/closing the stream.

    `hidden_fields` (from `resolve_hidden_output_fields`) blanks the user-deselected
    hideable columns; the header set is unchanged. None/empty = show everything.

    `columns` (from `resolve_lead_export_columns`) restricts the HEADER/fieldnames to
    a lean per-record-type subset. None => full `LEAD_CSV_COLUMNS`. The row is still
    built full-width; `extrasaction="ignore"` drops the keys not in `columns`, so the
    lean file and the full file share identical values for the columns they have in
    common (no separate builder, no drift).

    `labels` (from `resolve_export_layout`) replaces the header TEXT only; None
    writes the keys themselves (legacy_v1). `context` is the source county/state/
    record_type for rows that don't carry it (see build_lead_export_row).

    A file written in several calls (a streamed download, one partition of rows
    at a time) passes `write_header=False` after the first call and the SAME `now`
    to every call, so all its rows share one pair of "today"s.
    """
    # One consistent pair of "today"s for the whole file: UTC for the tax signals,
    # county-local for the auction countdown (lead_signals.AUCTION_TZ). Derived from a
    # SINGLE instant — two separate now() calls can straddle a date boundary and pair a
    # UTC date from one moment with a local date from another (Codex).
    _now = now or datetime.now(UTC)
    today = _now.date()
    auction_today = auction_reference_date(_now)
    fieldnames = columns or LEAD_CSV_COLUMNS
    writer = csv.DictWriter(filelike, fieldnames=fieldnames, extrasaction="ignore")
    if write_header:
        if labels:
            # Same csv dialect as DictWriter, so quoting/line endings match the rows.
            csv.writer(filelike).writerow(
                [sanitize_for_csv(labels.get(key, key)) for key in fieldnames]
            )
        else:
            writer.writeheader()
    for rec in records:
        writer.writerow(_apply_visibility(
            build_lead_export_row(
                rec, today, auction_today=auction_today, context=context
            ),
            hidden_fields,
        ))


# Overlap/combine CSV (Lists page + batch scrape). Same dialer-ready semantics as
# the canonical row, with the overlap signal up front in "caller-first" order so a
# human opening it in Excel sees the hottest leads and the contact fields first.
# Reuses build_lead_export_row so the split/normalize/sanitize logic can never
# drift from the per-job export. Segments provide multi-contact phones/emails
# (decrypted arrays) so phone_2/3 + email_2/3 populate; columns the segment
# query doesn't provide (heirs, legal_description, doc_type, tax) come through
# blank — kept for header parity with the per-job CSV.
# Combined/segment exports dedup to ONE representative row per property, which may
# be a non-probate row even when the property also has a probate hit. Deriving
# lead_subtype from that representative row would blank it for those buckets (Codex
# P2). Instead aggregate the subtype across the bucket's probate candidates,
# preferring the stronger signal (death > nonprobate > tod > unknown). References
# the `lead_subtype` column selected in each query's candidates CTE; goes in the agg
# CTE. NULL when the bucket has no probate row -> exported blank.
# The single source of the subtype preference order. The SQL below is BUILT from
# it, and the same-run sibling collapse (workers/tasks_helpers/dedup.py) elects a
# survivor's subtype by reading it directly — so a combined export and a collapsed
# per-job row can never disagree about which of two filings' subtypes wins. They
# were two hand-written copies of the same CASE ladder until 2026-09-08; a change
# to one would silently have left the other behind (Codex).
PROBATE_SUBTYPE_PRIORITY: tuple[str, ...] = (
    "probate_death_inheritance",
    "nonprobate_transfer",
    "tod_living_owner_estate_planning",
)


def probate_subtype_rank(subtype: str | None) -> int:
    """Position of ``subtype`` in PROBATE_SUBTYPE_PRIORITY; unknown/blank sorts last.

    Mirrors the CASE ladder in PROBATE_SUBTYPE_AGG_SQL exactly — both read the
    same tuple, so 1-based ranks line up with the SQL's 1/2/3/ELSE 4.
    """
    value = (subtype or "").strip()
    if not value:
        return len(PROBATE_SUBTYPE_PRIORITY) + 1
    try:
        return PROBATE_SUBTYPE_PRIORITY.index(value) + 1
    except ValueError:
        return len(PROBATE_SUBTYPE_PRIORITY) + 1


PROBATE_SUBTYPE_AGG_SQL: str = (
    "(array_agg(lead_subtype ORDER BY CASE lead_subtype "
    + " ".join(
        f"WHEN '{_sub}' THEN {_i}"
        for _i, _sub in enumerate(PROBATE_SUBTYPE_PRIORITY, start=1)
    )
    + f" ELSE {len(PROBATE_SUBTYPE_PRIORITY) + 1} END) "
    "FILTER (WHERE lead_subtype IS NOT NULL AND lead_subtype <> ''))[1] AS lead_subtype"
)


_OVERLAP_V1_COLUMNS: list[str] = [
    "overlap", "lists_count", "lists", "counties",
    "first_name", "last_name",
    "phone", "phone_type", "email", "phone_2", "phone_3", "email_2", "email_3",
    "property_street", "property_city", "property_state", "property_zip",
    "filed_date", "doc_type", "delinquent_amount", "delinquent_bill_year",
    "party_name", "mailing_address", "parcel_id", "heirs", "legal_description",
    "property_address",
    "lead_subtype",  # appended at end (compatibility contract, Codex P2)
    # Mailing split — appended at end (same back-compat convention as the
    # canonical CSV); values auto-copied from the canonical row below.
    "mailing_street", "mailing_city", "mailing_state", "mailing_zip",
    # Auction columns — appended at end, same convention. These were MISSING while
    # batch_export.py explicitly SELECTed r.auction_date / r.default_amount, so a
    # pre_foreclosure or trustee_sale lead delivered through a batch or a segment lost
    # its auction date and amount owed even though the per-job CSV carried both. Same
    # three the app surfaces; `trustee` / `ts_number` stay out because a combined export
    # mixes record types and they would be blank on most rows.
    "auction_date", "days_to_auction", "default_amount",
]

# The batch combined CSV: every per-job column the overlap set lacks, appended at the
# END in canonical order (back-compat: existing columns keep their positions). Only the
# batch CSV gets them because only batch_export folds each record-type group from its
# own source row (apply_group_sources); a segment row's enrichment is one arbitrary
# row's, so a probate "status" would print as a code-violation status there.
# Spelled out, not derived from LEAD_CSV_COLUMNS, so a change there can never shift
# this file's columns (Codex P2). Tax / violation / auction values come from their
# group's source row; the rest belong to the representative row, like filed_date.
# default_amount_type (migration 128) came later: appended at the very end of both
# files, so neither the overlap columns nor the batch extras move.
OVERLAP_LEAD_COLUMNS: list[str] = _OVERLAP_V1_COLUMNS + [
    "default_amount_type", "foreclosure_minimum_bid", "auction_status", *TAX_BALANCE_COLUMNS,
    "owner_name_basis"]
BATCH_LEAD_COLUMNS: list[str] = _OVERLAP_V1_COLUMNS + [
    "assessed_value", "instrument_number",
    "code_violation_type", "code_violation_status",
    "code_violation_description", "code_violation_last_inspection",
    "tax_billed_amount", "tax_paid_amount", "tax_account_status",
    "months_delinquent", "wa_foreclosure_eligible",
    "freshness_days", "contactability_score",
    "absentee_owner", "out_of_state_owner", "owner_state",
    "trustee", "ts_number", "current_owner", "title_status", "parcel_source",
    "default_amount_type", "foreclosure_minimum_bid", "auction_status",
    *TAX_BALANCE_COLUMNS, "owner_name_basis",
]


def build_overlap_export_row(
    record: Any,
    overlap: dict[str, Any],
    hidden_fields: set[str] | None = None,
    *,
    today: date | None = None,
    auction_today: date | None = None,
    columns: list[str] = OVERLAP_LEAD_COLUMNS,
) -> dict[str, str]:
    """One overlap-CSV row from a lead record + its overlap metadata.

    `overlap` carries `lists_count` (distinct record types this property is on),
    `lists` (human-readable, already "; "-joined), and `counties`. The `overlap`
    flag is the WORD "Overlap" when on 2+ lists, else blank (more scannable than
    TRUE/FALSE). All other fields come straight from the canonical dialer-ready
    row so formatting stays identical across exports.

    `hidden_fields` (from the batch's `fields`) blanks the user-deselected hideable
    columns; the header set is unchanged, matching the per-job CSV's behavior.
    """
    base = _apply_visibility(
        build_lead_export_row(record, today, auction_today=auction_today), hidden_fields
    )
    try:
        count = int(overlap.get("lists_count") or 0)
    except (TypeError, ValueError):
        count = 0  # never let a malformed count crash the export (Codex P2)
    row: dict[str, str] = {
        "overlap": "Overlap" if count >= 2 else "",
        "lists_count": str(count) if count else "",
        "lists": sanitize_for_csv(overlap.get("lists")),
        "counties": sanitize_for_csv(overlap.get("counties")),
        # .get not [] so a future builder rename can't raise here (Codex P2).
        "filed_date": base.get("date_recorded", ""),
    }
    for col in columns:
        if col not in row:
            row[col] = base.get(col, "")
    return row


def write_lead_csv_with_overlap(
    rows: Iterable[tuple[Any, dict[str, Any]]], filelike, hidden_fields: set[str] | None = None,
    columns: list[str] = OVERLAP_LEAD_COLUMNS,
) -> int:
    """Write the overlap/combine CSV. `rows` = iterable of (record, overlap_dict),
    already ordered by the caller (hottest-first). Header + rows, no footer.
    Returns the number of rows written (never re-derived by parsing the file, #264).

    `hidden_fields` (from the batch's shared `fields`) blanks the user-deselected
    hideable columns, keeping the combined CSV consistent with each per-job export.
    """
    # Freeze both clocks once per file from a SINGLE instant, exactly like
    # write_lead_csv — this path used to fall through to a per-ROW now(), so a long
    # combined export could straddle a date boundary and emit two different countdowns
    # for the same auction (Codex).
    _now = datetime.now(UTC)
    today = _now.date()
    auction_today = auction_reference_date(_now)
    writer = csv.DictWriter(filelike, fieldnames=columns)
    writer.writeheader()
    written = 0
    for record, overlap in rows:
        writer.writerow(build_overlap_export_row(
            record, overlap, hidden_fields, today=today, auction_today=auction_today,
            columns=columns,
        ))
        written += 1
    return written
