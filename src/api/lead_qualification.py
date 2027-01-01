"""Lead qualification: when a discovered public record is a deliverable lead.

Owner decision 2026-10-25: a code-enforcement case is not a lead until it names
the verified owner of a known parcel and can be mailed. Run 1ad28ded (King, 2026-10-17)
billed 491 code violations while King's owner source was in cooldown, so the delivered
file named nobody; 123 of them could never be named (no strict parcel match).

Scope is STAMPED, not inferred: the worker writes
``enrichment_data.qualification_policy`` at insert for every code_violation row from this
change on (src/workers/tasks.py). A row without the stamp keeps the pre-existing rule
(lead_actionability) untouched, so no historical lead disappears, is billed again, or
loses its dedup claim. Historical rows are only re-evaluated by an owner-approved script.

A subject row qualifies only when ALL of these hold (phone and email are never required;
skip trace is optional and paid):
  * owner: party_name set, named by the assessor of the row's own county (owner_source
    allowlisted per source), for the same parcel the lead shows (owner_pin);
  * parcel: the PIN the source printed (results.parcel_id) or a shown located PIN
    (src/utils/located_parcel.py: exact, street_only, address_point; never a condo
    complex or an address-only candidate);
  * a usable property address AND a usable owner mailing address (owner decision:
    mailing is mandatory; a PO box or out-of-state address is a valid mailing address);
  * the case: a source case/record number, a record date, and a classification.

Like lead_actionability: an ORM predicate, a raw-SQL twin and a Python twin, one rule.
The SQL twin is spliced into hand-written statements; it only ever contains this module's
constants and the caller's trusted alias.
"""
from __future__ import annotations

import hashlib
import json
import re
from decimal import Decimal
from typing import Any

from sqlalchemy import Boolean, literal_column

from src.scrapers.king_cv_sources import BELLEVUE, BURIEN, KINGCO_ACCELA, SAMMAMISH, SEATTLE_SDCI
from src.utils.located_parcel import located_parcel_id, shown_tier_sql

# What both twins trim before judging a value. Spelled once, for both: Python's bare
# strip() also drops Unicode spaces that Postgres btrim() keeps, and a value the SQL bills
# but the Python export drops would put a charge on a lead the file does not contain.
_TRIM = " \t\r\n"
_TRIM_SQL = "E' \\t\\r\\n'"

POLICY_KEY = "qualification_policy"
POLICY_CODE_VIOLATION = "code_violation_v1"
# Owner decision 2026-11-30: a King tax-delinquent lead is not delivered or billed until the
# owner is named (King's bulk tax extract redacts owners; the owner sweep names them later).
# It qualifies once it names an owner; a row with no address is held as no_address first.
POLICY_KING_TAX_OWNER = "king_tax_owner_v1"
# Snohomish pre_foreclosure / trustee_sale / tax_delinquent (tasks/snohomish-wa-seven.md,
# phase 2b). Stamped only while settings.SNOHOMISH_STRICT_QUALIFICATION is on.
POLICY_SNOHOMISH = "snohomish_v1"
# King probate / death_certificate / pre_foreclosure / trustee_sale / tax_delinquent: an owner
# verified for the lead's own parcel, a property address and a mailing address. Stamped only
# while settings.KING_STRICT_QUALIFICATION is on (src/workers/king_owner_evidence.py).
POLICY_KING_STRICT = "king_strict_v1"
# Asotin County, WA: a lead is delivered and billed only with an owner, a parcel, a property
# address and a mailing address, judged after enrichment (tasks/asotin-completion.md).
POLICY_ASOTIN_STRICT = "asotin_strict_v1"
ASOTIN_STRICT_TYPES = ("probate", "pre_foreclosure", "trustee_sale", "tax_delinquent")
# Benton County, WA: an official reference, a parcel the assessor's current roll carries, an
# owner, a property address and a mailing address. Stamped only while
# settings.BENTON_STRICT_QUALIFICATION is on.
POLICY_BENTON_STRICT = "benton_strict_v1"
BENTON_STRICT_TYPES = ("probate", "death_certificate", "pre_foreclosure", "trustee_sale",
                       "tax_delinquent")
# What the assessor answered about a row's own parcel: {source, parcel, outcome, checked_at}.
# "found" and "none" (no mailing printed) are pages that named the parcel.
ASSESSOR_LOOKUP_KEY = "assessor_lookup"
BENTON_LOOKUP_SOURCE = "pacs_benton"
_ON_ROLL = ("found", "none")
_OFF_ROLL = ("parcel_not_found", "parcel_mismatch")
# Columbia County, WA: the same four checks (owner decision 2026-12-31).
POLICY_COLUMBIA_STRICT = "columbia_strict_v1"
COLUMBIA_STRICT_TYPES = ("probate", "pre_foreclosure", "death_certificate", "tax_delinquent")
# County (WA) -> the policy its new rows carry and the record types it covers. Every policy
# here is judged by _four_field_reasons and released only by a later complete run.
FOUR_FIELD_COUNTIES = {
    "asotin": (POLICY_ASOTIN_STRICT, ASOTIN_STRICT_TYPES),
    "columbia": (POLICY_COLUMBIA_STRICT, COLUMBIA_STRICT_TYPES),
}
FOUR_FIELD_POLICIES = tuple(policy for policy, _ in FOUR_FIELD_COUNTIES.values())
# Clark County, WA: an owner the county's own Fact Sheet names for the lead's parcel, a property
# address and a mailing address. Stamped only while settings.CLARK_STRICT_QUALIFICATION is on
# (src/workers/clark_owner_evidence.py).
POLICY_CLARK_STRICT = "clark_strict_v1"
CLARK_STRICT_TYPES = ("probate", "death_certificate", "pre_foreclosure", "trustee_sale")
CLARK_EVIDENCE_SOURCE = "clark_pic"
# Cowlitz County, WA: every live type and the tax list. A parcel the Assessor lists, its deed
# holder verified as the lead's party, a property address and a mailing address. Stamped only
# while settings.COWLITZ_STRICT_QUALIFICATION is on (src/workers/cowlitz_owner_evidence.py).
POLICY_COWLITZ_STRICT = "cowlitz_strict_v1"
COWLITZ_STRICT_TYPES = ("probate", "death_certificate", "pre_foreclosure", "trustee_sale", "tax_delinquent")
COWLITZ_EVIDENCE_SOURCE = "cowlitz_assessor"
POLICIES = (POLICY_CODE_VIOLATION, POLICY_SNOHOMISH, POLICY_KING_TAX_OWNER, POLICY_KING_STRICT,
            *FOUR_FIELD_POLICIES, POLICY_CLARK_STRICT, POLICY_BENTON_STRICT,
            POLICY_COWLITZ_STRICT)
# The policies that hold a whole run's incomplete rows and rank a qualified row first.
STRICT_POLICIES = (POLICY_SNOHOMISH, POLICY_KING_STRICT, *FOUR_FIELD_POLICIES, POLICY_CLARK_STRICT,
                   POLICY_BENTON_STRICT, POLICY_COWLITZ_STRICT)
KING_FORECLOSURE_TYPES = ("pre_foreclosure", "trustee_sale")
KING_STRICT_TYPES = ("probate", "death_certificate", *KING_FORECLOSURE_TYPES, "tax_delinquent")
KING_EVIDENCE_SOURCE = "king_parcel_owners"
# Mirror of enrich.KING_ACCOUNT_RESOLVER (a test pins them equal).
KING_ACCOUNT_RESOLVER = "rpacct_account_number"
# The record type a Snohomish row was stamped for: its event fields depend on it.
POLICY_RECORD_TYPE_KEY = "qualification_record_type"
SNOHOMISH_NTS_TYPES = ("pre_foreclosure", "trustee_sale")
SNOHOMISH_TAX_TYPE = "tax_delinquent"
# Owner-of-record evidence written by src/workers/snohomish_owner_evidence.py.
EVIDENCE_KEY = "owner_evidence"
EVIDENCE_SOURCE = "snohomish_owner_roll"
PLACEHOLDER = "(enrichment unavailable)"

# Mirrors of king_parcel_locate.OWNER_SOURCE / pierce_atip_owner.OWNER_SOURCE (a test pins
# them equal). Not imported: those modules pull scraper dependencies into the API.
KING_OWNER_SOURCE = "king_erealproperty"
PIERCE_OWNER_SOURCE = "pierce_atip"
TACOMA = "tacoma_code_violations"

# Which assessor may name the owner of each source's parcels. A King name on a Tacoma
# case (or the reverse) is an owner from the wrong county and never qualifies.
OWNER_SOURCE_BY_SOURCE: dict[str, str] = {
    SEATTLE_SDCI: KING_OWNER_SOURCE,
    BELLEVUE: KING_OWNER_SOURCE,
    BURIEN: KING_OWNER_SOURCE,
    KINGCO_ACCELA: KING_OWNER_SOURCE,
    SAMMAMISH: KING_OWNER_SOURCE,
    TACOMA: PIERCE_OWNER_SOURCE,
}

_CASE_REF_KEYS = ("record_number", "case_number", "case_id")
_CLASSIFICATION_KEYS = ("violation_category", "case_type", "record_type")

# Reason codes. qualification_reasons reports location first, then owner, addresses, case.
MISSING_OWNER = "missing_owner"
OWNER_CONFLICT = "owner_conflict"
PARCEL_UNRESOLVED = "parcel_unresolved"
ADDRESS_AMBIGUOUS = "address_ambiguous"
MISSING_PROPERTY_ADDRESS = "missing_property_address"
MAILING_UNRESOLVED = "mailing_unresolved"
INVALID_CASE_DATA = "invalid_case_data"
UNSUPPORTED_SOURCE = "unsupported_source"
# Snohomish owner-of-record reasons (snohomish_v1).
OWNER_PENDING = "owner_pending"             # no current evidence yet: retryable
OWNER_NOT_ON_RECORD = "owner_not_on_record"  # the roll lists no owner for the parcel

# States the API shows. Derived on read, never stored: a stored state goes stale the moment
# a sweep writes a field.
QUALIFIED = "qualified"
ENRICHMENT_PENDING = "enrichment_pending"
NEEDS_REVIEW = "needs_review"
NOT_QUALIFIED_STATE = "not_qualified"

# kc_pin outcomes where the location exists but is not one parcel we can stand behind.
_AMBIGUOUS_PIN_STATUSES = frozenset({"multiple", "address_mismatch"})
_AMBIGUOUS_PIN_MATCHES = frozenset({"condo_complex", "address_only"})

_ALIAS_RE = re.compile(r"[a-z_][a-z0-9_]*")
# Every supported source's parcel is a 10-digit county PIN (King and Pierce alike). Text
# of any other shape is not a parcel, which also rejects a placeholder or a PIN that lost
# its leading zero.
_PARCEL_RE = re.compile(r"[0-9]{10}")
# A Snohomish parcel is 14 digits (leading zeros kept).
_SNOHOMISH_PIN_RE = re.compile(r"[0-9]{14}")
# Cowlitz ids are 5 to 9 capital letters and digits ("03110", "WJ2811002").
_COWLITZ_PIN_RE = re.compile(r"[0-9A-Z]{5,9}")
# A Benton parcel is 15 digits (leading zeros kept).
_BENTON_PARCEL_RE = re.compile(r"[0-9]{15}")
_HAS_ALNUM = re.compile(r"[A-Za-z0-9]")


def four_field_policy(county: Any, record_type: Any, state: Any) -> str | None:
    """The four-field policy (FOUR_FIELD_COUNTIES) new rows of this run carry, or None."""
    policy, types = FOUR_FIELD_COUNTIES.get((county or "").strip().lower(), (None, ()))
    return policy if (state or "").strip().upper() == "WA" and record_type in types else None


def benton_strict_applies(county: Any, record_type: Any, state: Any) -> bool:
    """benton_strict_v1 covers this run's county and type (the switch is the caller's)."""
    return ((county or "").strip().lower() == "benton" and (state or "").strip().upper() == "WA"
            and record_type in BENTON_STRICT_TYPES)


def policy_of(enrichment_data: Any) -> str | None:
    """The qualification policy the row was stamped with, or None."""
    if not isinstance(enrichment_data, dict):
        return None
    policy = enrichment_data.get(POLICY_KEY)
    return policy if policy in POLICIES else None


def is_subject(enrichment_data: Any) -> bool:
    """True when the row was stamped for qualification (any policy)."""
    return policy_of(enrichment_data) is not None


def stamp(enrichment_data: Any, policy: str = POLICY_CODE_VIOLATION) -> dict:
    """enrichment_data with ``policy`` stamped (a new dict)."""
    out = dict(enrichment_data) if isinstance(enrichment_data, dict) else {}
    out[POLICY_KEY] = policy
    return out


def stamp_snohomish(enrichment_data: Any, record_type: str) -> dict:
    """enrichment_data with the Snohomish policy and its record type stamped (a new dict)."""
    out = dict(enrichment_data) if isinstance(enrichment_data, dict) else {}
    out[POLICY_KEY] = POLICY_SNOHOMISH
    out[POLICY_RECORD_TYPE_KEY] = record_type
    return out


# ── Python twin ──────────────────────────────────────────────────────────────

def _field(row: Any, name: str) -> Any:
    return row.get(name) if isinstance(row, dict) else getattr(row, name, None)


def _json_text(value: Any) -> str | None:
    """What Postgres ``->>`` returns for a JSON value: text, None for null."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    return json.dumps(value)


def _usable(value: Any) -> bool:
    """Non-blank, not the placeholder, and carrying at least one ASCII letter or digit.

    The last test rejects a value made only of spaces Postgres does not trim (a
    no-break space, Codex r3) the same way in both twins. Assessor names, addresses,
    case numbers and dates are ASCII in every supported source."""
    text_value = _json_text(value)
    if text_value is None:
        return False
    trimmed = text_value.strip(_TRIM)
    return trimmed != PLACEHOLDER and _HAS_ALNUM.search(trimmed) is not None


# An address made only of the word UNKNOWN (the Snohomish tax roll's situs for a parcel with
# no street address, "UNKNOWN UNKNOWN"): not an address an investor can use, so under
# snohomish_v1 it counts as missing (owner, 2026-12-01). ASCII case folding only, as in the
# SQL twin (COLLATE "C"), so the twins agree on every input.
_UNKNOWN_ADDRESS_RE = re.compile(r"(?:UNKNOWN[^A-Za-z0-9]*)+", re.IGNORECASE | re.ASCII)
_UNKNOWN_ADDRESS_SQL = "'^(UNKNOWN[^A-Za-z0-9]*)+$'"


def _known_address(value: Any) -> bool:
    """_usable, and not only the word UNKNOWN (snohomish_v1 addresses)."""
    if not _usable(value):
        return False
    return _UNKNOWN_ADDRESS_RE.fullmatch(_json_text(value).strip(_TRIM)) is None


def _case_ref(value: Any) -> bool:
    """A usable case number: a JSON string, or a JSON number (some sources number cases).

    Never a boolean, array or object, whose JSON text would otherwise pass (Codex r4)."""
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return False
    return _usable(value)


def _str(value: Any) -> str | None:
    """A JSON string value, else None (an array, object or number is never a key here)."""
    return value if isinstance(value, str) else None


def shown_parcel(row: Any) -> str | None:
    """The parcel the lead shows: the printed parcel_id, else a shown located PIN.

    None unless it is a 10-digit PIN (ASCII digits only, like located_parcel)."""
    printed = _field(row, "parcel_id")
    if isinstance(printed, str) and printed.strip(_TRIM):
        pin = printed.strip(_TRIM)
    else:
        pin = located_parcel_id(_field(row, "enrichment_data"))
    if not (isinstance(pin, str) and pin.isascii() and _PARCEL_RE.fullmatch(pin)):
        return None
    return pin


def snohomish_pin(parcel_id: Any) -> str | None:
    """A Snohomish parcel as its 14 digits (dashes and spaces dropped), else None.

    The one normalisation the evidence writer, the Python twin and the SQL twin share."""
    if not isinstance(parcel_id, str):
        return None
    pin = parcel_id.strip(_TRIM).replace("-", "").replace(" ", "")
    return pin if pin.isascii() and _SNOHOMISH_PIN_RE.fullmatch(pin) else None


def king_pin(parcel_id: Any, enrichment_data: Any) -> str | None:
    """The 10-digit King PIN a row is about: as printed, or the one its printed tax account
    number maps to exactly (rpacct). None for anything else."""
    printed = parcel_id.strip(_TRIM) if isinstance(parcel_id, str) else ""
    if printed.isascii() and _PARCEL_RE.fullmatch(printed):
        return printed
    ed = enrichment_data if isinstance(enrichment_data, dict) else {}
    pin = _json_text(ed.get("resolved_parcel_id"))
    if ed.get("resolved_by") == KING_ACCOUNT_RESOLVER and pin and pin.isascii() and _PARCEL_RE.fullmatch(pin):
        return pin
    return None


def cowlitz_pin(parcel_id: Any) -> str | None:
    """A Cowlitz parcel exactly as the Assessor keys it (leading zeros kept), else None."""
    pin = parcel_id.strip(_TRIM) if isinstance(parcel_id, str) else ""
    return pin if _COWLITZ_PIN_RE.fullmatch(pin) else None


def clark_pin(parcel_id: Any) -> str | None:
    """A Clark parcel as its digits (dashes, spaces and leading zeros dropped), else None.

    The county's page answers for the number in this form and must echo it before any verdict
    is stored, so a mistyped parcel is never verified."""
    if not isinstance(parcel_id, str):
        return None
    pin = parcel_id.strip(_TRIM).replace("-", "").replace(" ", "")
    return (pin.lstrip("0") or None) if pin.isascii() and pin.isdigit() else None


def party_fingerprint(party_name: Any) -> str | None:
    """sha256 hex of the party name exactly as stored: evidence is valid only for it."""
    if not isinstance(party_name, str):
        return None
    return hashlib.sha256(party_name.encode("utf-8")).hexdigest()


def _snohomish_reasons(row: Any, ed: dict) -> list[str]:
    reasons: list[str] = []
    pin = snohomish_pin(_field(row, "parcel_id"))
    if pin is None:
        reasons.append(PARCEL_UNRESOLVED)
    party = _str(_field(row, "party_name"))
    if not _usable(party):
        reasons.append(MISSING_OWNER)
    if pin is not None and _usable(party):
        match = _owner_match(row, ed, EVIDENCE_SOURCE, pin)
        if match in ("review", "mismatch"):
            reasons.append(OWNER_CONFLICT)
        elif match in ("absent", "no_parcel"):
            reasons.append(OWNER_NOT_ON_RECORD)
        elif match != "verified":
            reasons.append(OWNER_PENDING)   # none yet, unavailable, or for another party/parcel
    if not _known_address(_str(_field(row, "property_address"))):
        reasons.append(MISSING_PROPERTY_ADDRESS)
    if not _known_address(_str(_field(row, "mailing_address"))):
        reasons.append(MAILING_UNRESOLVED)
    record_type = ed.get(POLICY_RECORD_TYPE_KEY)
    if record_type in SNOHOMISH_NTS_TYPES:
        nts = ed.get("nts_source") if isinstance(ed.get("nts_source"), dict) else {}
        has_event = (_usable(_str(ed.get("ts_number"))) or _usable(_str(nts.get("ts_number"))))
        has_event = has_event and _field(row, "auction_date") is not None
    elif record_type == SNOHOMISH_TAX_TYPE:
        amount = _field(row, "delinquent_amount")
        # numeric accepts NaN, and Postgres ranks it above every number: never an amount.
        amount = amount if isinstance(amount, Decimal) else (
            Decimal(str(amount)) if isinstance(amount, (int, float)) else None)
        has_event = (amount is not None and amount.is_finite() and amount > 0
                     and _field(row, "delinquent_bill_year") is not None
                     and _usable(_str(ed.get("account_number"))))
    else:
        has_event = False
    if not has_event:
        reasons.append(INVALID_CASE_DATA)
    return reasons


def _owner_match(row: Any, ed: dict, source: str, pin: str) -> str | None:
    """The stored owner evidence's match, if it is about this parcel and this party."""
    evidence = ed.get(EVIDENCE_KEY)
    evidence = evidence if isinstance(evidence, dict) else {}
    current = (evidence.get("source") == source and evidence.get("pin") == pin
               and evidence.get("party_fp") == party_fingerprint(_field(row, "party_name")))
    return evidence.get("match") if current else None


def _king_reasons(row: Any, ed: dict) -> list[str]:
    return _verified_owner_reasons(row, ed, KING_EVIDENCE_SOURCE, king_pin(_field(row, "parcel_id"), ed))


def _verified_owner_reasons(row: Any, ed: dict, source: str, pin: str | None) -> list[str]:
    """king_strict_v1 and clark_strict_v1: an owner verified for ``pin``, and both addresses."""
    reasons: list[str] = []
    if pin is None:
        reasons.append(PARCEL_UNRESOLVED)
    if not _usable(_str(_field(row, "party_name"))):
        reasons.append(MISSING_OWNER)
    elif pin is not None:
        match = _owner_match(row, ed, source, pin)
        if match != "verified":
            reasons.append({"different": OWNER_CONFLICT, "absent": OWNER_NOT_ON_RECORD}
                           .get(match, OWNER_PENDING))
    if not _known_address(_str(_field(row, "property_address"))):
        reasons.append(MISSING_PROPERTY_ADDRESS)
    if not _known_address(_str(_field(row, "mailing_address"))):
        reasons.append(MAILING_UNRESOLVED)
    return reasons


def _cowlitz_reasons(row: Any, ed: dict) -> list[str]:
    reasons: list[str] = []
    pin = cowlitz_pin(_field(row, "parcel_id"))
    match = _owner_match(row, ed, COWLITZ_EVIDENCE_SOURCE, pin) if pin else None
    if pin is None or match == "no_parcel":
        reasons.append(PARCEL_UNRESOLVED)
    if not _usable(_str(_field(row, "party_name"))):
        reasons.append(MISSING_OWNER)
    elif pin is not None and match not in ("verified", "no_parcel"):
        reasons.append({"different": OWNER_CONFLICT, "several": OWNER_CONFLICT,
                        "absent": OWNER_NOT_ON_RECORD}.get(_str(match), OWNER_PENDING))
    if not _known_address(_str(_field(row, "property_address"))):
        reasons.append(MISSING_PROPERTY_ADDRESS)
    if not _known_address(_str(_field(row, "mailing_address"))):
        reasons.append(MAILING_UNRESOLVED)
    return reasons


def _four_field_reasons(row: Any) -> list[str]:
    reasons: list[str] = []
    if not _usable(_str(_field(row, "parcel_id"))):
        reasons.append(PARCEL_UNRESOLVED)
    if not _usable(_str(_field(row, "party_name"))):
        reasons.append(MISSING_OWNER)
    if not _known_address(_str(_field(row, "property_address"))):
        reasons.append(MISSING_PROPERTY_ADDRESS)
    if not _known_address(_str(_field(row, "mailing_address"))):
        reasons.append(MAILING_UNRESOLVED)
    return reasons


def _benton_reference(ed: dict) -> bool:
    """The recording, trustee-sale or tax-account number the lead came from."""
    notice = ed.get("nts_source")
    return (_case_ref(ed.get("instrument_number")) or _case_ref(ed.get("account_number"))
            or (isinstance(notice, dict) and _case_ref(notice.get("ts_number"))))


def _benton_reasons(row: Any, ed: dict) -> list[str]:
    parcel = (_str(_field(row, "parcel_id")) or "").strip(_TRIM)
    lookup = ed.get(ASSESSOR_LOOKUP_KEY)
    lookup = lookup if isinstance(lookup, dict) else {}
    on_roll = (_str(lookup.get("source")) == BENTON_LOOKUP_SOURCE
               and _str(lookup.get("parcel")) == parcel
               and _str(lookup.get("outcome")) in _ON_ROLL)
    reasons: list[str] = []
    if not (parcel.isascii() and _BENTON_PARCEL_RE.fullmatch(parcel) and on_roll):
        reasons.append(PARCEL_UNRESOLVED)
    if not _usable(_str(_field(row, "party_name"))):
        reasons.append(MISSING_OWNER)
    if not _known_address(_str(_field(row, "property_address"))):
        reasons.append(MISSING_PROPERTY_ADDRESS)
    if not _known_address(_str(_field(row, "mailing_address"))):
        reasons.append(MAILING_UNRESOLVED)
    if not _benton_reference(ed):
        reasons.append(INVALID_CASE_DATA)
    return reasons


def qualification_reasons(row: Any) -> list[str]:
    """Why a subject row is not a deliverable lead; [] when it qualifies or is not subject."""
    ed = _field(row, "enrichment_data")
    policy = policy_of(ed)
    if policy is None:
        return []
    if policy == POLICY_KING_TAX_OWNER:
        return [] if _usable(_str(_field(row, "party_name"))) else [MISSING_OWNER]
    if policy == POLICY_SNOHOMISH:
        return _snohomish_reasons(row, ed)
    if policy == POLICY_KING_STRICT:
        return _king_reasons(row, ed)
    if policy == POLICY_CLARK_STRICT:
        return _verified_owner_reasons(row, ed, CLARK_EVIDENCE_SOURCE, clark_pin(_field(row, "parcel_id")))
    if policy in FOUR_FIELD_POLICIES:
        return _four_field_reasons(row)
    if policy == POLICY_COWLITZ_STRICT:
        return _cowlitz_reasons(row, ed)
    if policy == POLICY_BENTON_STRICT:
        return _benton_reasons(row, ed)
    reasons: list[str] = []
    expected_owner_source = OWNER_SOURCE_BY_SOURCE.get(_str(ed.get("source")) or "")
    if expected_owner_source is None:
        return [UNSUPPORTED_SOURCE]

    parcel = shown_parcel(row)
    if parcel is None:
        if (_str(ed.get("kc_pin_status")) in _AMBIGUOUS_PIN_STATUSES
                or _str(ed.get("kc_pin_match")) in _AMBIGUOUS_PIN_MATCHES):
            reasons.append(ADDRESS_AMBIGUOUS)
        else:
            reasons.append(PARCEL_UNRESOLVED)

    if not _usable(_str(_field(row, "party_name"))):
        reasons.append(MISSING_OWNER)
    elif (_str(ed.get("owner_source")) != expected_owner_source or parcel is None
          or (_str(ed.get("owner_pin")) or "").strip(_TRIM) != parcel):
        # A name exists but nothing ties it to this parcel's assessor record: it may be a
        # complainant, a tenant, a label, or another parcel's taxpayer.
        reasons.append(OWNER_CONFLICT)

    if not _usable(_str(_field(row, "property_address"))):
        reasons.append(MISSING_PROPERTY_ADDRESS)
    if not _usable(_str(_field(row, "mailing_address"))):
        reasons.append(MAILING_UNRESOLVED)
    if (not any(_case_ref(ed.get(k)) for k in _CASE_REF_KEYS)
            or not any(_usable(_str(ed.get(k))) for k in _CLASSIFICATION_KEYS)
            or not _usable(_str(_field(row, "date_recorded")))):
        reasons.append(INVALID_CASE_DATA)
    return reasons


def is_qualified(row: Any) -> bool:
    """Python twin of qualified_sql: not subject, or subject and every check passes."""
    return not qualification_reasons(row)


# Why a row was held, frozen by the hold step with the run (the hold itself is frozen: a sweep
# naming the owner later does not unhold it). Live reasons can drift to [] after a sweep, so
# the Results page reads this key to say why the run held the row.
HOLD_KEY = "qualification_hold"


def hold_record(row: Any) -> dict:
    """The value the hold step freezes under HOLD_KEY for a held row."""
    return {"reasons": qualification_reasons(row),
            "policy": policy_of(_field(row, "enrichment_data")) or POLICY_CODE_VIOLATION}


# mailing_recovery outcomes after which no sweep asks again.
_MAILING_SETTLED = frozenset({"none", "parcel_not_found", "parcel_mismatch", "gave_up"})
# property_recovery's (tasks_helpers/enrich.PROPERTY_SETTLED_OUTCOMES, and giving up).
_PROPERTY_SETTLED = frozenset({"no_site_address", "parcel_mismatch", "parcel_not_found", "gave_up"})


def _owner_name_pending(row: Any, ed: dict) -> bool:
    """The owner sweep still looks a King tax parcel up (the rule the Results page already
    shows as "owner name pending")."""
    from src.utils.owner_pending import owner_name_pending

    return owner_name_pending(_field(row, "party_name"), _field(row, "parcel_id"), ed)


def _mailing_ended(ed: dict) -> bool:
    """The King mailing sweep is done with this parcel: a settled answer, or out of attempts
    (any other outcome, with its marker cleared)."""
    outcome = _str(ed.get("mailing_recovery_outcome"))
    return outcome in _MAILING_SETTLED or (
        outcome is not None and ed.get("mailing_lookup_deferred") is False)


def qualification_state(row: Any) -> str | None:
    """The state the API shows for a subject row; None for a row not subject to the policy.

    enrichment_pending: the parcel is known and only owner/mailing is missing, and the
    owner has not been settled as absent, so a sweep or a later run can still finish it.
    needs_review: the location is ambiguous or the owner does not tie to the parcel.
    """
    ed = _field(row, "enrichment_data")
    policy = policy_of(ed)
    if policy is None:
        return None
    reasons = qualification_reasons(row)
    if not reasons:
        return QUALIFIED
    if policy == POLICY_KING_TAX_OWNER:
        return ENRICHMENT_PENDING if _owner_name_pending(row, ed) else NOT_QUALIFIED_STATE
    if ADDRESS_AMBIGUOUS in reasons or OWNER_CONFLICT in reasons:
        return NEEDS_REVIEW
    if policy == POLICY_KING_STRICT:
        # Pending while a sweep or a later county answer can still complete it.
        waiting = {OWNER_PENDING, MISSING_OWNER, MISSING_PROPERTY_ADDRESS, MAILING_UNRESOLVED}
        settled = (MISSING_OWNER in reasons and not _owner_name_pending(row, ed)) or (
            MAILING_UNRESOLVED in reasons and _mailing_ended(ed)
        ) or (OWNER_PENDING in reasons and _str(ed.get("owner_recovery_outcome")) == "gave_up"
        ) or (MISSING_PROPERTY_ADDRESS in reasons
              and _str(ed.get("property_lookup_outcome")) in _PROPERTY_SETTLED)
        return ENRICHMENT_PENDING if set(reasons) <= waiting and not settled else NOT_QUALIFIED_STATE
    if policy == POLICY_CLARK_STRICT:
        # The mailing sweep brings the owner's verdict with the mailing address.
        return (ENRICHMENT_PENDING if set(reasons) <= {OWNER_PENDING, MAILING_UNRESOLVED}
                and not (MAILING_UNRESOLVED in reasons and _mailing_ended(ed))
                else NOT_QUALIFIED_STATE)
    if policy in (*FOUR_FIELD_POLICIES, POLICY_COWLITZ_STRICT):
        # Only a mailing address can still arrive (the mailing sweep; a later run delivers it).
        return (ENRICHMENT_PENDING if reasons == [MAILING_UNRESOLVED] and not _mailing_ended(ed)
                else NOT_QUALIFIED_STATE)
    if policy == POLICY_BENTON_STRICT:
        # The mailing sweep asks the assessor again: it can bring the mailing address and the
        # proof that the parcel is on the roll, nothing else.
        parcel = (_str(_field(row, "parcel_id")) or "").strip(_TRIM)
        lookup = ed.get(ASSESSOR_LOOKUP_KEY)
        off_roll = isinstance(lookup, dict) and _str(lookup.get("outcome")) in _OFF_ROLL
        waiting = (set(reasons) <= {PARCEL_UNRESOLVED, MAILING_UNRESOLVED}
                   and MAILING_UNRESOLVED in reasons and not off_roll and not _mailing_ended(ed)
                   and _BENTON_PARCEL_RE.fullmatch(parcel) is not None)
        return ENRICHMENT_PENDING if waiting else NOT_QUALIFIED_STATE
    if policy == POLICY_SNOHOMISH:
        # Evidence still to come (or a mailing the recovery sweep can find): retryable.
        return (ENRICHMENT_PENDING if set(reasons) <= {OWNER_PENDING, MAILING_UNRESOLVED}
                else NOT_QUALIFIED_STATE)
    retryable = {MISSING_OWNER, MAILING_UNRESOLVED}
    owner_settled = _str(ed.get("cv_owner_recovery_outcome")) in ("not_on_record", "parcel_mismatch", "gave_up")
    mailing_ended = (MAILING_UNRESOLVED in reasons and _mailing_ended(ed)
                     and OWNER_SOURCE_BY_SOURCE.get(_str(ed.get("source")) or "") == KING_OWNER_SOURCE)
    if set(reasons) <= retryable and not owner_settled and not mailing_ended:
        return ENRICHMENT_PENDING
    return NOT_QUALIFIED_STATE


# ── SQL twins ────────────────────────────────────────────────────────────────

def _ten_digits(expr: str) -> str:
    """``expr`` is a 10-digit PIN. Spelled without regex braces on purpose: callers splice
    this SQL into templates that are later run through str.format (segments.py), where
    ``{10}`` would be read as a placeholder."""
    return f"(length({expr}) = 10 AND {expr} ~ '^[0-9]+$')"


def _btrim(col: str) -> str:
    return f"btrim({col}, {_TRIM_SQL})"


def _usable_sql(col: str) -> str:
    return f"({_btrim(col)} <> '{PLACEHOLDER}' AND {_btrim(col)} ~ '[A-Za-z0-9]')"


def _known_address_sql(col: str) -> str:
    """SQL twin of _known_address."""
    return (f"({_usable_sql(col)} AND NOT (({_btrim(col)}) COLLATE \"C\" ~* {_UNKNOWN_ADDRESS_SQL}))")


def _owner_verified_sql(alias: str, source: str, pin_sql: str) -> tuple[str, ...]:
    """SQL twin of ``_owner_match(...) == "verified"``."""
    ev = f"({alias}.enrichment_data -> '{EVIDENCE_KEY}')"

    def ev_str(field: str) -> str:
        # Exact, byte-wise equality like Python's, whatever collation the column inherits.
        return f"(json_typeof({ev}->'{field}') = 'string' AND {ev}->>'{field}' COLLATE \"C\""

    return (
        f"json_typeof({ev}) = 'object'",
        f"{ev_str('source')} = '{source}')",
        f"{ev_str('pin')} = {pin_sql})",
        f"{ev_str('party_fp')} = encode(sha256(convert_to({alias}.party_name, 'UTF8')), 'hex'))",
        f"{ev_str('match')} = 'verified')",
    )


def king_pin_sql(alias: str) -> str:
    """SQL twin of king_pin; NULL for a row that is about no single King PIN."""
    ed = f"{alias}.enrichment_data"
    printed, mapped = _btrim(f"{alias}.parcel_id"), f"({ed}->>'resolved_parcel_id')"
    return (f"(CASE WHEN {_ten_digits(printed)} THEN {printed} "
            f"WHEN {ed}->>'resolved_by' = '{KING_ACCOUNT_RESOLVER}' AND {_ten_digits(mapped)} "
            f"THEN {mapped} END)")


def clark_pin_sql(alias: str) -> str:
    """SQL twin of clark_pin; NULL for a row whose parcel is not a number."""
    raw = f"replace(replace({_btrim(f'{alias}.parcel_id')}, '-', ''), ' ', '')"
    return f"(CASE WHEN {raw} COLLATE \"C\" ~ '^[0-9]+$' THEN NULLIF(ltrim({raw}, '0'), '') END)"


def _verified_owner_checks_sql(alias: str, source: str, pin_sql: str) -> str:
    """The king_strict_v1 / clark_strict_v1 checks (SQL twin of _verified_owner_reasons == [])."""
    return " AND ".join((
        _usable_sql(f"{alias}.party_name"),
        *_owner_verified_sql(alias, source, pin_sql),
        _known_address_sql(f"{alias}.property_address"),
        _known_address_sql(f"{alias}.mailing_address"),
    ))


def _four_field_checks_sql(alias: str) -> str:
    """The FOUR_FIELD_POLICIES checks (the SQL twin of _four_field_reasons returning [])."""
    return " AND ".join((
        _usable_sql(f"{alias}.parcel_id"),
        _usable_sql(f"{alias}.party_name"),
        _known_address_sql(f"{alias}.property_address"),
        _known_address_sql(f"{alias}.mailing_address"),
    ))


def _cowlitz_checks_sql(alias: str) -> str:
    """The cowlitz_strict_v1 checks (the SQL twin of _cowlitz_reasons returning []). No regex
    braces: callers run this through str.format."""
    pin = _btrim(f"{alias}.parcel_id")
    return " AND ".join((
        f"(length({pin}) BETWEEN 5 AND 9 AND {pin} COLLATE \"C\" ~ '^[0-9A-Z]+$')",
        _usable_sql(f"{alias}.party_name"),
        *_owner_verified_sql(alias, COWLITZ_EVIDENCE_SOURCE, pin),
        _known_address_sql(f"{alias}.property_address"),
        _known_address_sql(f"{alias}.mailing_address"),
    ))


def _benton_checks_sql(alias: str) -> str:
    """The benton_strict_v1 checks (the SQL twin of _benton_reasons returning []). No regex
    braces: callers run this through str.format."""
    ed = f"{alias}.enrichment_data"
    lookup = f"({ed} -> '{ASSESSOR_LOOKUP_KEY}')"
    parcel = _btrim(f"{alias}.parcel_id")

    def lookup_str(field: str) -> str:
        return f"json_typeof({lookup}->'{field}') = 'string' AND {lookup}->>'{field}' COLLATE \"C\""

    def reference(doc: str, key: str) -> str:
        return (f"COALESCE(json_typeof({doc}->'{key}') IN ('string', 'number') "
                f"AND {_usable_sql(f'({doc}->>{key!r})')}, false)")

    notice = f"({ed} -> 'nts_source')"
    outcomes = ", ".join(f"'{o}'" for o in _ON_ROLL)
    return " AND ".join((
        f"(length({parcel}) = 15 AND {parcel} COLLATE \"C\" ~ '^[0-9]+$')",
        f"json_typeof({lookup}) = 'object'",
        f"({lookup_str('source')} = '{BENTON_LOOKUP_SOURCE}')",
        f"({lookup_str('parcel')} = {parcel})",
        f"({lookup_str('outcome')} IN ({outcomes}))",
        _usable_sql(f"{alias}.party_name"),
        _known_address_sql(f"{alias}.property_address"),
        _known_address_sql(f"{alias}.mailing_address"),
        f"({reference(ed, 'instrument_number')} OR {reference(ed, 'account_number')} "
        f"OR (json_typeof({notice}) = 'object' AND {reference(notice, 'ts_number')}))",
    ))


def _snohomish_checks_sql(alias: str, *, owner: bool = True) -> str:
    """The snohomish_v1 checks over ``alias``, all of which must hold (the SQL twin of
    _snohomish_reasons returning []). ``owner=False`` leaves out the owner-of-record
    evidence checks only (snohomish_owner_retryable_sql).

    Reads only the fields it needs with ``json`` operators: casting the whole document to
    jsonb can throw on an unrelated out-of-range number (Codex). Every evidence field must
    be a JSON string, as Python compares strings (``->>`` would turn the number
    30061400301600 into matching text). Digits are judged under the C collation, like
    Python's ASCII check. No regex braces: callers run this through str.format."""
    ed = f"{alias}.enrichment_data"
    raw_pin = f"replace(replace({_btrim(f'{alias}.parcel_id')}, '-', ''), ' ', '')"
    pin_ok = f"(length({raw_pin}) = 14 AND {raw_pin} COLLATE \"C\" ~ '^[0-9]+$')"
    rt = f"(({ed}->>'{POLICY_RECORD_TYPE_KEY}') COLLATE \"C\")"
    nts_types = ", ".join(f"'{t}'" for t in SNOHOMISH_NTS_TYPES)
    top_ts = f"({ed}->>'ts_number')"
    nested_ts = f"({ed}->'nts_source'->>'ts_number')"
    ts_ok = (f"((json_typeof({ed}->'ts_number') = 'string' AND {_usable_sql(top_ts)}) OR "
             f"(json_typeof({ed}->'nts_source'->'ts_number') = 'string' AND {_usable_sql(nested_ts)}))")
    amount = f"{alias}.delinquent_amount"
    account = f"({ed}->>'account_number')"
    event_ok = (
        f"(({rt} IN ({nts_types}) AND {ts_ok} AND {alias}.auction_date IS NOT NULL) OR "
        f"({rt} = '{SNOHOMISH_TAX_TYPE}' AND {amount} <> CAST('NaN' AS numeric) AND {amount} > 0 "
        f"AND {alias}.delinquent_bill_year IS NOT NULL "
        f"AND json_typeof({ed}->'account_number') = 'string' AND {_usable_sql(account)}))"
    )
    owner_checks = _owner_verified_sql(alias, EVIDENCE_SOURCE, raw_pin) if owner else ()
    return " AND ".join((
        pin_ok,
        _usable_sql(f"{alias}.party_name"),
        *owner_checks,
        _known_address_sql(f"{alias}.property_address"),
        _known_address_sql(f"{alias}.mailing_address"),
        event_ok,
    ))


def snohomish_owner_retryable_sql(alias: str) -> str:
    """A snohomish_v1 row that does not qualify and would if its owner of record were
    verified: every other check holds (parcel, party, both addresses, event), so its
    reasons are owner reasons only (owner_pending / owner_conflict / owner_not_on_record).
    The owner retry's selection (src/workers/snohomish_owner_evidence.py)."""
    if not _ALIAS_RE.fullmatch(alias):
        raise ValueError(f"snohomish_owner_retryable_sql needs a table alias, got {alias!r}")
    policy = f"COALESCE({alias}.enrichment_data->>'{POLICY_KEY}', '')"
    return (f"({policy} = '{POLICY_SNOHOMISH}' "
            f"AND COALESCE(({_snohomish_checks_sql(alias, owner=False)}), false) "
            f"AND NOT COALESCE(({_snohomish_checks_sql(alias)}), false))")


def qualified_sql(alias: str) -> str:
    """Raw-SQL twin of is_qualified for hand-written queries over ``alias`` (a results alias)."""
    if not _ALIAS_RE.fullmatch(alias):
        raise ValueError(f"qualified_sql needs a table alias, got {alias!r}")
    ed = f"{alias}.enrichment_data"
    shown_pin = (
        f"CASE WHEN {ed}->>'kc_pin_status' = 'matched' AND {_ten_digits(f'({ed}->>{chr(39)}kc_pin{chr(39)})')} "
        f"AND {shown_tier_sql(ed)} THEN {ed}->>'kc_pin' END"
    )
    any_parcel = f"COALESCE(NULLIF({_btrim(f'{alias}.parcel_id')}, ''), {shown_pin})"
    parcel = f"(CASE WHEN {_ten_digits(any_parcel)} THEN {any_parcel} END)"
    owner_source = " ".join(
        f"WHEN '{source}' THEN '{owner}'" for source, owner in sorted(OWNER_SOURCE_BY_SOURCE.items()))
    case_ref = " OR ".join(
        f"(json_typeof({ed}->'{k}') IN ('string', 'number') AND {_usable_sql(f'({ed}->>{chr(39)}{k}{chr(39)})')})"
        for k in _CASE_REF_KEYS)
    classification = " OR ".join(
        f"(json_typeof({ed}->'{k}') = 'string' AND {_usable_sql(f'({ed}->>{chr(39)}{k}{chr(39)})')})"
        for k in _CLASSIFICATION_KEYS)
    checks = " AND ".join((
        _usable_sql(f"{alias}.party_name"),
        f"{ed}->>'owner_source' = (CASE {ed}->>'source' {owner_source} END)",
        f"json_typeof({ed}->'owner_pin') = 'string'",
        f"{_btrim(f'({ed}->>{chr(39)}owner_pin{chr(39)})')} = {parcel}",
        _usable_sql(f"{alias}.property_address"),
        _usable_sql(f"{alias}.mailing_address"),
        f"({case_ref})",
        f"({classification})",
        _usable_sql(f"{alias}.date_recorded"),
    ))
    # COALESCE to false: a missing parcel makes the owner_pin comparison NULL, and a NULL
    # here would make NOT qualified NULL too, so the hold step would skip the row.
    policy = f"COALESCE({ed}->>'{POLICY_KEY}', '')"
    policies = ", ".join(f"'{p}'" for p in POLICIES)
    four_field = ", ".join(f"'{p}'" for p in FOUR_FIELD_POLICIES)
    return (f"({policy} NOT IN ({policies}) "
            f"OR ({policy} = '{POLICY_CODE_VIOLATION}' AND COALESCE(({checks}), false)) "
            f"OR ({policy} = '{POLICY_SNOHOMISH}' AND COALESCE(({_snohomish_checks_sql(alias)}), false)) "
            f"OR ({policy} = '{POLICY_KING_STRICT}' AND COALESCE(({_verified_owner_checks_sql(alias, KING_EVIDENCE_SOURCE, king_pin_sql(alias))}), false)) "
            f"OR ({policy} = '{POLICY_CLARK_STRICT}' AND COALESCE(({_verified_owner_checks_sql(alias, CLARK_EVIDENCE_SOURCE, clark_pin_sql(alias))}), false)) "
            f"OR ({policy} IN ({four_field}) AND COALESCE(({_four_field_checks_sql(alias)}), false)) "
            f"OR ({policy} = '{POLICY_COWLITZ_STRICT}' AND COALESCE(({_cowlitz_checks_sql(alias)}), false)) "
            f"OR ({policy} = '{POLICY_BENTON_STRICT}' AND COALESCE(({_benton_checks_sql(alias)}), false)) "
            f"OR ({policy} = '{POLICY_KING_TAX_OWNER}' "
            f"AND COALESCE({_usable_sql(f'{alias}.party_name')}, false)))")


def qualified_condition():
    """ORM predicate twin of qualified_sql, bound to the results table.

    A boolean column expression rather than text(): withheld_condition negates it, and
    SQLAlchemy cannot negate a bare TextClause."""
    return literal_column(qualified_sql("results"), Boolean)

