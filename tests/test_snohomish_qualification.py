"""Snohomish strict qualification (snohomish_v1, tasks/snohomish-wa-seven.md phase 2b).

The Python twin (qualification_reasons / is_qualified / qualification_state) and the SQL
twin (qualified_sql) must agree on Postgres for every row, including the malformed and
edge-trimmed values where Python and Postgres string handling differ. Owner evidence
counts only when it is current: written by the owner roll for THIS 14-digit parcel and
THIS exact party name. Rows without the stamp are untouched, as are code violations.
"""
import uuid
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from sqlalchemy import select, text

from src.api.lead_qualification import (
    ENRICHMENT_PENDING,
    INVALID_CASE_DATA,
    MAILING_UNRESOLVED,
    MISSING_OWNER,
    MISSING_PROPERTY_ADDRESS,
    NEEDS_REVIEW,
    NOT_QUALIFIED_STATE,
    OWNER_CONFLICT,
    OWNER_NOT_ON_RECORD,
    OWNER_PENDING,
    PARCEL_UNRESOLVED,
    POLICY_KEY,
    POLICY_SNOHOMISH,
    QUALIFIED,
    hold_record,
    is_qualified,
    is_subject,
    party_fingerprint,
    qualification_reasons,
    qualification_state,
    qualified_sql,
    snohomish_pin,
    stamp_snohomish,
)
from src.db.models import Job, Result, ScraperConfig

PARTY = "JANE A DOE"
# "UNKNOWN" spelled with a Kelvin sign: not the word, in either twin (ASCII folding only).
KELVIN_UNKNOWN = "UN" + chr(0x212A) + "NOWN"
PIN = "00437860401300"


def _evidence(match="verified", *, pin=PIN, party=PARTY, source="snohomish_owner_roll"):
    return {"source": source, "revision": "rev9", "pin": pin,
            "party_fp": party_fingerprint(party), "match": match, "checked_at": "x"}


def snoho(record_type="pre_foreclosure", *, ed=None, evidence="verified", **over) -> dict:
    """A Snohomish row spec that qualifies unless overridden."""
    base_ed = {"source": "snohomish_tribune", "ts_number": "TS-26-1"} \
        if record_type != "tax_delinquent" else {"source": "snohomish_county_delinquent_taxes",
                                                 "account_number": PIN}
    enrichment = stamp_snohomish(base_ed, record_type)
    if evidence is not None:
        enrichment["owner_evidence"] = evidence if isinstance(evidence, dict) else _evidence(evidence)
    enrichment.update(ed or {})
    row = {
        "party_name": PARTY, "parcel_id": PIN, "property_address": "1 MAIN ST, EVERETT, WA 98201",
        "mailing_address": "PO BOX 4, EVERETT, WA 98201", "date_recorded": "11/2/2026",
        "auction_date": date(2026, 12, 18) if record_type != "tax_delinquent" else None,
        "delinquent_amount": Decimal("1059.02") if record_type == "tax_delinquent" else None,
        # Last year: the 18-month cap hides older.
        "delinquent_bill_year": datetime.now(UTC).year - 1 if record_type == "tax_delinquent" else None,
        "enrichment_data": enrichment,
    }
    row.update(over)
    return row


# ─── the Python twin ─────────────────────────────────────────────────────────

@pytest.mark.parametrize("record_type", ["pre_foreclosure", "trustee_sale", "tax_delinquent"])
def test_a_complete_verified_row_qualifies(record_type):
    row = snoho(record_type)
    assert qualification_reasons(row) == [] and is_qualified(row)
    assert qualification_state(row) == QUALIFIED


@pytest.mark.parametrize("row, reasons, state", [
    (snoho(evidence=None), [OWNER_PENDING], ENRICHMENT_PENDING),
    (snoho(evidence="unavailable"), [OWNER_PENDING], ENRICHMENT_PENDING),
    (snoho(evidence="review"), [OWNER_CONFLICT], NEEDS_REVIEW),
    (snoho(evidence="mismatch"), [OWNER_CONFLICT], NEEDS_REVIEW),
    (snoho(evidence="absent"), [OWNER_NOT_ON_RECORD], NOT_QUALIFIED_STATE),
    # Stale evidence: computed for another parcel, or before the party was renamed.
    (snoho(evidence=_evidence(pin="30061400301600")), [OWNER_PENDING], ENRICHMENT_PENDING),
    (snoho(evidence=_evidence(party="SOMEONE ELSE")), [OWNER_PENDING], ENRICHMENT_PENDING),
    (snoho(evidence=_evidence(source="other_roll")), [OWNER_PENDING], ENRICHMENT_PENDING),
    (snoho(mailing_address=None), [MAILING_UNRESOLVED], ENRICHMENT_PENDING),
    (snoho(evidence=None, mailing_address=""), [OWNER_PENDING, MAILING_UNRESOLVED],
     ENRICHMENT_PENDING),
    (snoho(property_address=" "), [MISSING_PROPERTY_ADDRESS], NOT_QUALIFIED_STATE),
    (snoho(party_name=None), [MISSING_OWNER], NOT_QUALIFIED_STATE),
    (snoho(parcel_id="437860401300"), [PARCEL_UNRESOLVED], NOT_QUALIFIED_STATE),
    (snoho(parcel_id=None), [PARCEL_UNRESOLVED], NOT_QUALIFIED_STATE),
    (snoho(auction_date=None), [INVALID_CASE_DATA], NOT_QUALIFIED_STATE),
    (snoho(ed={"ts_number": None}), [INVALID_CASE_DATA], NOT_QUALIFIED_STATE),
    (snoho("tax_delinquent", delinquent_amount=Decimal("0")), [INVALID_CASE_DATA],
     NOT_QUALIFIED_STATE),
    (snoho("tax_delinquent", delinquent_bill_year=None), [INVALID_CASE_DATA],
     NOT_QUALIFIED_STATE),
    (snoho("tax_delinquent", ed={"account_number": " "}), [INVALID_CASE_DATA],
     NOT_QUALIFIED_STATE),
    (snoho(ed={"qualification_record_type": "probate"}), [INVALID_CASE_DATA],
     NOT_QUALIFIED_STATE),
])
def test_each_reason_and_its_state(row, reasons, state):
    assert qualification_reasons(row) == reasons
    assert qualification_state(row) == state
    assert not is_qualified(row)


def test_a_dashed_parcel_is_the_same_parcel():
    assert snohomish_pin("004378-604-013-00") == PIN
    assert is_qualified(snoho(parcel_id="004378-604-013-00"))


def test_an_nts_event_may_come_from_the_cached_notice():
    row = snoho("trustee_sale", ed={"ts_number": None, "nts_source": {"ts_number": "TS-9"}})
    assert is_qualified(row)


def test_the_frozen_hold_names_the_snohomish_policy():
    assert hold_record(snoho(evidence="review")) == {"reasons": [OWNER_CONFLICT],
                                                     "policy": POLICY_SNOHOMISH}


def test_unstamped_rows_are_not_subject():
    row = snoho(evidence="review")
    row["enrichment_data"] = {k: v for k, v in row["enrichment_data"].items() if k != POLICY_KEY}
    assert not is_subject(row["enrichment_data"])
    assert qualification_reasons(row) == [] and qualification_state(row) is None


# ─── the SQL twin agrees, on Postgres ────────────────────────────────────────

async def _job(db, user) -> str:
    cfg = ScraperConfig(id=str(uuid.uuid4()), user_id=user.id, name="Snohomish NTS",
                        county="snohomish", state="WA", record_type="pre_foreclosure",
                        fields=["party_name"], enrichment=[], schedule={"frequency": "manual"},
                        deliver={"format": "csv", "emails": []})
    db.add(cfg)
    await db.commit()
    job_id = str(uuid.uuid4())
    db.add(Job(id=job_id, user_id=user.id, scraper_config_id=cfg.id, status="enriching",
               trigger="manual"))
    await db.commit()
    return job_id


def _cases():
    return [
        ("nts_ok", snoho()),
        ("auction_ok", snoho("trustee_sale")),
        ("tax_ok", snoho("tax_delinquent")),
        ("dashed_ok", snoho(parcel_id="004378-604-013-00")),
        ("padded_pin_ok", snoho(parcel_id=" 00437860401300\t")),
        ("nested_ts_ok", snoho("trustee_sale", ed={"ts_number": None,
                                                  "nts_source": {"ts_number": "TS-9"}})),
        ("no_evidence", snoho(evidence=None)),
        ("unavailable", snoho(evidence="unavailable")),
        ("review", snoho(evidence="review")),
        ("mismatch", snoho(evidence="mismatch")),
        ("absent", snoho(evidence="absent")),
        ("other_pin", snoho(evidence=_evidence(pin="30061400301600"))),
        ("renamed_party", snoho(evidence=_evidence(party="SOMEONE ELSE"))),
        ("other_source", snoho(evidence=_evidence(source="other_roll"))),
        ("evidence_is_array", snoho(evidence=None, ed={"owner_evidence": ["verified"]})),
        ("match_is_true", snoho(evidence={**_evidence(), "match": True})),
        ("pin_is_number", snoho(evidence={**_evidence(), "pin": 437860401300})),
        ("no_mailing", snoho(mailing_address=None)),
        ("nbsp_mailing", snoho(mailing_address=" ")),
        ("no_property", snoho(property_address="\t")),
        ("no_party", snoho(party_name=None)),
        ("short_pin", snoho(parcel_id="437860401300")),
        ("letters_pin", snoho(parcel_id="0043786040130A")),
        ("no_auction", snoho(auction_date=None)),
        ("ts_is_number", snoho(ed={"ts_number": 12345})),
        ("tax_zero", snoho("tax_delinquent", delinquent_amount=Decimal("0"))),
        ("tax_no_year", snoho("tax_delinquent", delinquent_bill_year=None)),
        ("wrong_type", snoho(ed={"qualification_record_type": "probate"})),
        ("type_is_number", snoho(ed={"qualification_record_type": 7})),
        # Codex 2b-i review: values where Python and Postgres could disagree.
        ("tax_nan", snoho("tax_delinquent", delinquent_amount=Decimal("NaN"))),
        ("pin_is_14_digit_number", snoho(parcel_id="30061400301600",
                                         evidence={**_evidence(pin="30061400301600"),
                                                   "pin": 30061400301600})),
        ("match_is_number", snoho(evidence={**_evidence(), "match": 1})),
        ("source_is_array", snoho(evidence={**_evidence(), "source": ["snohomish_owner_roll"]})),
        ("fullwidth_digits_pin", snoho(parcel_id="００437860401300")),
        ("party_trailing_space_ok", snoho(party_name="JANE A DOE ",
                                          evidence=_evidence(party="JANE A DOE "))),
        ("party_trailing_space_stale", snoho(party_name="JANE A DOE ")),
        ("tax_no_account", snoho("tax_delinquent", ed={"account_number": None})),
        ("tax_numeric_account", snoho("tax_delinquent", ed={"account_number": 437860401300})),
        # The tax roll's situs for a parcel with no street address (owner, 2026-12-01).
        ("unknown_property", snoho("tax_delinquent", property_address="UNKNOWN UNKNOWN")),
        ("unknown_lower", snoho(property_address=" unknown ")),
        ("unknown_punct_mailing", snoho(mailing_address="UNKNOWN, UNKNOWN.")),
        ("unknown_street_ok", snoho(property_address="1 UNKNOWN RD, EVERETT, WA 98201")),
        ("kelvin_unknown_ok", snoho(property_address=KELVIN_UNKNOWN)),
        # Pinned on purpose (Codex): run-together words, and a non-ASCII character after the
        # word, are still only UNKNOWN in both twins.
        ("unknown_run_together", snoho(property_address="UNKNOWNUNKNOWN")),
        ("unknown_non_ascii_tail", snoho(property_address="UNKNOWN" + chr(0x0661))),
    ]


@pytest.mark.asyncio
async def test_sql_and_python_twins_agree_on_postgres(db, business_user):
    job_id = await _job(db, business_user)
    ids = {}
    for label, row in _cases():
        rid = str(uuid.uuid4())
        db.add(Result(id=rid, job_id=job_id, user_id=business_user.id,
                      dedup_hash=uuid.uuid4().hex, is_duplicate=False, **row))
        ids[label] = rid
    await db.commit()
    got = dict((await db.execute(text(
        f"SELECT r.id::text, {qualified_sql('r')} FROM results r WHERE r.job_id = :j"),  # noqa: S608
        {"j": job_id})).all())
    # The Python twin judges the rows AS STORED (Numeric rounding, JSON round trip), not
    # the specs they were built from (Codex 2b-i r2).
    stored = {str(r.id): r for r in (await db.execute(
        select(Result).where(Result.job_id == job_id))).scalars()}
    for label, _row in _cases():
        assert got[ids[label]] is is_qualified(stored[ids[label]]), label
    assert sorted(label for label, row in _cases() if got[ids[label]]) == sorted(
        ["nts_ok", "auction_ok", "tax_ok", "dashed_ok", "padded_pin_ok", "nested_ts_ok",
         "party_trailing_space_ok", "unknown_street_ok", "kelvin_unknown_ok"])



@pytest.mark.asyncio
async def test_the_owner_retry_selection_is_exactly_owner_only_reasons(db, business_user):
    """snohomish_owner_retryable_sql (the owner retry's selection, phase 2d-ii) holds exactly
    when the Python reasons are non-empty and all owner reasons: the row would qualify if
    its owner were verified, and nothing else could change by retrying the owner."""
    from src.api.lead_qualification import snohomish_owner_retryable_sql

    job_id = await _job(db, business_user)
    ids = {}
    for label, row in _cases():
        rid = str(uuid.uuid4())
        db.add(Result(id=rid, job_id=job_id, user_id=business_user.id,
                      dedup_hash=uuid.uuid4().hex, is_duplicate=False, **row))
        ids[label] = rid
    await db.commit()
    got = dict((await db.execute(text(
        f"SELECT r.id::text, {snohomish_owner_retryable_sql('r')} FROM results r "  # noqa: S608
        "WHERE r.job_id = :j"), {"j": job_id})).all())
    stored = {str(r.id): r for r in (await db.execute(
        select(Result).where(Result.job_id == job_id))).scalars()}
    owner = {OWNER_PENDING, OWNER_CONFLICT, OWNER_NOT_ON_RECORD}
    for label, _row in _cases():
        reasons = set(qualification_reasons(stored[ids[label]]))
        assert got[ids[label]] is bool(reasons and reasons <= owner), label
    assert sorted(label for label, _row in _cases() if got[ids[label]]) == sorted(
        ["no_evidence", "unavailable", "review", "mismatch", "absent", "other_pin",
         "renamed_party", "other_source", "evidence_is_array", "match_is_true",
         "pin_is_number", "match_is_number", "source_is_array", "party_trailing_space_stale",
         "pin_is_14_digit_number"])


@pytest.mark.asyncio
async def test_an_out_of_range_number_elsewhere_in_the_document_does_not_throw(db, business_user):
    """The column is json, which keeps any number text; a jsonb cast of the whole document
    would raise on this one and fail the hold step for every row of the run."""
    job_id = await _job(db, business_user)
    rid = str(uuid.uuid4())
    db.add(Result(id=rid, job_id=job_id, user_id=business_user.id, dedup_hash="h",
                  is_duplicate=False, **snoho()))
    await db.commit()
    await db.execute(text(
        "UPDATE results SET enrichment_data = (left(enrichment_data::text, "
        "length(enrichment_data::text) - 1) || ', \"huge\": 1e999999}')::json WHERE id = :i"),
        {"i": rid})
    await db.commit()
    ok = (await db.execute(text(
        f"SELECT {qualified_sql('r')} FROM results r WHERE r.id = :i"), {"i": rid})).scalar()  # noqa: S608
    assert ok is True


def test_an_unsafe_alias_is_refused():
    with pytest.raises(ValueError):
        qualified_sql("r; DROP TABLE results")


def test_the_sql_twin_carries_no_format_braces():
    """Callers run qualified_sql through str.format (segments.py)."""
    sql = qualified_sql("r")
    assert "{" not in sql and "}" not in sql


@pytest.mark.parametrize("field,value,reason", [
    ("property_address", "UNKNOWN UNKNOWN", MISSING_PROPERTY_ADDRESS),
    ("property_address", "Unknown", MISSING_PROPERTY_ADDRESS),
    ("mailing_address", "UNKNOWN, UNKNOWN", MAILING_UNRESOLVED),
])
def test_an_unknown_address_is_a_missing_one(field, value, reason):
    """The Snohomish tax roll gives "UNKNOWN UNKNOWN" for a parcel with no street address:
    no address an investor can use, so the lead is held (owner, 2026-12-01)."""
    row = snoho("tax_delinquent", **{field: value})
    assert qualification_reasons(row) == [reason]
    assert not is_qualified(row)
    assert qualification_state(row) == (ENRICHMENT_PENDING if reason == MAILING_UNRESOLVED
                                        else NOT_QUALIFIED_STATE)


def test_an_unknown_address_rule_applies_to_snohomish_only():
    """Code violations keep their own address rule."""
    from src.api.lead_qualification import _usable

    assert _usable("UNKNOWN UNKNOWN")      # the shared rule is unchanged
