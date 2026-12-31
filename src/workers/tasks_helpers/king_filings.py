"""Tell filings apart, not only properties: King (items 6 and 7) and Snohomish, off by default.

The duplicate check claims a PROPERTY per record type (claim_scope). Two things escape it:

  one filing, two types   King's probate and death_certificate runs read the same recorder
                          documents, so one filing could be charged once under each type.
                          KING_DEATH_FILING_ONE_CLAIM hides the second.
  a new filing, hidden    a later filing on a property already delivered reads as "already
                          delivered". KING_FILING_ID_DEDUP delivers it when its own filing
                          number was never charged and it is not older than what was. The same
                          number also stops a filing being charged again when only its parcel
                          or address was corrected.
  one notice, two types   Snohomish's pre_foreclosure and trustee_sale runs read the same Tribune
                          notices. SNOHOMISH_NOTICE_ONE_CHARGE hides the second, told by the
                          trustee's sale number, or the deed's recording number and the auction
                          date where none is printed (owner, 2026-12-30). Nothing else changes there: a
                          later notice of the SAME type stays under the property rule.

Billing counts a run's non-duplicate rows, so both rules only decide `is_duplicate`, right
before the plan cap. Claims and dedup_hash are never touched: with the switches off again,
the property rule alone decides, as before.

What was charged is read from king_filing_deliveries (written with each charge) and from the
account's own runs (charges made before the switch was on). A filing another run is working
on right now counts as taken; an advisory lock per account orders runs, so exactly one of two
keeps it. The other's row waits, hidden, and the late-delivery tick settles it once that run
has ended: for good if it charged the filing, delivered and charged late if it did not. A row with no filing number of its own is left to the property rule. Tax rows are a
balance, not a filing, and are never handled here.
"""
from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass, field, replace

from sqlalchemy import text as sa_text

from src.api.lead_qualification import POLICY_KEY, POLICY_SNOHOMISH
from src.config import settings
from src.utils.logger import setup_logger
from src.workers.tasks_helpers import claim_scope

_logger = setup_logger("worker.task")

RULE_KEY = "filing_rule"          # internal enrichment key (schemas.INTERNAL_ENRICHMENT_KEYS)
NEW_FILING = "new_filing"         # delivered although its property was delivered before
SAME_FILING = "same_filing"       # hidden: this very filing was already charged
# Hidden while an unfinished run holds the filing; what it is if that run does not charge it.
WAITING_LEAD = "waiting_lead"
WAITING_NEW = "waiting_new_filing"
_WAITING = (WAITING_LEAD, WAITING_NEW)

_RECORDER_TYPES = ("probate", "death_certificate", "pre_foreclosure")
_FILING_TYPES = (*_RECORDER_TYPES, "code_violation", "trustee_sale")
_TWINS = {"probate": "death_certificate", "death_certificate": "probate"}
_NOTICE_TWINS = {"pre_foreclosure": "trustee_sale", "trustee_sale": "pre_foreclosure"}


@dataclass(frozen=True)
class _Rules:
    """Which of the rules above hold for a run, as the switches stand now."""
    county: str
    twins: dict
    cross: bool         # a filing charged under the twin type is not charged again
    by_filing: bool     # a later filing on a delivered property is a new lead


def _place(county, state) -> str | None:
    name = (county or "").strip().lower()
    return name if name in ("king", "snohomish") and (state or "").strip().upper() == "WA" else None


def _rules(county, state, record_type, *, marked: bool = False) -> _Rules | None:
    """The rules for this run, or None when its rows are not handled here. ``marked``: for a row
    already waiting under the Snohomish rule, which must be settled even if it was since switched off."""
    if not is_filing_run(county, state, record_type):
        return None
    if _place(county, state) == "snohomish":
        on = marked or settings.SNOHOMISH_NOTICE_ONE_CHARGE
        return _Rules("snohomish", _NOTICE_TWINS, True, False) if on else None
    cross, by_filing = bool(settings.KING_DEATH_FILING_ONE_CLAIM), bool(settings.KING_FILING_ID_DEDUP)
    return _Rules("king", _TWINS, cross, by_filing) if by_filing or (cross and record_type in _TWINS) else None


def enabled() -> bool:
    return bool(settings.KING_DEATH_FILING_ONE_CLAIM or settings.KING_FILING_ID_DEDUP
                or settings.SNOHOMISH_NOTICE_ONE_CHARGE)


def is_filing_run(county, state, record_type) -> bool:
    """A run whose rows are filings one of the rules covers, whatever the switches say."""
    types = {"king": _FILING_TYPES, "snohomish": tuple(_NOTICE_TWINS)}.get(_place(county, state), ())
    return record_type in types


def applies_to(county, state, record_type) -> bool:
    """Whether this run's rows are handled here at all."""
    return _rules(county, state, record_type) is not None


def _doc(alias: str) -> str:
    """The row's enrichment object, or NULL for a document jsonb rejects."""
    col = f"{alias}.enrichment_data"
    return (f"(CASE WHEN COALESCE(pg_input_is_valid({col}::text, 'jsonb'), true) "
            f"AND json_typeof({col}) = 'object' THEN {col} END)")


def filing_key_sql(alias: str, rt: str, county: str = "king") -> str:
    """The source's own number for the filing, or NULL. Recorder types share one namespace:
    it is one recorder. A trustee-sale number the parser made up (REF-/APN-) is not one in King."""
    doc = _doc(alias)
    ts = f"upper(btrim({doc}->'nts_source'->>'ts_number'))"
    if county == "snohomish":       # both types carry the sale number, each in its own place
        ts = f"upper(btrim(COALESCE({doc}->'nts_source'->>'ts_number', {doc}->>'ts_number')))"
        # About one notice in seven prints none and is stored as REF-<the deed's recording number>
        # (parse_king_notice). That names the loan, which can be foreclosed on again, so there
        # the auction date is part of the key. APN- names only a parcel: no key.
        return (f"(CASE WHEN {ts} LIKE 'REF-%' THEN 'snohomish-ts:' || {ts} || '@' || {alias}.auction_date::text "
                f"WHEN {ts} NOT LIKE 'APN-%' THEN 'snohomish-ts:' || NULLIF({ts}, '') END)")
    types = ", ".join(f"'{t}'" for t in _RECORDER_TYPES)
    return (
        f"(CASE WHEN {rt} IN ({types}) THEN 'recorder:' || NULLIF(regexp_replace(COALESCE("
        f"NULLIF(btrim({doc}->>'instrument_number'), ''), {doc}->>'recording_number', ''), "
        r"'\D', '', 'g'), '') "
        f"WHEN {rt} = 'code_violation' THEN ({doc}->>'source') || ':' || upper(NULLIF(btrim("
        f"COALESCE({doc}->>'case_number', {doc}->>'record_number')), '')) "
        f"WHEN {rt} = 'trustee_sale' AND {ts} !~ '^(REF|APN)-' THEN 'ts:' || NULLIF({ts}, '') END)")


def _event_date_sql(alias: str, rt: str) -> str:
    return (f"(CASE WHEN {rt} = 'trustee_sale' THEN {alias}.auction_date "
            f"ELSE {alias}.date_recorded_parsed END)")


def _delivered_sql(alias: str) -> str:
    """The proof _transfer_one_claim uses: a delivered row, or one late delivery charged. A
    document that cannot be read counts as charged, never as free to charge again."""
    from src.api.lead_actionability import actionable_sql

    col = f"{alias}.enrichment_data"
    return (f"(CASE WHEN COALESCE(pg_input_is_valid({col}::text, 'jsonb'), true) "
            f"THEN (COALESCE(json_typeof({col}) = 'object' AND ({col}->'late_delivery') IS NOT NULL, false) "
            f"OR ({alias}.is_duplicate = false AND {actionable_sql(alias)})) ELSE true END)")


@dataclass
class _Charged:
    """What this account was charged for, or is being charged for right now."""
    # record type -> filing -> {(property hash, job)}
    filings: dict = field(default_factory=lambda: defaultdict(lambda: defaultdict(set)))
    # (job, filing, hash) and (job, filing, "parcel:<PIN>") of rows that exist but were not
    # charged (held, over the plan, ...); the parcel, because the hash moves with the address
    uncharged: set = field(default_factory=set)
    # (record type, hash) -> newest charged event date
    newest: dict = field(default_factory=dict)
    # (record type, hash) -> day of a claim whose row is gone, so its filing is unknown
    unknown_since: dict = field(default_factory=dict)

    def add(self, rt, filing, dedup_hash, job, day):
        if filing:
            self.filings[rt][filing].add((dedup_hash, job))
        key = (rt, dedup_hash)
        self.newest[key] = max((d for d in (self.newest.get(key), day) if d), default=None)

    def same_filing(self, rt, filing, dedup_hash, parcel) -> str | None:
        """The run that charged this lead under ``rt``, if any. Under another property hash only the parcel or
        address was corrected, unless that same run also held this one and did not charge it
        (one filing naming two parcels is two leads)."""
        return min((job for h, job in self.filings[rt].get(filing, ())
                    if h == dedup_hash or not self.uncharged & {
                        (job, filing, dedup_hash), (job, filing, f"parcel:{parcel}")}), default=None)


def _lock(db, user_id) -> None:
    db.execute(sa_text("SELECT pg_advisory_xact_lock(hashtextextended('king_filing:' || :uid, 0))"),
               {"uid": str(user_id)})


def _own_rows_sql(county: str) -> str:
    return f"""
    SELECT r.id, r.dedup_hash, r.parcel_id, r.property_address, r.mailing_address, r.party_name,
           r.date_recorded, r.heirs, r.legal_description, r.enrichment_data, r.auction_date,
           r.delinquent_amount, r.delinquent_bill_year, r.is_duplicate, r.duplicate_reason,
           {filing_key_sql('r', 'CAST(:rt AS text)', county)} AS filing,
           {_event_date_sql('r', 'CAST(:rt AS text)')} AS event_date
    FROM results r
    WHERE r.job_id = CAST(:jid AS uuid) AND r.user_id = CAST(:uid AS uuid)
      AND r.dedup_hash IS NOT NULL
      AND (r.is_duplicate = false OR r.duplicate_reason IN ('same_run', 'prior_run'))
"""  # noqa: S608 - module SQL only; every value is bound


def _charged(db, user_id, job_id, record_type, rows, rules: _Rules) -> tuple[_Charged, _Charged]:
    """(charged for certain, that plus what an unfinished run holds right now)."""
    out, busy = _Charged(), _Charged()
    known_jobs: set = set()
    filings = sorted({r["filing"] for r in rows if r["filing"]})
    hashes = sorted({r["dedup_hash"] for r in rows})
    types = [t for t in (record_type, rules.twins.get(record_type)) if t]
    params = {"uid": str(user_id), "jid": str(job_id), "filings": filings, "hashes": hashes,
              "types": types, "county": rules.county}
    for row in db.execute(sa_text(
            "SELECT record_type, filing_key, dedup_hash, job_id::text AS job, event_date "
            "FROM king_filing_deliveries WHERE user_id = CAST(:uid AS uuid) "
            "  AND record_type = ANY(CAST(:types AS text[])) AND job_id <> CAST(:jid AS uuid) "
            "  AND (filing_key = ANY(CAST(:filings AS text[])) OR dedup_hash = ANY(CAST(:hashes AS text[])))"),
            params):
        for target in (out, busy):
            target.add(row.record_type, row.filing_key, row.dedup_hash, row.job, row.event_date)
        known_jobs.add((row.record_type, row.dedup_hash, row.job))
    # This account's other runs in the county. One charge covers every filing its run combined into
    # it (same_run), so a filing is charged when any row of its run and property was.
    live = db.execute(sa_text(f"""
        WITH mine AS (
          SELECT r.job_id::text AS job, r.dedup_hash, r.parcel_id, sc.record_type, r.is_duplicate, r.duplicate_reason,
                 {filing_key_sql('r', 'sc.record_type', rules.county)} AS filing,
                 {_event_date_sql('r', 'sc.record_type')} AS event_date,
                 CASE WHEN j.status = 'done' OR j.billing_applied_at IS NOT NULL THEN {_delivered_sql('r')}
                      ELSE false END AS charged,
                 (j.status NOT IN ('done', 'failed', 'cancelled') AND j.billing_applied_at IS NULL
                  AND r.is_duplicate = false) AS held
          FROM results r
          JOIN jobs j ON j.id = r.job_id AND j.user_id = r.user_id
          JOIN scraper_configs sc ON sc.id = j.scraper_config_id AND sc.user_id = j.user_id
          WHERE r.user_id = CAST(:uid AS uuid) AND r.job_id <> CAST(:jid AS uuid)
            AND lower(btrim(sc.county)) = :county AND upper(btrim(sc.state)) = 'WA'
            AND sc.record_type = ANY(CAST(:types AS text[])) AND r.dedup_hash IS NOT NULL
        ), marked AS (
          SELECT mine.*, bool_or(charged) OVER (PARTITION BY job, dedup_hash) AS group_charged,
                 bool_or(held) OVER (PARTITION BY job, dedup_hash) AS group_held FROM mine
        )
        SELECT * FROM marked
        WHERE filing = ANY(CAST(:filings AS text[])) OR dedup_hash = ANY(CAST(:hashes AS text[]))
    """), params).mappings().all()  # noqa: S608 - module SQL only; every value is bound
    for row in live:
        combined = row["duplicate_reason"] == "same_run"
        sure = row["group_charged"] and (row["charged"] or combined)
        for target, taken in ((out, sure), (busy, sure or (row["group_held"] and (row["held"] or combined)))):
            if taken:
                target.add(row["record_type"], row["filing"], row["dedup_hash"], row["job"], row["event_date"])
            elif row["filing"]:
                target.uncharged.add((row["job"], row["filing"], row["dedup_hash"]))
                if row["parcel_id"]:
                    target.uncharged.add((row["job"], row["filing"], f"parcel:{row['parcel_id']}"))
    for row in db.execute(sa_text(
            "SELECT d.record_type, d.dedup_hash, d.first_job_id::text AS job, d.first_delivered_at::date AS day "  # noqa: S608 - module SQL only
            "FROM delivered_records d WHERE d.user_id = CAST(:uid AS uuid) "
            "  AND d.dedup_hash = ANY(CAST(:hashes AS text[])) "
            f" AND d.record_type = ANY(CAST(:types AS text[]) || ARRAY['{claim_scope.LEGACY_SCOPE}']) "
            "  AND d.first_job_id IS DISTINCT FROM CAST(:jid AS uuid) "
            "  AND NOT EXISTS (SELECT 1 FROM results a WHERE a.id = d.first_result_id "
            "                  AND a.user_id = d.user_id)"), params):
        for rt in types if row.record_type == claim_scope.LEGACY_SCOPE else (row.record_type,):
            if (rt, row.dedup_hash, row.job) not in known_jobs:     # the ledger names its filings
                out.unknown_since[(rt, row.dedup_hash)] = busy.unknown_since[(rt, row.dedup_hash)] = row.day
    return out, busy


def _already_charged(row, charged: _Charged, record_type, rules: _Rules) -> str | None:
    """The run that charged this row's filing ("" when its rows are gone), or None."""
    filing, dedup_hash = row["filing"], row["dedup_hash"]
    twin = rules.twins.get(record_type) if rules.cross else None
    if not filing:
        return None
    job = charged.same_filing(record_type, filing, dedup_hash, row["parcel_id"]) if rules.by_filing else None
    if job is None and twin:
        job = charged.same_filing(twin, filing, dedup_hash, row["parcel_id"])
    # A Snohomish row's date can be its future auction, so it never tells two notices apart:
    # there only the filing key does.
    if job is not None or not twin or rules.county == "snohomish":
        return job
    # Charged under the other type, but its row is gone: only a filing recorded after that
    # day is certainly another one.
    day = charged.unknown_since.get((twin, dedup_hash))
    return "" if day and not (row["event_date"] and row["event_date"] > day) else None


def _is_new(row, charged: _Charged, record_type, rules: _Rules) -> bool:
    """A later filing on a property this account was charged for."""
    key, day = (record_type, row["dedup_hash"]), row["event_date"]
    if not row["filing"] or day is None or _already_charged(
            row, charged, record_type, replace(rules, cross=True, by_filing=True)) is not None:
        return False
    since = charged.unknown_since.get(key)
    # An auction date lies ahead of its notice, so it cannot date an unknown one.
    if since and (record_type == "trustee_sale" or day <= since):
        return False
    if key in charged.newest:
        newest = charged.newest[key]
        return newest is not None and day >= newest
    return since is not None


def _set_rule(db, user_id, row_id, rule, *, charged_by=None) -> None:
    flags = "" if charged_by is None else (
        "is_duplicate = true, duplicate_reason = 'prior_run', "
        "duplicate_source_job_id = CAST(:src AS uuid), duplicate_source_at = "
        "(SELECT j.billing_applied_at FROM jobs j WHERE j.id = CAST(:src AS uuid)), ")
    db.execute(sa_text(
        f"UPDATE results SET {flags}enrichment_data = "  # noqa: S608 - module constants only
        "(COALESCE(enrichment_data::jsonb, '{}'::jsonb) || jsonb_build_object(CAST(:k AS text), CAST(:v AS text)))::json "
        "WHERE id = CAST(:rid AS uuid) AND user_id = CAST(:uid AS uuid)"),
        {"k": RULE_KEY, "v": rule, "rid": str(row_id), "uid": str(user_id),
         **({} if charged_by is None else {"src": charged_by or None})})


def _run_of(db, job_id, user_id):
    """The run's county, state and record type, or None."""
    return db.execute(sa_text(
        "SELECT sc.county, sc.state, sc.record_type FROM jobs j JOIN scraper_configs sc "
        "ON sc.id = j.scraper_config_id AND sc.user_id = j.user_id "
        "WHERE j.id = CAST(:jid AS uuid) AND j.user_id = CAST(:uid AS uuid)"),
        {"jid": str(job_id), "uid": str(user_id)}).first()


def reset_marks(db, job_id, user_id) -> None:
    """A re-run of an unbilled attempt starts from the property rule again: the filing that
    hid a row may since have been given up, or the switches turned off. The caller commits."""
    db.execute(sa_text(
        "UPDATE results r SET is_duplicate = (m.rule = ANY(:new)), "  # noqa: S608 - module SQL only
        "  duplicate_reason = CASE WHEN m.rule = ANY(:new) THEN 'prior_run' END, "
        "  duplicate_source_job_id = NULL, duplicate_source_at = NULL, "
        "  enrichment_data = (r.enrichment_data::jsonb - CAST(:k AS text))::json "
        "FROM (SELECT x.id, " + _doc("x") + "->>:k AS rule FROM results x "
        "      WHERE x.job_id = CAST(:jid AS uuid) AND x.user_id = CAST(:uid AS uuid)) m "
        "WHERE r.id = m.id AND m.rule IS NOT NULL "
        "  AND EXISTS (SELECT 1 FROM jobs j WHERE j.id = r.job_id AND j.billing_applied_at IS NULL)"),
        {"k": RULE_KEY, "new": [NEW_FILING, WAITING_NEW],
         "jid": str(job_id), "uid": str(user_id)})


def settle_filings(db, job_id, user_id, record_type) -> tuple[int, int]:
    """Apply both rules to this run's rows and commit; (hidden, delivered as new)."""
    from src.workers.tasks_helpers.dedup import (
        _promote_elected,
        _repoint_claim_anchor,
        sort_key_for,
    )

    run = _run_of(db, job_id, user_id)
    rules = _rules(run.county, run.state, record_type) if run else None
    if rules is None:
        return 0, 0
    _lock(db, user_id)
    if db.execute(sa_text("SELECT billing_applied_at IS NOT NULL FROM jobs WHERE id = CAST(:jid AS uuid)"),
                  {"jid": str(job_id)}).scalar():
        db.rollback()                      # charged already: its rows are settled
        return 0, 0
    rows = [dict(r) for r in db.execute(
        sa_text(_own_rows_sql(rules.county)), {"jid": str(job_id), "uid": str(user_id), "rt": record_type}).mappings()]
    if not rows:
        db.rollback()
        return 0, 0
    certain, charged = _charged(db, user_id, job_id, record_type, rows, rules)
    rank = sort_key_for(record_type)
    groups: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        groups[row["dedup_hash"]].append(row)
    hidden = delivered = 0
    for dedup_hash in sorted(groups):
        members = groups[dedup_hash]
        lead = next((m for m in members if not m["is_duplicate"]), None)
        if lead is None:
            fresh = [m for m in members if rules.by_filing and _is_new(m, charged, record_type, rules)]
            if not fresh:
                waiting = [m for m in members if rules.by_filing and _is_new(m, certain, record_type, rules)]
                if waiting:
                    _set_rule(db, user_id, max(waiting, key=lambda m: m["event_date"])["id"], WAITING_NEW)
                continue
            newest = max(m["event_date"] for m in fresh)
            fresh.sort(key=lambda m: (m["event_date"] != newest, rank(m)))
            _promote_elected(db, str(job_id), str(user_id), user_id, fresh[0], fresh, record_type)
            _set_rule(db, user_id, fresh[0]["id"], NEW_FILING)
            delivered += 1
            continue
        charged_by = _already_charged(lead, charged, record_type, rules)
        if charged_by is not None:
            # The charge would be for the old filing: another filing of the group takes its
            # place if there is one, otherwise there is nothing to charge for.
            others = sorted((m for m in members if m is not lead and _already_charged(
                m, charged, record_type, rules) is None), key=rank)
            # None is free now, but one may be held only by an unfinished run: it waits for
            # that run's outcome, the lead itself before its siblings.
            waiting = [] if others else sorted((m for m in members if _already_charged(
                m, certain, record_type, rules) is None),
                key=lambda m: (m is not lead, rank(m)))
            waits = waiting[0] if waiting else None
            _set_rule(db, user_id, lead["id"], WAITING_LEAD if waits is lead else SAME_FILING,
                      charged_by=charged_by)
            if waits is not None and waits is not lead:
                _set_rule(db, user_id, waits["id"], WAITING_LEAD, charged_by=_already_charged(
                    waits, charged, record_type, rules))
                _repoint_claim_anchor(db, user_id, dedup_hash, waits["id"], [lead["id"]])
            if others:
                # Late delivery finds a held row by its claim.
                _repoint_claim_anchor(db, user_id, dedup_hash, others[0]["id"], [lead["id"]])
                _promote_elected(db, str(job_id), str(user_id), user_id, others[0], others, record_type)
            else:
                hidden += 1
    db.commit()
    if hidden or delivered:
        _logger.info("Job %s: %d lead(s) hidden as a filing already charged, %d new filing(s) "
                     "on a delivered property", job_id, hidden, delivered)
    return hidden, delivered


def record_charged(db, job_id, user_id, result_id=None) -> None:
    """Remember the filings this charge covers: the charged rows and what the run combined
    into them. Runs in the charge's own transaction, so the two cannot disagree. A no-op for
    a run that is not handled here."""
    if not enabled():
        return
    run = _run_of(db, job_id, user_id)
    rules = _rules(run.county, run.state, run.record_type) if run else None
    if rules is None:
        return
    db.execute(sa_text(f"""
        INSERT INTO king_filing_deliveries (user_id, filing_key, record_type, dedup_hash, event_date, job_id)
        SELECT DISTINCT ON (f.filing, f.dedup_hash) CAST(:uid AS uuid), left(f.filing, 160), CAST(:rt AS varchar),
               f.dedup_hash, f.event_date, CAST(:jid AS uuid)
        FROM (SELECT r.dedup_hash, {filing_key_sql('r', 'CAST(:rt AS text)', rules.county)} AS filing,
                     {_event_date_sql('r', 'CAST(:rt AS text)')} AS event_date
              FROM results r
              WHERE r.job_id = CAST(:jid AS uuid) AND r.user_id = CAST(:uid AS uuid)
                AND (r.is_duplicate = false OR r.duplicate_reason = 'same_run')
                AND EXISTS (SELECT 1 FROM results c WHERE c.job_id = r.job_id AND c.user_id = r.user_id
                            AND c.dedup_hash = r.dedup_hash AND {_delivered_sql('c')}
                            AND (CAST(:rid AS uuid) IS NULL OR c.id = CAST(:rid AS uuid)))) f
        WHERE f.filing IS NOT NULL
        ORDER BY f.filing, f.dedup_hash, f.event_date DESC NULLS LAST
        ON CONFLICT DO NOTHING
    """), {"uid": str(user_id), "jid": str(job_id), "rt": run.record_type,  # noqa: S608 - module SQL only
           "rid": str(result_id) if result_id else None})


def lock_for_late_delivery(db, user_id) -> None:
    """Before any row lock, the order settle_filings uses."""
    if enabled():
        _lock(db, user_id)


def _one_row(db, job_id, user_id, result_id, *, marked: bool = False):
    """(record type, row, rules) of one row handled here, else None."""
    run = _run_of(db, job_id, user_id)
    rules = _rules(run.county, run.state, run.record_type, marked=marked) if run else None
    if rules is None:
        return None
    row = db.execute(sa_text(_own_rows_sql(rules.county) + " AND r.id = CAST(:rid AS uuid)"),
                     {"jid": str(job_id), "uid": str(user_id), "rt": run.record_type,
                      "rid": str(result_id)}).mappings().first()
    return (run.record_type, dict(row), rules) if row else None


def _may_charge(row, charged: _Charged, record_type, rules: _Rules, *, as_new: bool) -> bool:
    if as_new:
        return rules.by_filing and _is_new(row, charged, record_type, rules)
    return _already_charged(row, charged, record_type, rules) is None


def settle_waiting(limit: int = 50) -> int:
    """Rows hidden for an unfinished run's sake, once their own run is done: hidden for good
    if the filing was charged, put on hold for late delivery (which charges them) if that run
    ended without charging it, left alone while it is still going. Returns rows put on hold.

    The hold reuses the reason late delivery releases for the row's type: the row has all it
    needs, so the same tick delivers it, under every check of that path."""
    from src.api.lead_actionability import DELIVERY_EXCLUDED_KEY, NO_ADDRESS, NOT_QUALIFIED
    from src.db.session import rls_sync_session, system_sync_session

    with system_sync_session() as db:
        # strpos first: no document without the mark is parsed.
        found = db.execute(sa_text(
            "SELECT r.id::text AS id, r.job_id::text AS job, r.user_id::text AS uid FROM results r "  # noqa: S608 - module SQL only
            "JOIN jobs j ON j.id = r.job_id AND j.status = 'done' "
            "WHERE r.is_duplicate = true AND strpos(r.enrichment_data::text, :needle) > 0 "
            f" AND {_doc('r')}->>:k = ANY(:waiting) ORDER BY r.created_at, r.id LIMIT :n"),
            {"needle": f'"{RULE_KEY}"', "k": RULE_KEY, "waiting": list(_WAITING), "n": limit}).fetchall()
        db.rollback()
    held = 0
    for item in found:
        with rls_sync_session(item.uid) as db:
            _lock(db, item.uid)
            one = _one_row(db, item.job, item.uid, item.id, marked=True)
            rule = (one[1]["enrichment_data"] or {}).get(RULE_KEY) if one else None
            if rule not in _WAITING:
                db.rollback()
                continue
            record_type, row, rules = one
            as_new = rule == WAITING_NEW
            certain, busy = _charged(db, item.uid, item.job, record_type, [row], rules)
            if not _may_charge(row, certain, record_type, rules, as_new=as_new):
                _set_rule(db, item.uid, item.id, SAME_FILING)
            elif _may_charge(row, busy, record_type, rules, as_new=as_new):
                policy = (row["enrichment_data"] or {}).get(POLICY_KEY)
                reason = (NOT_QUALIFIED if record_type == "code_violation" or policy == POLICY_SNOHOMISH
                          else NO_ADDRESS)
                db.execute(sa_text(
                    "UPDATE results SET is_duplicate = false, duplicate_reason = NULL, "
                    "  duplicate_source_job_id = NULL, duplicate_source_at = NULL, "
                    "  enrichment_data = ((enrichment_data::jsonb - CAST(:k AS text)) || CAST(:add AS jsonb))::json "
                    "WHERE id = CAST(:rid AS uuid) AND user_id = CAST(:uid AS uuid)"),
                    {"k": RULE_KEY, "rid": item.id, "uid": item.uid, "add": json.dumps({
                        DELIVERY_EXCLUDED_KEY: reason, **({RULE_KEY: NEW_FILING} if as_new else {})})})
                held += 1
            db.commit()
    return held


def hide_if_charged(db, job_id, user_id, result_id) -> bool:
    """True when a held row about to be charged late must not be: its filing was charged
    meanwhile (hidden for good, 'superseded') or an unfinished run holds it (left held, asked
    again next tick). The caller holds the lock and commits."""
    one = _one_row(db, job_id, user_id, result_id) if enabled() else None
    if one is None:
        return False
    record_type, row, rules = one
    as_new = (row["enrichment_data"] or {}).get(RULE_KEY) == NEW_FILING
    certain, busy = _charged(db, user_id, job_id, record_type, [row], rules)
    if _may_charge(row, busy, record_type, rules, as_new=as_new):
        return False
    if _may_charge(row, certain, record_type, rules, as_new=as_new):
        return True
    db.execute(sa_text(
        "UPDATE results SET is_duplicate = true, duplicate_reason = 'superseded' "
        "WHERE id = CAST(:rid AS uuid) AND user_id = CAST(:uid AS uuid)"),
        {"rid": str(result_id), "uid": str(user_id)})
    return True
