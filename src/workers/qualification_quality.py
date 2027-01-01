"""Monitoring for the code-violation qualification gate (src/api/lead_qualification.py).

WHY THIS EXISTS
---------------
Run 1ad28ded (King, 2026-10-17) billed 491 code violations while King's owner source was
in cooldown, so the delivered file named nobody and nothing noticed. The gate (#542) now
holds an incomplete code violation back before billing. This module watches the gate
itself, so a regression in it, or a source that stops yielding complete leads, pages
someone instead of shipping quietly.

TWO CHECKS
----------
1. Gate invariants (check_gate_invariants), recurring and global: every sweep tick, over
   every done code-violation job that started after the gate deployed. A hit is a breach,
   never a quality dip, so there is no baseline:
     * unheld_unqualified: a subject row, not a duplicate, carrying no delivery exclusion,
       that fails the policy now. The hold step marks every failing row (no-address rows
       included), and a mark is never removed after the run, so this is a row the hold step
       missed or a delivered row that lost a value afterwards.
     * outbound_held: a row the run HELD that a dialer delivered or a paid skip trace was
       submitted for. The mark is written before anything can send, so a hit is not drift.
       Queued, cancelled and skipped work is not counted: refusing it is the gate working.
     * unstamped: a row of a code_violation job started after the gate deployed without
       the policy stamp. qualified_sql passes unstamped rows, so a lost stamp would switch
       the gate off for that row silently.
   One alert per kind (incident level), keyed on the kind, so twenty affected jobs page
   once; a condition that persists pages again after the cooldown, which is also the
   retry for a send that failed.

2. Qualification yield (qualification_yield / evaluate_yield), once per finished job from
   the data-quality sweep: the share of the run's subject, non-duplicate rows the gate let
   through, per county x state x record type x jurisdiction (enrichment_data.source),
   against the same cohort's other post-gate runs over 90 days. Both the hold mark and
   is_duplicate are frozen at the gate, so a later sweep filling a held row never moves
   the number. Over-quota rows passed the gate (the cap ranks qualified rows only).

WHAT IT NEVER DOES
------------------
It never writes results or jobs, never fails or re-runs a job, never prints PII (ids and
counts only). Alerts go through send_ops_alert, which writes the durable audit_events row.
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from fractions import Fraction

from sqlalchemy import text

from src.api.lead_actionability import delivery_excluded_sql, not_qualified_excluded_sql
from src.api.lead_qualification import (
    BENTON_STRICT_TYPES,
    CLARK_STRICT_TYPES,
    COWLITZ_STRICT_TYPES,
    FOUR_FIELD_COUNTIES,
    HOLD_KEY,
    OWNER_SOURCE_BY_SOURCE,
    POLICIES,
    POLICY_CODE_VIOLATION,
    POLICY_KEY,
    POLICY_SNOHOMISH,
    SNOHOMISH_NTS_TYPES,
    SNOHOMISH_TAX_TYPE,
    qualified_sql,
)
from src.utils.logger import setup_logger
from src.workers.cv_late_delivery import LATE_KEY

_logger = setup_logger("workers.qualification_quality")

# The gate (#542) deployed 2026-10-27 01:09 UTC; the margin covers the worker restart.
# A job that STARTED earlier may have inserted rows on the old code and is never judged
# (started_at, not finished_at: a long or retried job can straddle the deploy).
GATE_DEPLOYED_AT = datetime(2026, 10, 27, 1, 30, tzinfo=UTC)
LOOKBACK_DAYS = 90
# Same shape as the coverage check (src/workers/data_quality.py): a pass rate must have
# fallen by this many points, from a cohort baseline of at least this many rows, on a run
# cohort of at least this many rows, before it is a warning.
DROP_POINTS = 30.0
MIN_BASELINE_ROWS = 50
MIN_RUN_ROWS = 10
# Job ids listed per alert body; the count is always the full one.
_MAX_JOBS_LISTED = 10

# Spent or on its way to Tracerfy ('completed' and 'unmatched' are billed; 'quarantined'
# was paid to the provider but its answer withheld by a privacy rule, never billed);
# 'queued' and 'cancelled' are not spend, and cancelling a withheld row is the
# dispatcher refusing it.
SKIP_TRACE_SENT = ("submitting", "submitted", "completed", "unmatched", "quarantined")

_SOURCES = frozenset(OWNER_SOURCE_BY_SOURCE)
_OTHER = "other"
UNRECORDED = "unrecorded"

_SUBJECT = f"(r.enrichment_data->>'{POLICY_KEY}' = '{POLICY_CODE_VIOLATION}')"
# Every query starts from the few post-gate code-violation jobs (jobs + scraper_configs) and
# reaches results through its job_id index; nothing scans results across record types.
_CV_JOBS = ("JOIN jobs j ON j.id = r.job_id "
            "JOIN scraper_configs sc ON sc.id = j.scraper_config_id AND sc.record_type = 'code_violation'")
# The held-row invariants cover every policy's runs: code violations, and Snohomish's
# strict types (the same county normalisation and types as the writer,
# snohomish_owner_evidence.applies). Yield, reasons and `unstamped` stay code-violation
# only: a Snohomish run is legitimately unstamped while its switch is off.
_POLICY_SUBJECT = (f"(r.enrichment_data->>'{POLICY_KEY}' IN "
                   f"({', '.join(repr(p) for p in POLICIES)}))")
_COWLITZ_TYPES = ", ".join(repr(t) for t in COWLITZ_STRICT_TYPES)
_BENTON_TYPES = ", ".join(repr(t) for t in BENTON_STRICT_TYPES)
# Asotin and Columbia runs hold their own rows; runs before the policy carry no stamp.
_FOUR_FIELD_JOBS = " OR ".join(
    f"(lower(btrim(sc.county)) = '{county}' AND upper(btrim(sc.state)) = 'WA' "
    f"AND sc.record_type IN ({', '.join(repr(t) for t in types)}))"
    for county, (_policy, types) in FOUR_FIELD_COUNTIES.items())
_CLARK_TYPES = ", ".join(repr(t) for t in CLARK_STRICT_TYPES)
_SNOHOMISH_TYPES = ", ".join(repr(t) for t in (*SNOHOMISH_NTS_TYPES, SNOHOMISH_TAX_TYPE))
# The monitor judges finished runs by TODAY's rule. snohomish_v1 counted an all-UNKNOWN
# address as present until 2026-12-01 (owner decision that day), so a Snohomish run is
# judged only if it started after that change: an earlier delivery that passed the rule
# then is never reported as a bypass (Codex). No strict lead had been delivered as new by
# then (verified read-only: the only strict runs were two copy-only test runs).
SNOHOMISH_ADDRESS_RULE_AT = datetime(2026, 12, 1, 4, 20, tzinfo=UTC)
_POLICY_JOBS = ("JOIN jobs j ON j.id = r.job_id "
                "JOIN scraper_configs sc ON sc.id = j.scraper_config_id AND "
                "(sc.record_type = 'code_violation' OR (lower(btrim(sc.county)) = 'snohomish' "
                f"AND sc.record_type IN ({_SNOHOMISH_TYPES}) "
                "AND j.started_at >= :snoho_rule_at) "
                # Benton the same: runs before its policy carry no stamp.
                "OR (lower(btrim(sc.county)) = 'benton' AND upper(btrim(sc.state)) = 'WA' "
                f"AND sc.record_type IN ({_BENTON_TYPES})) "
                f"OR {_FOUR_FIELD_JOBS} "
                "OR (lower(btrim(sc.county)) = 'clark' AND upper(btrim(sc.state)) = 'WA' "
                f"AND sc.record_type IN ({_CLARK_TYPES})) "
                # Cowlitz: rows of a run made while its switch was off carry no stamp.
                "OR (lower(btrim(sc.county)) = 'cowlitz' AND upper(btrim(sc.state)) = 'WA' "
                f"AND sc.record_type IN ({_COWLITZ_TYPES})))")
# Held at delivery: the hold mark, or (live) an unqualified snohomish_v1 prior-run copy,
# which the hold step never marks but the Held back tab lists (Codex 2c).
_HELD_OR_STRICT_COPY = (
    f"({not_qualified_excluded_sql('r')} OR (r.is_duplicate IS TRUE "
    "AND COALESCE(r.duplicate_reason, 'prior_run') = 'prior_run' "
    f"AND r.enrichment_data->>'{POLICY_KEY}' = '{POLICY_SNOHOMISH}' "
    f"AND NOT {qualified_sql('r')}))"
)
_POST_GATE_DONE = ("j.status = 'done' AND j.started_at >= :boundary AND j.finished_at >= :since "
                   "AND r.user_id = j.user_id")
# Held AT THE GATE: still marked, or delivered later by src/workers/cv_late_delivery.py (which
# removes the mark and stamps late_delivery). The yield and the held reasons read this, so a
# late delivery never rewrites a run's pass rate or its baseline (Codex, late delivery r1).
_HELD_AT_GATE = (f"({not_qualified_excluded_sql('r')} "
                 f"OR (r.enrichment_data->'{LATE_KEY}') IS NOT NULL)")

_UNHELD_UNQUALIFIED_SQL = f"""
SELECT r.job_id::text AS job_id, count(*) AS n
FROM results r {_POLICY_JOBS}
WHERE {_POST_GATE_DONE} AND r.is_duplicate = false AND {_POLICY_SUBJECT}
  AND NOT ({delivery_excluded_sql('r')}) AND NOT {qualified_sql('r')}
GROUP BY r.job_id ORDER BY n DESC
"""  # noqa: S608 -- splices only module constants; every value is bound

_OUTBOUND_HELD_SQL = f"""
SELECT job_id, sum(n)::bigint AS n FROM (
  SELECT r.job_id::text AS job_id, count(*) AS n
  FROM dialer_deliveries d
  JOIN results r ON r.id = d.result_id AND r.user_id = d.user_id
  {_POLICY_JOBS}
  WHERE d.status = 'delivered' AND {_POST_GATE_DONE} AND {_POLICY_SUBJECT} AND {_HELD_OR_STRICT_COPY}
  GROUP BY r.job_id
  UNION ALL
  SELECT r.job_id::text AS job_id, count(*) AS n
  FROM pending_skip_trace_rows p
  JOIN results r ON r.id = p.result_id AND r.user_id = p.user_id
  {_POLICY_JOBS}
  WHERE p.status = ANY(:sent) AND {_POST_GATE_DONE} AND {_POLICY_SUBJECT} AND {_HELD_OR_STRICT_COPY}
  GROUP BY r.job_id
) t GROUP BY job_id ORDER BY n DESC
"""  # noqa: S608 -- splices only module constants; every value is bound

_UNSTAMPED_SQL = f"""
SELECT r.job_id::text AS job_id, count(*) AS n
FROM results r {_CV_JOBS}
WHERE {_POST_GATE_DONE}
  AND COALESCE(r.enrichment_data->>'{POLICY_KEY}', '') <> '{POLICY_CODE_VIOLATION}'
GROUP BY r.job_id ORDER BY n DESC
"""  # noqa: S608 -- splices only module constants; every value is bound

# A row that lost its hold mark but carries the hold record and no late_delivery stamp was
# released by something other than late delivery, so nothing charged it (the hold record is
# only ever written with the mark, and a watchdog re-run clears both together).
_RELEASED_WITHOUT_CHARGE_SQL = f"""
SELECT r.job_id::text AS job_id, count(*) AS n
FROM results r {_POLICY_JOBS}
WHERE {_POST_GATE_DONE} AND r.is_duplicate = false AND {_POLICY_SUBJECT}
  AND NOT ({delivery_excluded_sql('r')})
  AND (r.enrichment_data->'{HOLD_KEY}') IS NOT NULL
  AND (r.enrichment_data->'{LATE_KEY}') IS NULL
GROUP BY r.job_id ORDER BY n DESC
"""  # noqa: S608 -- splices only module constants; every value is bound

INVARIANTS = {
    "unheld_unqualified": (
        _UNHELD_UNQUALIFIED_SQL,
        "leads that fail their qualification policy are not held",
        "The hold step marks every failing lead (code violations; Snohomish strict runs) before billing, and after the run only "
        "late delivery removes a mark, once the row qualifies. These rows carry no mark and fail "
        "the policy now: the hold step missed them, a late delivery released an incomplete row, "
        "or a delivered lead lost its owner, parcel or address afterwards and dropped out of its "
        "run's list.",
    ),
    "outbound_held": (
        _OUTBOUND_HELD_SQL,
        "held leads were sent to a dialer or a paid skip trace",
        "These rows were held back by the qualification gate, yet a dialer delivered them or a "
        "Tracerfy lookup was submitted for them (for Snohomish, also an unqualified prior-run copy, "
        "checked live). The mark is written before anything can send, "
        "so the delivery or spend path bypassed the gate.",
    ),
    "unstamped": (
        _UNSTAMPED_SQL,
        "code violations from after the gate deployed carry no qualification stamp",
        "Rows of code_violation jobs that started after the gate deployed have no "
        "qualification_policy stamp. The policy passes unstamped rows, so the gate is off for "
        "them: check the insert in src/workers/tasks.py and any writer that replaces "
        "enrichment_data.",
    ),
    "released_without_charge": (
        _RELEASED_WITHOUT_CHARGE_SQL,
        "held leads were released without a late-delivery charge",
        "These rows carry the qualification hold record but no hold mark and no late_delivery "
        "stamp: something other than src/workers/cv_late_delivery.py released them, so they are "
        "listed and downloadable without having been charged.",
    ),
}


def _params(*, days: int = LOOKBACK_DAYS) -> dict:
    return {"boundary": GATE_DEPLOYED_AT, "since": datetime.now(UTC) - timedelta(days=days),
            "snoho_rule_at": SNOHOMISH_ADDRESS_RULE_AT, "sent": list(SKIP_TRACE_SENT)}


def gate_invariants(db, *, days: int = LOOKBACK_DAYS) -> dict[str, list[tuple[str, int]]]:
    """Every breach of the gate across post-gate done jobs: {kind: [(job_id, rows), ...]}."""
    params = _params(days=days)
    return {
        kind: [(r["job_id"], int(r["n"])) for r in db.execute(text(sql), params).mappings()]
        for kind, (sql, _, _) in INVARIANTS.items()
    }


def check_gate_invariants(db, *, alert: bool = True, days: int = LOOKBACK_DAYS) -> dict:
    """Measure the invariants and page once per breached kind. Returns the measurement."""
    found = gate_invariants(db, days=days)
    if alert:
        for kind, jobs in found.items():
            if jobs:
                _alert_invariant(kind, jobs)
    return found


def _alert_invariant(kind: str, jobs: list[tuple[str, int]]) -> None:
    from src.workers.ops_alerts import send_ops_alert

    _, headline, explanation = INVARIANTS[kind]
    total = sum(n for _, n in jobs)
    listed = ", ".join(f"{job_id[:8]} ({n})" for job_id, n in jobs[:_MAX_JOBS_LISTED])
    more = f" and {len(jobs) - _MAX_JOBS_LISTED} more" if len(jobs) > _MAX_JOBS_LISTED else ""
    subject = f"CRITICAL lead quality gate: {total} {headline}"
    body = (f"{explanation}\n\nRows: {total} across {len(jobs)} job(s): {listed}{more}.\n"
            f"Scope: done jobs started since {GATE_DEPLOYED_AT:%Y-%m-%d %H:%M} UTC and finished "
            f"in the last {LOOKBACK_DAYS} days.")
    _logger.error("Lead quality gate: %s rows %s (%d jobs)", total, kind, len(jobs))
    send_ops_alert("qualification_gate", kind, subject, body)


# ── yield ────────────────────────────────────────────────────────────────────

_SOURCE_EXPR = "coalesce(r.enrichment_data->>'source', '')"

_RUN_YIELD_SQL = f"""
SELECT {_SOURCE_EXPR} AS source, count(*) AS n,
       count(*) FILTER (WHERE {_HELD_AT_GATE}) AS held
FROM results r
WHERE r.job_id = :job_id AND r.is_duplicate = false AND {_SUBJECT}
GROUP BY 1
"""  # noqa: S608 -- splices only module constants; every value is bound

_BASELINE_YIELD_SQL = f"""
SELECT {_SOURCE_EXPR} AS source, count(*) AS n,
       count(*) FILTER (WHERE {_HELD_AT_GATE}) AS held
FROM results r {_CV_JOBS}
WHERE {_POST_GATE_DONE} AND j.id <> :job_id AND r.is_duplicate = false AND {_SUBJECT}
  AND lower(sc.county) = :county AND upper(sc.state) = :state AND sc.record_type = :record_type
GROUP BY 1
"""  # noqa: S608 -- splices only module constants; every value is bound

_HELD_REASONS_SQL = f"""
SELECT {_SOURCE_EXPR} AS source, r.enrichment_data->'{HOLD_KEY}' AS hold
FROM results r
WHERE r.job_id = :job_id AND r.is_duplicate = false AND {_SUBJECT}
  AND {_HELD_AT_GATE}
"""  # noqa: S608 -- splices only module constants; every value is bound


def _cohort(source: str | None) -> str:
    return source if source in _SOURCES else _OTHER


def _fold(rows) -> dict[str, dict[str, int]]:
    out: dict[str, dict[str, int]] = {}
    for r in rows:
        c = out.setdefault(_cohort(r["source"]), {"n": 0, "held": 0})
        c["n"] += int(r["n"])
        c["held"] += int(r["held"])
    return out


def _reason_counts(rows) -> dict[str, dict[str, int]]:
    """Frozen reasons of the run's held rows per cohort; a row without a usable record
    counts once as 'unrecorded' (held before #547, or a malformed record)."""
    from src.api.schemas import QualificationReason

    known = frozenset(QualificationReason.__args__)
    out: dict[str, dict[str, int]] = {}
    for r in rows:
        counts = out.setdefault(_cohort(r["source"]), {})
        hold = r["hold"]
        reasons = hold.get("reasons") if isinstance(hold, dict) and hold.get("policy") == POLICY_CODE_VIOLATION else None
        usable = [x for x in reasons if isinstance(x, str) and x in known] if isinstance(reasons, list) else []
        for reason in usable or [UNRECORDED]:
            counts[reason] = counts.get(reason, 0) + 1
    return out


def qualification_yield(db, *, job_id: str, county: str, state: str, record_type: str,
                        days: int = LOOKBACK_DAYS) -> dict:
    """The run's per-cohort pass counts, its cohort baselines and its held reasons."""
    params = {**_params(days=days), "job_id": job_id, "county": county.lower(),
              "state": state.upper(), "record_type": record_type}
    return {
        "run": _fold(db.execute(text(_RUN_YIELD_SQL), params).mappings()),
        "baseline": _fold(db.execute(text(_BASELINE_YIELD_SQL), params).mappings()),
        "reasons": _reason_counts(db.execute(text(_HELD_REASONS_SQL), params).mappings()),
    }


def _pass_rate(c: dict[str, int]) -> Fraction:
    """Exact percent: float subtraction reads 45/54 - 8/15 (exactly 30 points) as 29.99..."""
    return Fraction(100 * (c["n"] - c["held"]), c["n"]) if c["n"] else Fraction(0)


def _pass_pct(c: dict[str, int]) -> float:
    """For display only; the threshold compares _pass_rate."""
    return round(float(_pass_rate(c)), 1)


def evaluate_yield(measured: dict) -> tuple[list[dict], list[str]]:
    """(warnings, cohorts too small to judge). A cohort warns when its pass rate fell at
    least DROP_POINTS below its own baseline; zero qualified on a healthy baseline is that."""
    warnings: list[dict] = []
    unjudged: list[str] = []
    for cohort, run in sorted(measured["run"].items()):
        base = measured["baseline"].get(cohort, {"n": 0, "held": 0})
        if run["n"] < MIN_RUN_ROWS or base["n"] < MIN_BASELINE_ROWS:
            unjudged.append(cohort)
            continue
        # Exact, unrounded and inclusive: a drop of exactly DROP_POINTS warns (Codex P2 r1, r2).
        if _pass_rate(base) - _pass_rate(run) >= Fraction(DROP_POINTS):
            now, before = _pass_pct(run), _pass_pct(base)
            warnings.append({"kind": "qualification_collapse", "field": cohort, "run_pct": now,
                             "baseline_pct": before, "run_rows": run["n"], "held": run["held"],
                             "baseline_rows": base["n"],
                             "reasons": measured["reasons"].get(cohort, {})})
    return warnings, unjudged


def alert_yield(job: dict, warnings: list[dict]) -> None:
    """One page per collapsed cohort (county/state/record type/jurisdiction), not per job."""
    from src.workers.ops_alerts import send_ops_alert

    where = f"{job['county']}/{job['state']} {job['record_type']}"
    for w in warnings:
        reasons = ", ".join(f"{k} {v}" for k, v in sorted(w["reasons"].items(), key=lambda kv: -kv[1]))
        subject = (f"Lead quality: {where} {w['field']} job {str(job['id'])[:8]} passed "
                   f"{w['run_pct']}% vs {w['baseline_pct']}% baseline")
        body = (f"Job {job['id']} ({where}, jurisdiction {w['field']}): {w['run_rows']} code violations, "
                f"{w['held']} held back by the qualification gate, so {w['run_pct']}% passed. The same "
                f"jurisdiction's other runs since the gate passed {w['baseline_pct']}% of "
                f"{w['baseline_rows']} rows over {LOOKBACK_DAYS} days.\n"
                f"Why held (frozen with the hold): {reasons or 'none recorded'}.\n"
                "Nothing was billed for the held rows. A collapse usually means the owner, parcel or "
                "mailing source for this jurisdiction stopped answering during the run.")
        _logger.warning("%s", subject)
        send_ops_alert("qualification_yield",
                       f"{job['county']}/{job['state']}/{job['record_type']}/{w['field']}", subject, body)
