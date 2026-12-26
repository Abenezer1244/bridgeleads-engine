"""Per-run data-quality coverage, judged against the county x record-type baseline.

WHY THIS EXISTS
---------------
On 2026-10-02 the owner found by hand that every Clark and Benton probate lead had
no mailing address. Nothing had noticed: Clark job 62404bd0 delivered 1,335 rows
with 1,335 parcels, 1,292 property addresses and 0 mailing addresses, and its log
said "Enrichment complete: addresses added". A run that looks like that is
suspicious on its face, and it is also exactly what a county portal changing its
layout, a source cooling down for a day, or a parser regression looks like.

WHAT IT DOES
------------
For each finished job it measures, over the run's NEW (non-duplicate) rows, the
share carrying a parcel, property address, mailing address, phone, email,
auction date and principal owing, plus the share of mailing addresses that equal
the property address and the mailing-source mix. It then compares the shares with
the same county x record type over the trailing window (other done jobs), and
raises an ops alert (e-mail + durable audit_events row, src/workers/ops_alerts.py)
when a share has collapsed against that baseline, or when every mailing address
is an echo of the property address where the baseline was not.

WHAT IT NEVER DOES
------------------
It never fails, pauses or re-runs a job, never writes to results or jobs, never
reads PII (presence is a NULL check on the encrypted columns), and a low share
with no baseline is not an alert: some sources legitimately have no mailing data,
and the first runs of a new county are the baseline being born. A collapse is
measured, not assumed. The checked marker lives in Redis so a job is judged once.
"""
from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import text

from src.scrapers.king_tax_state import SOURCE as KING_TAX_SOURCE
from src.utils.logger import setup_logger
from src.workers import qualification_quality as qq

_logger = setup_logger("workers.data_quality")

FIELDS = ("parcel_id", "property_address", "mailing_address", "phone", "email",
          "auction_date", "default_amount")
# A share must have fallen by this many points, from a baseline built on at least
# this many rows, on a run of at least this many rows, before it is a warning.
DROP_POINTS = 30.0
MIN_BASELINE_ROWS = 50
MIN_RUN_ROWS = 10
# A field the baseline itself rarely has (auction date on probate, principal owing
# outside pre-foreclosure) is not compared: its absence is the normal shape.
MIN_BASELINE_PCT = 5.0
# "Every mailing address is the property address" is the shape of a situs echo.
ECHO_RUN_PCT = 95.0
ECHO_BASELINE_PCT = 70.0
BASELINE_DAYS = 90
SWEEP_LOOKBACK_HOURS = 24
# Per tick. A judged job costs three indexed queries, so this is cheap; it only has
# to exceed the busiest day's finished-job count so nothing ages out unjudged.
SWEEP_MAX_JOBS = 500
_CHECKED_TTL_S = 14 * 24 * 3600

_COUNTS = """
SELECT count(*) AS n,
       count(r.parcel_id) FILTER (WHERE r.parcel_id <> '') AS parcel_id,
       count(r.property_address) FILTER (WHERE r.property_address <> '') AS property_address,
       count(r.mailing_address) FILTER (WHERE r.mailing_address <> '') AS mailing_address,
       count(r.phone) AS phone,
       count(r.email) AS email,
       count(r.auction_date) AS auction_date,
       count(r.default_amount) AS default_amount,
       count(*) FILTER (WHERE r.mailing_address IS NOT NULL AND r.property_address IS NOT NULL
                          AND upper(btrim(r.mailing_address)) = upper(btrim(r.property_address))) AS echo,
       count(*) FILTER (WHERE jsonb_typeof(r.enrichment_data::jsonb) = 'object'
                          AND r.enrichment_data::jsonb ->> 'mailing_lookup_deferred' = 'true') AS deferred
FROM results r
"""

_RUN_SQL = _COUNTS + "WHERE r.job_id = :job_id AND NOT r.is_duplicate"

_BASELINE_SQL = _COUNTS + """
JOIN jobs j ON j.id = r.job_id
JOIN scraper_configs sc ON sc.id = j.scraper_config_id
WHERE NOT r.is_duplicate AND j.status = 'done' AND j.id <> :job_id
  AND j.finished_at >= :since
  AND lower(sc.county) = :county AND upper(sc.state) = :state AND sc.record_type = :record_type
"""

_SOURCES_SQL = """
SELECT coalesce(r.enrichment_data::jsonb ->> 'mailing_source', 'unstamped') AS source, count(*) AS n
FROM results r
WHERE r.job_id = :job_id AND NOT r.is_duplicate AND r.mailing_address IS NOT NULL
  AND jsonb_typeof(r.enrichment_data::jsonb) = 'object'
GROUP BY 1 ORDER BY 2 DESC
"""

_JOB_SQL = """
SELECT j.id, j.finished_at, lower(sc.county) AS county, upper(sc.state) AS state, sc.record_type,
       sc.skip_trace_enabled
FROM jobs j JOIN scraper_configs sc ON sc.id = j.scraper_config_id
WHERE j.id = :job_id
"""

# Phone and e-mail only exist when the customer bought skip tracing for the config;
# judging them on a config that did not is a false alarm, not a collapse.
_SKIP_TRACE_FIELDS = frozenset({"phone", "email"})

# VOLUME (P0-08). A source that silently returns nothing still finishes DONE with
# 0 leads, and the coverage check above never judges a run that small. So every
# run's raw scrape count (jobs.records_found) is also judged against what the same
# county x record type x document selection produced per day of window over the
# baseline, among runs whose window is comparable (a 7-day run on a lagged county
# is not judged against 90-day runs that reach past the lag).
VOLUME_MIN_BASELINE_JOBS = 5
# Alert when the run found this share of the expected count or less, and the
# expected count is high enough that it is not chance: P(X <= 2 | lambda 10) ~ 0.3%.
VOLUME_DROP_RATIO = 0.2
VOLUME_MIN_EXPECTED = 10.0
# Auctions arrive in batches and zero upcoming is legitimate; trustee_sale has its
# own stale-source failure (src/scrapers/trustee_sale.py).
VOLUME_SKIP_RECORD_TYPES = frozenset({"trustee_sale"})

# A run's window in days, from its resolved MM/DD/YYYY bounds (NULL if malformed).
_VOLUME_SQL = """
WITH me AS (
  SELECT j.id, j.records_found, lower(sc.county) AS county, upper(sc.state) AS state,
         sc.record_type,
         -- the document selection, order and repeats ignored
         (CASE WHEN jsonb_typeof(sc.doc_types::jsonb) = 'array' THEN (SELECT coalesce(jsonb_agg(DISTINCT e ORDER BY e), '[]'::jsonb) FROM jsonb_array_elements_text(sc.doc_types::jsonb) e) ELSE sc.doc_types::jsonb END) AS doc_types,
         (CASE WHEN j.date_from ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
              AND j.date_to ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
         THEN to_date(j.date_to, 'MM/DD/YYYY') - to_date(j.date_from, 'MM/DD/YYYY') + 1 END) AS days
  FROM jobs j JOIN scraper_configs sc ON sc.id = j.scraper_config_id
  WHERE j.id = :job_id
), base AS (
  SELECT j.records_found::float / w.days AS rate
  FROM jobs j
  JOIN scraper_configs sc ON sc.id = j.scraper_config_id
  CROSS JOIN LATERAL (SELECT (CASE WHEN j.date_from ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
              AND j.date_to ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
         THEN to_date(j.date_to, 'MM/DD/YYYY') - to_date(j.date_from, 'MM/DD/YYYY') + 1 END) AS days) w
  CROSS JOIN me
  WHERE j.status = 'done' AND j.id <> me.id AND j.finished_at >= :since
    AND j.records_found IS NOT NULL AND w.days > 0
    AND lower(sc.county) = me.county AND upper(sc.state) = me.state
    AND sc.record_type = me.record_type
    AND (CASE WHEN jsonb_typeof(sc.doc_types::jsonb) = 'array' THEN (SELECT coalesce(jsonb_agg(DISTINCT e ORDER BY e), '[]'::jsonb) FROM jsonb_array_elements_text(sc.doc_types::jsonb) e) ELSE sc.doc_types::jsonb END) IS NOT DISTINCT FROM me.doc_types
    AND w.days BETWEEN me.days * 0.5 AND me.days * 2
)
SELECT me.records_found, me.days, me.record_type, me.state, me.doc_types,
       (SELECT count(*) FROM base) AS baseline_jobs,
       (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY rate) FROM base) AS median_rate
FROM me
"""


# King WA (king_checks). A name a sweep found later was still missing when the run finished,
# so the marks it left count too: otherwise every past run would look better than a new one.
ALL_DUPLICATE_RUNS = 3
_KING_DOC_WORDS = {
    "probate": ("DEATH",), "death_certificate": ("DEATH",),
    "divorce": ("DISSOLUTION", "DIVORCE", "DECREE"),
    "pre_foreclosure": ("TRUSTEE", "DEFAULT", "LIS PENDENS", "FORECLOSURE"),
    "trustee_sale": ("TRUSTEE SALE",),
}
_KING_JOBS = """
me AS (SELECT id, scraper_config_id, finished_at FROM jobs WHERE id = :job_id),
king AS (
  SELECT j.id, j.scraper_config_id, j.finished_at FROM jobs j
  JOIN scraper_configs sc ON sc.id = j.scraper_config_id
  WHERE j.status = 'done' AND lower(sc.county) = 'king' AND upper(sc.state) = 'WA'
    AND sc.record_type = :record_type AND j.finished_at >= :since
    AND j.finished_at < (SELECT finished_at FROM me)
)"""
_KING_OWNER_SQL = f"""WITH {_KING_JOBS}, prev AS (
  SELECT k.id FROM king k JOIN me ON me.scraper_config_id = k.scraper_config_id
  ORDER BY k.finished_at DESC LIMIT 1
), leads AS (
  SELECT r.job_id,
         (r.party_name IS NULL OR btrim(r.party_name) = ''
          OR coalesce(r.enrichment_data::jsonb->'qualification_hold'->'reasons', '[]'::jsonb) ? 'missing_owner'
          OR coalesce(r.enrichment_data::jsonb->>'owner_recovery_outcome', '') = 'found'
          OR coalesce(r.enrichment_data::jsonb->>'cv_owner_recovery_outcome', '') = 'found') AS missing
  FROM results r
  WHERE NOT r.is_duplicate AND (r.job_id = :job_id OR r.job_id IN (SELECT id FROM king))
)
SELECT count(*) FILTER (WHERE job_id = :job_id) AS run_n,
       count(*) FILTER (WHERE job_id = :job_id AND missing) AS run_missing,
       count(*) FILTER (WHERE job_id = (SELECT id FROM prev)) AS prev_n,
       count(*) FILTER (WHERE job_id = (SELECT id FROM prev) AND missing) AS prev_missing,
       count(*) FILTER (WHERE job_id <> :job_id) AS base_n,
       count(*) FILTER (WHERE job_id <> :job_id AND missing) AS base_missing
FROM leads
"""  # noqa: S608 -- splices only a module constant; every value is bound
_KING_TYPES_SQL = """
SELECT r.doc_type, CASE WHEN json_typeof(r.enrichment_data) = 'object'
                        THEN r.enrichment_data->>'source' END AS source, count(*) AS n
FROM results r WHERE r.job_id = :job_id GROUP BY 1, 2
"""
_KING_REPEATS_SQL = """
SELECT j.breakdown_already_delivered AS delivered,
       coalesce(j.breakdown_new = 0 AND j.breakdown_already_delivered >= 10, false) AS repeats
FROM jobs j JOIN jobs me ON me.id = :job_id
WHERE j.scraper_config_id = me.scraper_config_id AND j.status = 'done'
  AND j.finished_at <= me.finished_at
ORDER BY j.finished_at DESC LIMIT :limit
"""


def volume(db, job_id: str, *, days: int = BASELINE_DAYS) -> dict | None:
    """This run's raw scrape count and its comparable baseline (counts only, no PII)."""
    row = db.execute(text(_VOLUME_SQL), {
        "job_id": job_id, "since": datetime.now(UTC) - timedelta(days=days),
    }).mappings().one_or_none()
    return dict(row) if row is not None else None


def _volume_key(job, warning: dict) -> str:
    """Cooldown key: one silent county x state x record type x document selection
    pages once, however many tenants run it; a different selection is its own."""
    import hashlib
    import json

    sel = warning.get("doc_types")
    tag = "all" if sel is None else hashlib.sha256(
        json.dumps(sel, sort_keys=True).encode()).hexdigest()[:8]
    return f"{job['county']}/{job['state']}/{job['record_type']}/{tag}"


def evaluate_volume(v: dict | None) -> dict | None:
    """A warning when the run found far fewer records than its baseline predicts."""
    if (v is None or v["record_type"] in VOLUME_SKIP_RECORD_TYPES
            or v["records_found"] is None or not v["days"] or v["days"] <= 0
            or v["baseline_jobs"] < VOLUME_MIN_BASELINE_JOBS or v["median_rate"] is None):
        return None
    expected = float(v["median_rate"]) * int(v["days"])
    if expected >= VOLUME_MIN_EXPECTED and v["records_found"] <= VOLUME_DROP_RATIO * expected:
        return {"kind": "volume_collapse", "found": int(v["records_found"]),
                "expected": round(expected, 1), "window_days": int(v["days"]),
                "baseline_jobs": int(v["baseline_jobs"]), "doc_types": v.get("doc_types")}
    return None


_RECENT_DONE_SQL = """
SELECT j.id FROM jobs j
WHERE j.status = 'done' AND j.finished_at >= :since
ORDER BY j.finished_at DESC LIMIT :limit
"""


def _shares(row) -> dict:
    n = int(row["n"] or 0)
    out = {"rows": n, "pct": {}, "echo_pct": 0.0, "deferred": int(row["deferred"] or 0)}
    for f in FIELDS:
        out["pct"][f] = round(100.0 * int(row[f] or 0) / n, 1) if n else 0.0
    mailing = int(row["mailing_address"] or 0)
    out["echo_pct"] = round(100.0 * int(row["echo"] or 0) / mailing, 1) if mailing else 0.0
    return out


def run_coverage(db, job_id: str) -> dict:
    """Coverage shares over the run's NEW rows, plus its mailing-source mix."""
    row = db.execute(text(_RUN_SQL), {"job_id": job_id}).mappings().one()
    out = _shares(row)
    out["mailing_sources"] = {
        r["source"]: int(r["n"])
        for r in db.execute(text(_SOURCES_SQL), {"job_id": job_id}).mappings()
    }
    return out


def baseline_coverage(db, *, job_id: str, county: str, state: str, record_type: str,
                      days: int = BASELINE_DAYS) -> dict:
    """The same shares over this county x record type's OTHER done jobs in the window."""
    row = db.execute(text(_BASELINE_SQL), {
        "job_id": job_id, "county": county.lower(), "state": state.upper(),
        "record_type": record_type, "since": datetime.now(UTC) - timedelta(days=days),
    }).mappings().one()
    return _shares(row)


def evaluate(run: dict, baseline: dict, *, skip_trace: bool = True) -> list[dict]:
    """Warnings for this run. Empty when the run is within its baseline, when there
    is no baseline worth the name, or when the run is too small to judge. Phone and
    e-mail are judged only when the config has skip tracing on."""
    warnings: list[dict] = []
    if run["rows"] < MIN_RUN_ROWS or baseline["rows"] < MIN_BASELINE_ROWS:
        return warnings
    for f in FIELDS:
        base, now = baseline["pct"][f], run["pct"][f]
        if base < MIN_BASELINE_PCT or (f in _SKIP_TRACE_FIELDS and not skip_trace):
            continue
        if now + DROP_POINTS < base:
            warnings.append({"field": f, "run_pct": now, "baseline_pct": base,
                             "kind": "coverage_collapse"})
    if (run["pct"]["mailing_address"] > 0 and run["echo_pct"] >= ECHO_RUN_PCT
            and baseline["echo_pct"] < ECHO_BASELINE_PCT):
        warnings.append({"field": "mailing_address", "run_pct": run["echo_pct"],
                         "baseline_pct": baseline["echo_pct"], "kind": "mailing_echoes_property"})
    return warnings


def king_checks(db, job: dict) -> list[dict]:
    """King WA only: leads with no owner, rows of another type, and runs with nothing new.

    Each is reported when it STARTS: a run whose predecessor already showed it says nothing."""
    if job["county"] != "king" or job["state"] != "WA":
        return []
    params = {"job_id": str(job["id"]), "record_type": job["record_type"],
              "since": datetime.now(UTC) - timedelta(days=BASELINE_DAYS)}
    found: list[dict] = []

    row = db.execute(text(_KING_OWNER_SQL), params).mappings().one()
    base = 100.0 * row["base_missing"] / row["base_n"] if row["base_n"] else 0.0
    now, before = (100.0 * row[m] / row[n] if row[n] >= MIN_RUN_ROWS else None
                   for m, n in (("run_missing", "run_n"), ("prev_missing", "prev_n")))
    if (now is not None and row["base_n"] >= MIN_BASELINE_ROWS and now > base + DROP_POINTS
            and not (before is not None and before > base + DROP_POINTS)):
        found.append({"kind": "king_missing_owner", "run_pct": round(now, 1),
                      "baseline_pct": round(base, 1), "rows": row["run_n"]})

    wrong = sum(r["n"] for r in db.execute(text(_KING_TYPES_SQL), params).mappings()
                if not _king_type_matches(job["record_type"], r["doc_type"], r["source"]))
    if wrong:
        found.append({"kind": "king_wrong_type_saved", "rows": wrong})

    recent = db.execute(text(_KING_REPEATS_SQL), {**params, "limit": ALL_DUPLICATE_RUNS + 1}).all()
    # Exactly the Nth in a row: one overlapping window is normal, and the N+1th is old news.
    streak = next((i for i, r in enumerate(recent) if not r.repeats), len(recent))
    if streak == ALL_DUPLICATE_RUNS:
        found.append({"kind": "king_all_duplicates", "runs": streak, "rows": recent[0].delivered})
    return found


def _king_type_matches(record_type: str, doc_type: str | None, source: str | None) -> bool:
    from src.api.lead_qualification import OWNER_SOURCE_BY_SOURCE
    from src.scrapers.king_record_type import wrong_type

    if record_type == "code_violation":
        return source in OWNER_SOURCE_BY_SOURCE
    if record_type == "tax_delinquent":
        return source == KING_TAX_SOURCE
    words = _KING_DOC_WORDS.get(record_type)
    return words is None or (wrong_type(record_type, doc_type) is None
                             and any(w in (doc_type or "").upper() for w in words))


_KING_TEXT = {
    "king_missing_owner": ("owner names missing", "{run_pct}% of {rows} leads came back with no owner name; "
                           "the usual share is {baseline_pct}%."),
    "king_wrong_type_saved": ("records of another type", "{rows} saved row(s) carry a document type or source "
                              "that does not belong to this list."),
    "king_all_duplicates": ("nothing new", "{runs} runs in a row found only leads already delivered "
                            "({rows} in the latest). The source may have stopped updating."),
}


def _alert_king(job: dict, warnings: list[dict]) -> None:
    from src.workers.ops_alerts import send_ops_alert

    for w in warnings:
        title, body = _KING_TEXT[w["kind"]]
        send_ops_alert(w["kind"], f"king/WA/{job['record_type']}", f"King {job['record_type']}: {title}",
                       f"Job {job['id']}: {body.format(**w)}")


def _format(job: dict, run: dict, baseline: dict, warnings: list[dict]) -> tuple[str, str]:
    where = f"{job['county']}/{job['state']} {job['record_type']}"
    subject = f"Data quality: {where} job {str(job['id'])[:8]} fell below its baseline"
    lines = [f"Job {job['id']} ({where}), {run['rows']} new rows; baseline {baseline['rows']} rows "
             f"over {BASELINE_DAYS} days.", ""]
    for w in warnings:
        if w["kind"] == "coverage_collapse":
            lines.append(f"- {w['field']}: {w['run_pct']}% this run vs {w['baseline_pct']}% baseline")
        else:
            lines.append(f"- mailing == property on {w['run_pct']}% of mailing addresses "
                         f"(baseline {w['baseline_pct']}%): possible situs echo")
    lines.append("")
    lines.append("Coverage this run: " + ", ".join(f"{f} {run['pct'][f]}%" for f in FIELDS))
    lines.append("Mailing sources: " + (", ".join(f"{k} {v}" for k, v in run["mailing_sources"].items()) or "none"))
    lines.append(f"Deferred mailing lookups: {run['deferred']}")
    return subject, "\n".join(lines)


def check_job(db, job_id: str, *, alert: bool = True) -> dict:
    """Measure one finished job, alert on a collapse (unless ``alert`` is off, as the
    read-only report script does). Returns the measurement."""
    job = db.execute(text(_JOB_SQL), {"job_id": job_id}).mappings().one_or_none()
    if job is None:
        return {"job_id": job_id, "skipped": "no such job"}
    run = run_coverage(db, job_id)
    baseline = baseline_coverage(db, job_id=job_id, county=job["county"], state=job["state"],
                                 record_type=job["record_type"])
    warnings = evaluate(run, baseline, skip_trace=bool(job["skip_trace_enabled"]))
    # Judged whatever the run's size: a silent source is exactly the 0-row run.
    volume_warning = evaluate_volume(volume(db, job_id))
    # Code violations: the share the qualification gate let through, per jurisdiction,
    # against that jurisdiction's own post-gate runs (src/workers/qualification_quality.py).
    yield_warnings: list[dict] = []
    qualification = None
    if job["record_type"] == "code_violation":
        measured = qq.qualification_yield(db, job_id=job_id, county=job["county"],
                                          state=job["state"], record_type=job["record_type"])
        yield_warnings, unjudged = qq.evaluate_yield(measured)
        qualification = {**measured, "unjudged": unjudged}
    king_warnings = king_checks(db, job)
    report = {"job_id": job_id, "county": job["county"], "state": job["state"],
              "record_type": job["record_type"], "run": run, "baseline": baseline,
              "qualification": qualification,
              "warnings": (warnings + ([volume_warning] if volume_warning else []) + yield_warnings
                           + king_warnings)}
    if king_warnings and alert:
        _alert_king(job, king_warnings)
    if yield_warnings and alert:
        qq.alert_yield(job, yield_warnings)
    if volume_warning and alert:
        from src.workers.ops_alerts import send_ops_alert

        where = f"{job['county']}/{job['state']} {job['record_type']}"
        v = volume_warning
        _logger.warning("Data quality: %s job %s found %d, expected ~%s", where,
                        str(job["id"])[:8], v["found"], v["expected"])
        send_ops_alert(
            "data_quality_volume", _volume_key(job, v),
            f"Data volume: {where} job {str(job['id'])[:8]} found {v['found']} records, "
            f"expected about {v['expected']}",
            f"Job {job['id']} ({where}) scraped {v['found']} records over a "
            f"{v['window_days']}-day window. The median of {v['baseline_jobs']} comparable "
            f"runs over {BASELINE_DAYS} days predicts about {v['expected']}. The source may "
            "have gone silent, or the scraper stopped extracting.",
        )
    if warnings and alert:
        from src.workers.ops_alerts import send_ops_alert

        subject, body = _format(job, run, baseline, warnings)
        _logger.warning("%s: %s", subject, "; ".join(
            f"{w['field']} {w['run_pct']}% vs {w['baseline_pct']}%" for w in warnings))
        send_ops_alert("data_quality", f"{job['county']}/{job['record_type']}", subject, body)
    elif not report["warnings"]:  # a volume-only collapse is not "within baseline"
        _logger.info("Data quality: job %s (%s/%s) within baseline; mailing %.1f%% of %d rows",
                     job_id[:8], job["county"], job["record_type"],
                     run["pct"]["mailing_address"], run["rows"])
    return report


def _checked_key(job_id: str) -> str:
    # v2: the qualification-yield check joined check_job; jobs judged before it shipped
    # are judged once more (coverage alerts repeat only outside their cooldown).
    return f"bl:dq:checked:v2:{job_id}"


def run_data_quality_sweep(*, lookback_hours: int = SWEEP_LOOKBACK_HOURS,
                           limit: int = SWEEP_MAX_JOBS) -> dict:
    """Judge every job that finished in the lookback window once. Bounded; never raises
    for one job's failure; the Redis marker is best-effort (a lost marker re-judges a
    job, which only repeats an alert already in its cooldown)."""
    from src.db.session import system_sync_session

    stats = {"checked": 0, "warned": 0, "skipped": 0}
    try:
        import redis as _redis

        from src.config import settings

        client = _redis.Redis.from_url(settings.REDIS_URL, socket_timeout=2)
    except Exception:  # noqa: BLE001 -- marker is best-effort
        client = None
    with system_sync_session() as db:
        since = datetime.now(UTC) - timedelta(hours=lookback_hours)
        job_ids = [r["id"] for r in db.execute(text(_RECENT_DONE_SQL), {"since": since, "limit": limit}).mappings()]
        for job_id in job_ids:
            key = _checked_key(str(job_id))
            token = uuid.uuid4().hex
            # Claim first with a short TTL so two ticks never judge the same job at
            # once; the 14-day "judged" mark is written only AFTER a successful check.
            # A check that fails releases ITS OWN claim (compare-and-delete on the
            # token, so an expired claim never deletes a newer worker's), and a
            # transient DB error never silences a job for two weeks (Codex P1/P2).
            try:
                if client is not None and not client.set(key, token, nx=True, ex=_CLAIM_TTL_S):
                    stats["skipped"] += 1
                    continue
            except Exception:  # noqa: BLE001
                pass
            try:
                report = check_job(db, str(job_id))
            except Exception as exc:  # noqa: BLE001 -- one bad job never stops the sweep
                _logger.error("Data quality check failed for job %s: %s", str(job_id)[:8], str(exc)[:160])
                db.rollback()
                _release(client, key, token)
                continue
            _mark_judged(client, key, token)
            stats["checked"] += 1
            if report.get("warnings"):
                stats["warned"] += 1
        # Recurring, not once per job: a delivered row can lose a value, and a dialer or a
        # paid lookup can act on a row, long after its run was judged.
        try:
            breaches = qq.check_gate_invariants(db)
            stats["gate_breaches"] = sum(len(jobs) for jobs in breaches.values())
        except Exception as exc:  # noqa: BLE001 -- the coverage sweep above already ran
            _logger.error("Lead quality gate check failed: %s", str(exc)[:160])
            db.rollback()
    return stats


_CLAIM_TTL_S = 600
_RELEASE_LUA = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) end return 0"


def _release(client, key: str, token: str) -> None:
    try:
        if client is not None:
            client.eval(_RELEASE_LUA, 1, key, token)
    except Exception:  # noqa: BLE001
        pass


# Mark judged only over OUR claim, or over nothing (our claim expired mid-check, and
# the check still succeeded). A newer worker's live claim is left to that worker.
_MARK_LUA = ("local v = redis.call('get', KEYS[1]) "
             "if v == ARGV[1] or not v then return redis.call('set', KEYS[1], '1', 'EX', ARGV[2]) end "
             "return 0")


def _mark_judged(client, key: str, token: str) -> None:
    try:
        if client is not None:
            client.eval(_MARK_LUA, 1, key, token, _CHECKED_TTL_S)
    except Exception:  # noqa: BLE001
        pass


try:  # pragma: no cover -- registration only
    from src.workers import app

    @app.task(name="src.workers.data_quality.data_quality_sweep")
    def data_quality_sweep() -> dict:
        """Beat entry point: see run_data_quality_sweep."""
        stats = run_data_quality_sweep()
        _logger.info("Data quality sweep: %d checked, %d warned, %d already judged",
                     stats["checked"], stats["warned"], stats["skipped"])
        return stats
except Exception as exc:  # pragma: no cover -- import-time safety only
    _logger.debug("Data quality task not registered: %s", str(exc)[:120])
