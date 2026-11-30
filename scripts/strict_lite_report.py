"""Read-only trial: what a stricter lead rule would hold back for one county, run by run.

    railway run --service worker python scripts/strict_lite_report.py [--county pierce] [--days 90] [--json]

The owner is deciding whether probate, pre_foreclosure, divorce and trustee_sale leads
should meet a stricter rule than today's (src/api/lead_actionability.py: a lead with
neither a property nor a mailing address is held and not billed). This measures one
candidate, "strict-lite", without changing anything: a lead also needs a parcel number, a
property address, a mailing address, a record date and a party name. The code-violation
policy's assessor-verified owner is deliberately NOT part of it: Pierce assessor names
are cleared by counsel only for Tacoma code violations (RCW 42.56.070(8)).

One REPEATABLE READ, READ ONLY transaction, closed without a commit, so Postgres refuses
any write. Prints counts and row ids only: no name, address or case number.

Per record type, over non-duplicate rows of finished runs in the window:
  * delivered: rows the runs kept as new leads;
  * held today: no address at all (already held and unbilled under the current rule);
  * newly held: has an address but fails strict-lite (the trial's real impact);
  * reasons: why the newly held rows fail (a row can have several).
Newly held row ids are listed so a person can review them before any decision.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

# `python scripts/strict_lite_report.py` puts scripts/ on the path, not the repo root.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy import text  # noqa: E402

from src.api.lead_actionability import (  # noqa: E402
    DELIVERY_EXCLUDED_KEY, NOT_QUALIFIED, OVER_QUOTA, has_address, not_privacy_suppressed_sql)

_READ_ONLY = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
RECORD_TYPES = ("probate", "pre_foreclosure", "divorce", "trustee_sale")
# Where a county's parcel shape is known it must match exactly (a lost leading zero or a
# placeholder is not a parcel); elsewhere any value carrying a digit counts.
_PARCEL_SHAPE = {"pierce": re.compile(r"[0-9]{10}"), "king": re.compile(r"[0-9]{10}")}
_HAS_DIGIT = re.compile(r"[0-9]")
_HAS_LETTER = re.compile(r"[A-Za-z]")
_PLACEHOLDER = "(enrichment unavailable)"

# Rows a run already withheld for another reason (over the plan limit, held by a
# qualification policy, or privacy-suppressed) were never delivered, so they are left out:
# the trial measures only leads customers actually received. A no-address hold stays in,
# so "held today" shows the current rule's share of the same cohort.
_ROWS_SQL = f"""
SELECT r.id::text AS id, j.id::text AS job_id, sc.record_type, r.parcel_id, r.property_address,
       r.mailing_address, r.date_recorded, r.party_name
FROM results r JOIN jobs j ON j.id = r.job_id AND j.user_id = r.user_id
JOIN scraper_configs sc ON sc.id = j.scraper_config_id AND sc.user_id = j.user_id
WHERE lower(sc.county) = :county AND sc.record_type = ANY(:types)
  AND j.status = 'done' AND j.created_at > now() - make_interval(days => :days)
  AND NOT r.is_duplicate
  AND {not_privacy_suppressed_sql("r")}
  AND COALESCE(r.enrichment_data::jsonb->>'{DELIVERY_EXCLUDED_KEY}', '')
      NOT IN ('{OVER_QUOTA}', '{NOT_QUALIFIED}')
"""  # noqa: S608 -- module constants only; values are bound


def _text(value: Any) -> str:
    return value.strip() if isinstance(value, str) else ""


def _usable(value: Any) -> bool:
    t = _text(value)
    return bool(t) and t != _PLACEHOLDER


def strict_lite_reasons(row: dict, county: str) -> list[str]:
    """Why a row fails strict-lite; [] when it passes. Pure: no I/O."""
    reasons = []
    # Trustee notices print about a third of Pierce parcels with dashes ("0320-10-4064",
    # kept as printed since #184); the shape is judged on the digits alone.
    parcel = re.sub(r"[\s-]", "", _text(row.get("parcel_id")))
    shape = _PARCEL_SHAPE.get(county)
    if not (shape.fullmatch(parcel) if shape else _HAS_DIGIT.search(parcel)):
        reasons.append("no_parcel")
    if not _usable(row.get("property_address")):
        reasons.append("no_property_address")
    if not _usable(row.get("mailing_address")):
        reasons.append("no_mailing_address")
    if not _HAS_DIGIT.search(_text(row.get("date_recorded"))):
        reasons.append("no_record_date")
    if not _HAS_LETTER.search(_text(row.get("party_name"))):
        reasons.append("no_party_name")
    return reasons


def classify(row: dict, county: str) -> tuple[str, list[str]]:
    """("held_today" | "newly_held" | "passes", reasons) for one delivered row."""
    if not has_address(row):
        return "held_today", []
    reasons = strict_lite_reasons(row, county)
    return ("newly_held" if reasons else "passes"), reasons


def build_report(rows: list[dict], county: str, days: int) -> dict:
    by_type: dict[str, Counter] = defaultdict(Counter)
    reasons_by_type: dict[str, Counter] = defaultdict(Counter)
    newly_held: dict[str, list[str]] = defaultdict(list)
    for row in rows:
        rt = row["record_type"]
        state, reasons = classify(row, county)
        by_type[rt]["delivered"] += 1
        by_type[rt][state] += 1
        reasons_by_type[rt].update(reasons)
        if state == "newly_held":
            newly_held[rt].append(row["id"])
    return {
        "county": county, "days": days,
        "types": {rt: {**dict(by_type[rt]), "reasons": dict(reasons_by_type[rt]),
                       "newly_held_ids": sorted(newly_held[rt])}
                  for rt in sorted(by_type)},
    }


def render(report: dict) -> str:
    out = [f"Strict-lite trial, {report['county']}, last {report['days']} days "
           "(non-duplicate rows of finished runs). Nothing is changed."]
    for rt, t in report["types"].items():
        out.append(f"\n{rt}: delivered {t.get('delivered', 0)}, held today {t.get('held_today', 0)}, "
                   f"newly held {t.get('newly_held', 0)}, passes {t.get('passes', 0)}")
        if t["reasons"]:
            out.append("  newly held because: " + ", ".join(f"{k} {v}" for k, v in sorted(t["reasons"].items())))
        for rid in t["newly_held_ids"]:
            out.append(f"  review: {rid}")
    return "\n".join(out)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--county", default="pierce")
    ap.add_argument("--days", type=int, default=90)
    ap.add_argument("--json", action="store_true", help="print the report as JSON")
    args = ap.parse_args()
    county = args.county.strip().lower()
    if not re.fullmatch(r"[a-z ]{2,40}", county) or not 1 <= args.days <= 730:
        print("Refusing: --county must be a county name and --days 1-730", file=sys.stderr)
        return 2
    from src.db.session import system_sync_session

    try:
        with system_sync_session() as db:
            db.execute(text(_READ_ONLY))
            rows = [dict(r._mapping) for r in db.execute(
                text(_ROWS_SQL), {"county": county, "types": list(RECORD_TYPES), "days": args.days})]
            db.rollback()
    except Exception as exc:  # noqa: BLE001 -- never echo rows or bound values
        print(f"Report failed: {type(exc).__name__}", file=sys.stderr)
        return 1
    report = build_report(rows, county, args.days)
    print(json.dumps(report, indent=2) if args.json else render(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
