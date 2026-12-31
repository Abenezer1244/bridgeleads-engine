"""Print the health of every active county and record type (read-only).

    python -m scripts.county_health [county ...]
"""
from __future__ import annotations

import sys

from sqlalchemy import text

from src.db.session import SyncSessionLocal
from src.workers.scheduler_helpers.type_health import GOOD, current_state


def main(counties: list[str]) -> int:
    with SyncSessionLocal() as db:
        rows = db.execute(text(
            "SELECT county, record_types, health_status, type_health FROM county_connectors "
            "WHERE active ORDER BY lower(county)")).all()
        db.rollback()
    missing = set(counties) - {r.county.lower() for r in rows}
    if missing or not rows:
        print("no active connector for: " + (", ".join(sorted(missing)) or "any county"))
        return 2
    bad = 0
    print(f"{'county':<14}{'record type':<18}{'state':<22}{'records':>7}  {'last good':<17}{'failing since':<17}detail")
    for r in rows:
        if counties and r.county.lower() not in counties:
            continue
        for rt in r.record_types or []:
            e = (r.type_health or {}).get(rt) or {}
            state = current_state(e)
            bad += state not in GOOD
            when = [str(e.get(k) or "-")[:16] for k in ("last_success_at", "failing_since")]
            found = "-" if e.get("records") is None else e["records"]
            print(f"{r.county.lower():<14}{rt:<18}{state:<22}{found:>7}  "
                  f"{when[0]:<17}{when[1]:<17}{e.get('detail') or ''}")
    print(f"{bad} not proven good")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main([c.lower() for c in sys.argv[1:]]))
