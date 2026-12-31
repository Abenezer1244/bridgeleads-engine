"""Detach past trustee sales from pre_foreclosure leads filed after the sale day.

The matcher's past-sale pass attached a sale that had already run to any lead on the
same parcel or address, even one recorded after the sale day. That filing is a later
event (a Pierce lis pendens recorded in November showed a September sale and its
amount "stated in notice"). `past_sale_can_describe` now stops new attachments;
this clears the ones already stored, the same way a cancelled notice is cleared
(src/workers/nts_crawler.py::_cancel_notices): auction_date, default_amount,
nts_match_confidence, nts_notice_id and enrichment_data.nts. The previous values are
kept under enrichment_data.nts_detached for audit.

Only rows whose auction date came from a notice (nts_notice_id set) are touched, and
every UPDATE re-checks the row's own condition, so a row a live notice has since
re-claimed is left alone.

--apply needs the deployed worker to carry the matcher fix; otherwise the next match
pass would re-attach what this clears. The check reads RAILWAY_GIT_COMMIT_SHA and
looks for `past_sale_can_describe(` in that commit's matcher source. That variable comes
from the service's configuration, not from a running container, so before --apply also
confirm the worker's active deployment is that commit (`railway deployment list
--service worker`), and re-run the dry run after the next match beat: it must print 0.

    railway run --service worker python scripts/repair_nts_past_sale_before_filing.py
    railway run --service worker python scripts/repair_nts_past_sale_before_filing.py --apply

Dry run by default. Prints counts and row ids only (no names or addresses).
"""
from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from sqlalchemy import text  # noqa: E402

_ED = "(CASE WHEN jsonb_typeof(r.enrichment_data::jsonb) = 'object' THEN r.enrichment_data::jsonb ELSE '{}'::jsonb END)"

# The defect, stated once: a stored past sale earlier than the lead's own filing.
_CONDITION = """
    sc.record_type = 'pre_foreclosure'
    AND r.nts_notice_id IS NOT NULL
    AND r.auction_date IS NOT NULL AND r.date_recorded_parsed IS NOT NULL
    AND r.auction_date < r.date_recorded_parsed
    -- A sale still ahead is the live pass's (the matcher's own `today` is the UTC date).
    AND r.auction_date < (now() AT TIME ZONE 'UTC')::date
"""

_SELECT = f"""
    SELECT r.id::text AS id, lower(sc.county) AS county, r.is_duplicate
    FROM results r JOIN jobs j ON j.id = r.job_id
    JOIN scraper_configs sc ON sc.id = j.scraper_config_id
    WHERE {_CONDITION}
    ORDER BY r.id
"""  # noqa: S608 -- module constants only

_DETACH = f"""
    UPDATE results r SET
        auction_date = NULL, default_amount = NULL,
        nts_match_confidence = NULL, nts_notice_id = NULL,
        enrichment_data = ({_ED} - 'nts') || jsonb_build_object('nts_detached', jsonb_build_object(
            'reason', 'past_sale_before_filing',
            'detached_at', now(),
            'auction_date', r.auction_date,
            'default_amount', r.default_amount,
            'nts_match_confidence', r.nts_match_confidence,
            'nts_notice_id', r.nts_notice_id,
            'nts', {_ED} -> 'nts'))
    FROM jobs j, scraper_configs sc
    WHERE r.id = CAST(:rid AS uuid) AND j.id = r.job_id AND sc.id = j.scraper_config_id
      AND {_CONDITION}
"""  # noqa: S608 -- module constants only; the row id is bound


def commit_has_fix(sha: str) -> bool:
    """True when commit `sha` (as known to this checkout) carries the matcher fix.
    Only a hex id is accepted, so the argument can never reach git as an option."""
    git = shutil.which("git")
    if not git or not re.fullmatch(r"[0-9a-f]{7,40}", sha or ""):
        return False
    try:
        src = subprocess.run(  # noqa: S603 -- absolute git, fixed argv, validated sha, no shell
            [git, "-C", str(REPO), "show", f"{sha}:src/workers/nts_matcher_task.py"],
            capture_output=True, text=True, check=True, timeout=30).stdout
    except (subprocess.SubprocessError, OSError):
        return False
    return "past_sale_can_describe(" in src and "if not is_live:" in src


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--apply", action="store_true", help="write; otherwise dry run")
    args = ap.parse_args()

    if args.apply:
        sha = os.environ.get("RAILWAY_GIT_COMMIT_SHA", "").strip().lower()
        if not commit_has_fix(sha):
            print(f"Refusing --apply: deployed commit {sha or '(unknown)'} does not carry the "
                  "matcher fix (or is not in this checkout; git fetch first).")
            return 2

    from src.db.session import system_sync_session
    from src.workers.nts_matcher_task import NTS_CANCEL_LOCK_KEY

    with system_sync_session() as db:
        if not args.apply:
            db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
        rows = db.execute(text(_SELECT)).all()
        by_county: dict[str, int] = {}
        for r in rows:
            by_county[r.county] = by_county.get(r.county, 0) + 1
        delivered = sum(1 for r in rows if not r.is_duplicate)
        print(f"{len(rows)} row(s) carry a past sale earlier than their filing "
              f"({delivered} delivered as new): {by_county}")
        for r in rows:
            print(f"  {r.id}  {r.county}  {'duplicate' if r.is_duplicate else 'delivered'}")
        if not args.apply:
            db.rollback()
            print("DRY RUN: nothing written. Re-run with --apply.")
            return 0
        # The matcher and the cancel path share this lock; hold it so no pass attaches
        # while we detach.
        db.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": NTS_CANCEL_LOCK_KEY})
        changed = sum(db.execute(text(_DETACH), {"rid": r.id}).rowcount or 0 for r in rows)
        db.commit()
        print(f"APPLIED: {changed} of {len(rows)} row(s) detached.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
