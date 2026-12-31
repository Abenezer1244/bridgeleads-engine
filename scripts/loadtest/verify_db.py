"""Check the accounts a load-test run created, straight from the load stack's database.

    python scripts/loadtest/verify_db.py --run docs/loadtest/baseline/signup-100.json
    python scripts/loadtest/verify_db.py --run docs/loadtest/baseline/signup-100.json --self-test

Every signup returned an account of its own. Per created account: exactly one users row, made during the run, plan "pro" on a 7-day trial whose quota
window equals the trial, zero records used, a positive records limit, exactly one
login session. Across the run window: no users row the run did not get a 201 for
(a failed signup must leave nothing behind) and no duplicate email_hmac anywhere.

--self-test runs the same checks on deliberately corrupted inputs (an id that does
not exist; a real account hidden from the success list; one listed twice) and passes only
if ALL are caught: the positive control that the checker can fail.

Reads the database of the target the run file names (scripts/loadtest/target.py), read-only.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta

import psycopg2
import target


def check(cur, created: list[str], seeded: list[str], start: str, end: str) -> list[str]:
    problems: list[str] = []
    ids = created + seeded
    twice = sorted({uid for uid in ids if ids.count(uid) > 1})
    if twice:
        problems.append(f"{len(twice)} account ids returned more than once (two signups, one account): {twice[:3]}")
    cur.execute(
        "SELECT u.id, u.plan, u.records_used, u.records_limit, u.created_at, u.trial_ends_at, "
        "u.quota_period_end, (SELECT count(*) FROM user_sessions s WHERE s.user_id = u.id), "
        "u.created_at BETWEEN %s AND %s "
        "FROM users u WHERE u.id = ANY(%s::uuid[])", (start, end, created))
    rows = {str(r[0]): r for r in cur.fetchall()}
    for uid in created:
        r = rows.get(uid)
        if r is None:
            problems.append(f"missing users row for created id {uid}")
            continue
        _, plan, used, limit, created_at, trial_end, quota_end, sessions, in_run = r
        if not in_run:
            problems.append(f"{uid}: created {created_at}, not during the run")
        if plan != "pro":
            problems.append(f"{uid}: plan {plan!r}, expected 'pro' trial")
        if used != 0:
            problems.append(f"{uid}: records_used {used}, expected 0")
        if not limit or limit <= 0:
            problems.append(f"{uid}: records_limit {limit}")
        if trial_end is None or abs((trial_end - created_at) - timedelta(days=7)) > timedelta(minutes=5):
            problems.append(f"{uid}: trial_ends_at {trial_end} not ~7 days after {created_at}")
        if quota_end != trial_end:
            problems.append(f"{uid}: quota_period_end {quota_end} != trial_ends_at {trial_end}")
        if sessions != 1:
            problems.append(f"{uid}: {sessions} login sessions, expected 1")
    cur.execute("SELECT id FROM users WHERE created_at BETWEEN %s AND %s", (start, end))
    known = set(created) | set(seeded)
    orphans = [str(r[0]) for r in cur.fetchall() if str(r[0]) not in known]
    if orphans:
        problems.append(f"{len(orphans)} users rows in the run window with no 201 (partial/orphan accounts): {orphans[:3]}")
    cur.execute("SELECT count(*) FROM (SELECT email_hmac FROM users GROUP BY email_hmac HAVING count(*) > 1) d")
    dupes = cur.fetchone()[0]
    if dupes:
        problems.append(f"{dupes} duplicate email_hmac values")
    return problems


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True)
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()
    data = json.loads(open(args.run, encoding="utf-8").read())
    tgt = target.resolve(data.get("target", "local"))  # runs before the adapter were all local
    if data.get("target_marker") != tgt.marker:
        raise SystemExit("refusing: the run was made against another target")
    created, seeded = data["created_user_ids"], data.get("seeded_user_ids", [])
    start, end = data["started_at"], data["ended_at"]
    # every request of the run has returned by ended_at, so only clock skew between
    # host and container needs padding; keep it well under the 5 s gap between
    # scenarios or the window swallows the neighbouring run's accounts
    start = (datetime.fromisoformat(start) - timedelta(seconds=2)).isoformat()
    end = (datetime.fromisoformat(end) + timedelta(seconds=2)).isoformat()
    conn = psycopg2.connect(tgt.dsn)
    conn.set_session(readonly=True)
    with conn, conn.cursor() as cur:
        target.prove_database(cur, tgt.marker)
        if args.self_test:
            if not created:
                raise SystemExit("self-test needs a run that created accounts")
            bogus = check(cur, created + ["00000000-0000-0000-0000-000000000001"], seeded, start, end)
            hidden = check(cur, created[1:], seeded, start, end)
            doubled = check(cur, created + created[:1], seeded, start, end)
            caught_missing = any("missing users row" in p for p in bogus)
            caught_orphan = any("orphan" in p for p in hidden)
            caught_double = any("more than once" in p for p in doubled)
            print(f"bogus id caught: {caught_missing}; hidden account caught: {caught_orphan}; "
                  f"account returned twice caught: {caught_double}")
            if caught_missing and caught_orphan and caught_double:
                print("SELF-TEST OK")
            else:
                raise SystemExit(1)
            return
        problems = check(cur, created, seeded, start, end)
    print(f"{data['scenario']}: {len(created)} created accounts checked")
    for p in problems:
        print("  FAIL", p)
    if problems:
        raise SystemExit(1)
    print("DB VERIFY OK")


if __name__ == "__main__":
    main()
