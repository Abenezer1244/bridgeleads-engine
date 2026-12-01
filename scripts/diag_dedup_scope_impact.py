"""READ-ONLY: what the record-type dedup cutover (migration 180) would do, before it runs.

Owner decision 2026-11-30: each record type is its own lead. Run this against the
target database before the cutover (runbook: tasks/todo.md) and keep the output with
the cutover record. One READ ONLY, REPEATABLE READ transaction, so every number comes
from the same snapshot; nothing is written.

    python scripts/diag_dedup_scope_impact.py

Claims are typed with claim_scope.resolved_type_sql, the rule the cutover applies.
Both history windows share one aggregate pass (a type lookup may still repeat per copy).

  claims                 every claim, by the type its provenance resolves to. '*' are
                         claims no route can type.
    untyped              no stamp yet (written before phase 2): the cutover types them
                         with the resolved type ('*' = legacy, blocks every type).
    stamp disagrees      stamped with a concrete type other than the resolved concrete
                         one (a pre-phase-2 transfer during the #703 rollout). The cutover
                         REFUSES while any exist: decide each first.
    stamp, no route      stamped, provenance gone: the stamp is kept as it is.
  hidden by another type prior-run copies the old rule hid behind a claim of ANOTHER
                         concrete type. History stays as it is (never re-delivered or
                         re-billed). `properties` counts distinct (account, property,
                         type): scoped dedup admits one per type, not one per row.
                         A PROXY for future volume, not a forecast: it sees only copies
                         stamped 'prior_run' whose claim still exists ("all time" means
                         that cohort); older unstamped copies and copies whose claim was
                         released are not counted.
  run type unknown       copies in that cohort whose own run's type cannot be read.
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from sqlalchemy import text  # noqa: E402

from src.db.session import system_sync_session  # noqa: E402
from src.workers.tasks_helpers import claim_scope  # noqa: E402

CLAIMS_SQL = f"""
    WITH typed AS (
        SELECT d.record_type AS stored, {claim_scope.resolved_type_sql('d')} AS resolved
        FROM delivered_records d
    )
    SELECT resolved, count(*) AS claims,
           count(*) FILTER (WHERE stored IS NULL) AS untyped,
           count(*) FILTER (WHERE stored IS NOT NULL AND stored <> '{claim_scope.LEGACY_SCOPE}'
                            AND resolved <> '{claim_scope.LEGACY_SCOPE}' AND stored <> resolved)
               AS stamp_disagrees,
           count(*) FILTER (WHERE stored IS NOT NULL AND resolved = '{claim_scope.LEGACY_SCOPE}')
               AS stamp_no_route
    FROM typed GROUP BY resolved ORDER BY claims DESC
"""  # noqa: S608 -- splices only claim_scope's code-literal SQL

HIDDEN_SQL = f"""
    WITH copies AS (
        SELECT r.user_id, r.dedup_hash, r.created_at,
               {claim_scope.run_type_sql('r.job_id')} AS run_type,
               {claim_scope.resolved_type_sql('d')} AS claim_type
        FROM results r
        JOIN delivered_records d ON d.user_id = r.user_id AND d.dedup_hash = r.dedup_hash
        WHERE r.is_duplicate IS TRUE AND r.duplicate_reason = 'prior_run'
    )
    SELECT
      count(*) FILTER (WHERE hidden) AS rows_all_time,
      count(DISTINCT (user_id, dedup_hash, run_type)) FILTER (WHERE hidden) AS properties_all_time,
      count(*) FILTER (WHERE hidden AND recent) AS rows_30_days,
      count(DISTINCT (user_id, dedup_hash, run_type)) FILTER (WHERE hidden AND recent)
          AS properties_30_days,
      count(DISTINCT user_id) FILTER (WHERE hidden) AS accounts,
      count(*) FILTER (WHERE run_type IS NULL) AS run_type_unknown
    FROM (
        SELECT *, run_type IS NOT NULL AND claim_type NOT IN ('{claim_scope.LEGACY_SCOPE}', run_type)
                  AS hidden,
               created_at >= now() - interval '30 days' AS recent
        FROM copies
    ) x
"""  # noqa: S608 -- splices only claim_scope's code-literal SQL


def report(db) -> dict:
    """Both reports from one snapshot. The caller owns the (read-only) transaction."""
    return {"claims": db.execute(text(CLAIMS_SQL)).all(),
            "hidden": db.execute(text(HIDDEN_SQL)).one()}


def main() -> None:
    with system_sync_session() as db:
        db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
        out = report(db)
        db.rollback()
    print("claims by the type the cutover would give them:")
    print(f"  {'resolved type':24} {'claims':>10} {'untyped':>10} {'stamp disagrees':>16} "
          f"{'stamp, no route':>16}")
    for row in out["claims"]:
        print(f"  {row.resolved:24} {row.claims:>10} {row.untyped:>10} "
              f"{row.stamp_disagrees:>16} {row.stamp_no_route:>16}")
    h = out["hidden"]
    print("\nprior-run copies hidden by ANOTHER type's claim (history, unchanged):")
    print(f"  all time : {h.rows_all_time} rows, {h.properties_all_time} properties, "
          f"{h.accounts} accounts")
    print(f"  30 days  : {h.rows_30_days} rows, {h.properties_30_days} properties")
    print(f"  run type unknown (not counted): {h.run_type_unknown}")


if __name__ == "__main__":
    main()
