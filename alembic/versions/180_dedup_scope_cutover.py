"""Cutover: billing claims are unique per (user, property, RECORD TYPE) (180).

Phase 6 of "dedup scoped by record type" (owner decision 2026-11-30). Merged ONLY in a
maintenance window, with every producer fenced and every worker drained (runbook:
tasks/todo.md). One transaction; any refusal rolls everything back and leaves 179.

Under a write lock on delivered_records, with row security off (so a role that would
see a filtered table fails instead of typing a subset):
  1. Refuse while any job is not done/failed/cancelled. Any other status, including
     one this code does not know, counts as active (fail closed); counts are reported.
  2. Refuse while a STAMPED claim disagrees with the type its provenance resolves to
     (only possible from a pre-phase-2 worker's transfer during the #703 rollout): the
     owner decides those. A stamp is otherwise authoritative and never overwritten.
  3. Type every untyped claim with the resolve rule (first job's config, else first
     result's job's config, on the claim's own user; '*' = legacy, blocks every type).
  4. Verify: no untyped claim, no duplicate (user, property, type).
  5. Build UNIQUE(user_id, dedup_hash, record_type) (under the write lock: reads go on),
     then make it a constraint, set NOT NULL and drop the old UNIQUE(user_id, dedup_hash).
     ADD CONSTRAINT takes ACCESS EXCLUSIVE, so reads are blocked from that step until
     commit: the index build, the slow part, stays outside it.

The resolve SQL is copied verbatim from claim_scope.resolved_type_sql('d') (a migration
never imports app code); a test pins the two equal.

Downgrade, under the same fence: refused once any property holds claims of two types
(the old key cannot hold them; reconcile first); otherwise the old key comes back, the
new one goes, the column is nullable again. Code before this revision must not run
against this schema, and code from this revision must not run against 179.

Revision ID: 180
Revises: 179
Create Date: 2026-12-01
"""
from alembic import op
from sqlalchemy import text

revision = "180"
down_revision = "179"
branch_labels = None
depends_on = None

LEGACY_SCOPE = "*"
TERMINAL = ("done", "failed", "cancelled")
OLD_KEY = "uq_delivered_records_user_hash"
NEW_KEY = "uq_delivered_records_user_hash_type"
RESOLVED_TYPE_SQL = (
    "COALESCE((SELECT sc.record_type FROM jobs j JOIN scraper_configs sc "
    "ON sc.id = j.scraper_config_id AND sc.user_id = j.user_id "
    "WHERE j.id = d.first_job_id AND j.user_id = d.user_id), "
    "(SELECT sc.record_type FROM results r JOIN jobs j "
    "ON j.id = r.job_id AND j.user_id = r.user_id JOIN scraper_configs sc "
    "ON sc.id = j.scraper_config_id AND sc.user_id = j.user_id "
    "WHERE r.id = d.first_result_id AND r.user_id = d.user_id), '*')"
)


def _fence(conn, mode: str) -> None:
    conn.execute(text("SET LOCAL lock_timeout = '5s'"))
    conn.execute(text("SET LOCAL row_security = off"))
    conn.execute(text(f"LOCK TABLE delivered_records IN {mode} MODE"))
    terminal = ", ".join(f"'{s}'" for s in TERMINAL)
    active = conn.execute(text(
        "SELECT status, count(*) FROM jobs "  # noqa: S608 - module constants only
        f"WHERE status IS NULL OR status NOT IN ({terminal}) "
        "GROUP BY status ORDER BY status"
    )).all()
    if active:
        raise RuntimeError(
            "dedup scope cutover refused: jobs are not all finished "
            f"({', '.join(f'{s}={n}' for s, n in active)}). Fence producers and drain "
            "workers first (tasks/todo.md runbook).")


def upgrade() -> None:
    conn = op.get_bind()
    _fence(conn, "SHARE ROW EXCLUSIVE")
    stale = conn.execute(text(
        f"SELECT count(*) FROM delivered_records d WHERE d.record_type IS NOT NULL "  # noqa: S608
        f"AND d.record_type <> '{LEGACY_SCOPE}' AND {RESOLVED_TYPE_SQL} <> '{LEGACY_SCOPE}' "
        f"AND d.record_type <> {RESOLVED_TYPE_SQL}"
    )).scalar()
    if stale:
        raise RuntimeError(
            f"dedup scope cutover refused: {stale} stamped claim(s) disagree with the type "
            "their provenance resolves to (scripts/diag_dedup_scope_impact.py lists them). "
            "Decide each before the cutover.")
    conn.execute(text(
        f"UPDATE delivered_records d SET record_type = {RESOLVED_TYPE_SQL} "  # noqa: S608
        "WHERE d.record_type IS NULL"
    ))
    untyped = conn.execute(text(
        "SELECT count(*) FROM delivered_records WHERE record_type IS NULL")).scalar()
    doubled = conn.execute(text(
        "SELECT count(*) FROM (SELECT 1 FROM delivered_records "
        "GROUP BY user_id, dedup_hash, record_type HAVING count(*) > 1) x")).scalar()
    if untyped or doubled:
        raise RuntimeError(
            f"dedup scope cutover refused: {untyped} untyped claim(s), {doubled} duplicate "
            "(user, property, type) key(s) after typing.")
    conn.execute(text(
        f"CREATE UNIQUE INDEX {NEW_KEY} ON delivered_records (user_id, dedup_hash, record_type)"))
    conn.execute(text(
        f"ALTER TABLE delivered_records ADD CONSTRAINT {NEW_KEY} UNIQUE USING INDEX {NEW_KEY}"))
    conn.execute(text("ALTER TABLE delivered_records ALTER COLUMN record_type SET NOT NULL"))
    conn.execute(text(f"ALTER TABLE delivered_records DROP CONSTRAINT {OLD_KEY}"))


def downgrade() -> None:
    conn = op.get_bind()
    _fence(conn, "ACCESS EXCLUSIVE")
    doubled = conn.execute(text(
        "SELECT count(*) FROM (SELECT 1 FROM delivered_records "
        "GROUP BY user_id, dedup_hash HAVING count(*) > 1) x")).scalar()
    if doubled:
        raise RuntimeError(
            f"dedup scope downgrade refused: {doubled} propert(ies) hold claims of more than "
            "one type; the old key cannot hold them. Reconcile first, or fix forward.")
    conn.execute(text(
        f"ALTER TABLE delivered_records ADD CONSTRAINT {OLD_KEY} UNIQUE (user_id, dedup_hash)"))
    conn.execute(text(f"ALTER TABLE delivered_records DROP CONSTRAINT {NEW_KEY}"))
    conn.execute(text("ALTER TABLE delivered_records ALTER COLUMN record_type DROP NOT NULL"))
