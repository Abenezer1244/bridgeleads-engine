"""Migration 177: jobs (user_id, status, finished_at) for GET /jobs/completed-count.

Driven through the migration's own upgrade()/downgrade() on the suite's GUARDED
test connection (as tests/test_pending_skip_trace_frontier_index.py does); CI's
`alembic upgrade head` exercises the full chain."""
import importlib.util
import re
import uuid
from pathlib import Path

from sqlalchemy import text

from src.db.session import sync_engine

_ROOT = Path(__file__).resolve().parents[1]


def _mig177():
    path = _ROOT / "alembic" / "versions" / "177_jobs_user_status_finished_index.py"
    spec = importlib.util.spec_from_file_location("_mig177", path)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    return mig


def _run(step: str) -> None:
    from alembic.operations import Operations
    from alembic.runtime.migration import MigrationContext

    mig = _mig177()
    with sync_engine.connect() as conn:
        ctx = MigrationContext.configure(conn)
        # Inside Alembic's outer transaction, as env.py runs it; autocommit_block()
        # must commit on entry for CONCURRENTLY to be allowed.
        with Operations.context(ctx), ctx.begin_transaction():
            getattr(mig, step)()
        if conn.in_transaction():
            conn.commit()


def _index(name: str):
    with sync_engine.connect() as conn:
        return conn.execute(text(
            "SELECT pg_get_indexdef(i.indexrelid), i.indisvalid FROM pg_class c "
            "JOIN pg_index i ON i.indexrelid = c.oid JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'public' AND c.relname = :n"
        ), {"n": name}).all()


def test_upgrade_downgrade_and_replay_converge_on_one_valid_index():
    mig = _mig177()
    try:
        for step in ("downgrade", "upgrade", "downgrade", "upgrade", "upgrade"):
            _run(step)
            rows = _index(mig._INDEX)
            if step == "downgrade":
                assert rows == [], step
            else:
                assert len(rows) == 1, step
                indexdef, valid = rows[0]
                assert valid
                assert indexdef.endswith("ON public.jobs USING btree (user_id, status, finished_at)")
    finally:
        _run("upgrade")


def test_the_model_declares_what_the_migration_builds():
    from src.db.models import Job

    idx = {i.name: i for i in Job.__table__.indexes}
    assert [c.name for c in idx["ix_jobs_user_status_finished"].columns] == [
        "user_id", "status", "finished_at",
    ]


def test_autogenerate_never_proposes_a_blocking_build():
    env = (_ROOT / "alembic" / "env.py").read_text()
    block = re.search(r"CONCURRENT_INDEXES = \{(.*?)\}", env, re.S).group(1)
    assert '"ix_jobs_user_status_finished"' in block


def test_the_count_query_uses_the_index():
    """With a run history to choose from, the completed-count predicate is served by
    the new index (all three columns as index conditions), not a history scan. Seeded
    and analyzed inside a transaction that is rolled back."""
    from sqlalchemy.orm import Session

    from src.db.models import ScraperConfig, User

    with sync_engine.connect() as conn, Session(bind=conn) as s:
        users = []
        for _ in range(2):
            u = User(id=str(uuid.uuid4()), email=f"idx-{uuid.uuid4().hex[:8]}@example.com",
                     password_hash="unused", plan="agency", records_used=0, records_limit=-1)
            s.add(u)
            s.flush()
            cfg = ScraperConfig(id=str(uuid.uuid4()), user_id=u.id, name="idx", county="king",
                                state="WA", record_type="probate", fields=[], enrichment=[],
                                schedule={}, deliver={})
            s.add(cfg)
            s.flush()
            users.append((u.id, cfg.id))
        for uid, cid in users:
            s.execute(text(
                "INSERT INTO jobs (id, user_id, scraper_config_id, status, trigger, finished_at) "
                "SELECT gen_random_uuid(), :u, :c, "
                "(ARRAY['done','done','failed','cancelled'])[1 + g % 4], 'scheduled', "
                "now() - (g || ' hours')::interval FROM generate_series(1, 2000) g"
            ), {"u": uid, "c": cid})
        s.execute(text("ANALYZE jobs"))
        plan = "\n".join(s.execute(text(
            "EXPLAIN SELECT count(*) FROM jobs WHERE user_id = CAST(:u AS uuid) "
            "AND status = 'done' AND finished_at >= now() - interval '1 day' AND finished_at < now()"
        ), {"u": users[0][0]}).scalars())
        s.rollback()
    assert "ix_jobs_user_status_finished" in plan, plan
    assert "finished_at" in plan.split("Index Cond:")[1].split("\n")[0], plan
