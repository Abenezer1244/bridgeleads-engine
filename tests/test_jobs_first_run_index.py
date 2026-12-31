"""Migration 182: DONE jobs by (user_id, scraper_config_id, created_at, id) for the
first-productive-run lookup in GET /analytics/summary.

Driven through the migration's own upgrade()/downgrade() on the suite's GUARDED
test connection (as tests/test_jobs_finished_index.py does for 178); CI's
`alembic upgrade head` exercises the full chain."""
import importlib.util
import re
import uuid
from pathlib import Path

from sqlalchemy import text

from src.db.session import sync_engine

_ROOT = Path(__file__).resolve().parents[1]


def _mig182():
    path = _ROOT / "alembic" / "versions" / "182_jobs_first_run_lookup_index.py"
    spec = importlib.util.spec_from_file_location("_mig182", path)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    return mig


def _run(step: str) -> None:
    from alembic.operations import Operations
    from alembic.runtime.migration import MigrationContext

    mig = _mig182()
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
    mig = _mig182()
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
                assert indexdef.endswith(
                    "ON public.jobs USING btree (user_id, scraper_config_id, created_at, id) "
                    "WHERE ((status)::text = 'done'::text)"
                ), indexdef
    finally:
        _run("upgrade")


def test_the_model_declares_what_the_migration_builds():
    from src.db.models import Job

    idx = {i.name: i for i in Job.__table__.indexes}["ix_jobs_user_config_done_created"]
    assert [c.name for c in idx.columns] == ["user_id", "scraper_config_id", "created_at", "id"]
    assert str(idx.dialect_options["postgresql"]["where"]) == "status = 'done'"


def test_autogenerate_never_proposes_a_blocking_build():
    env = (_ROOT / "alembic" / "env.py").read_text()
    block = re.search(r"CONCURRENT_INDEXES = \{(.*?)\}", env, re.S).group(1)
    assert '"ix_jobs_user_config_done_created"' in block


def test_the_first_run_lookup_uses_the_index():
    """With many scrapers' run histories to choose from, one scraper's earliest DONE
    runs are read from the new index (account and scraper as index conditions),
    not by walking the account's whole history. Seeded and analyzed inside a
    transaction that is rolled back."""
    from sqlalchemy.orm import Session

    from src.db.models import ScraperConfig, User

    with sync_engine.connect() as conn, Session(bind=conn) as s:
        u = User(id=str(uuid.uuid4()), email=f"idx-{uuid.uuid4().hex[:8]}@example.com",
                 password_hash="unused", plan="agency", records_used=0, records_limit=-1)
        s.add(u)
        s.flush()
        configs = []
        for _ in range(40):
            cfg = ScraperConfig(id=str(uuid.uuid4()), user_id=u.id, name="idx", county="king",
                                state="WA", record_type="probate", fields=[], enrichment=[],
                                schedule={}, deliver={})
            s.add(cfg)
            configs.append(cfg.id)
        s.flush()
        for cid in configs:
            s.execute(text(
                "INSERT INTO jobs (id, user_id, scraper_config_id, status, trigger, created_at) "
                "SELECT gen_random_uuid(), :u, :c, "
                "(ARRAY['done','done','failed','cancelled'])[1 + g % 4], 'scheduled', "
                "now() - (g || ' hours')::interval FROM generate_series(1, 200) g"
            ), {"u": u.id, "c": cid})
        s.execute(text("ANALYZE jobs"))
        plan = "\n".join(s.execute(text(
            "EXPLAIN SELECT id FROM jobs WHERE user_id = CAST(:u AS uuid) "
            "AND scraper_config_id = CAST(:c AS uuid) AND status = 'done' "
            "ORDER BY created_at, id LIMIT 1"
        ), {"u": u.id, "c": configs[-1]}).scalars())
        s.rollback()
    assert "ix_jobs_user_config_done_created" in plan, plan
    cond = plan.split("Index Cond:")[1].split("\n")[0]
    assert "user_id" in cond and "scraper_config_id" in cond, plan
