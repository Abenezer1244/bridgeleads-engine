"""The dead Snohomish recorder probate connector is gone, and migration 176 removes only it.

The recorder (snoco.org/RecordedDocuments) needs a login and bans automated access, so
SnohomishWaProbateScraper never ran. Migration 176 deletes its inactive row and the
older empty-class template row, matching each exactly, and must leave every lookalike,
every active row and every other county alone. Driven through an Alembic
MigrationContext on the guarded test connection.
"""
import importlib.util
import uuid
from pathlib import Path

import pytest
from sqlalchemy import text

from src.db.session import sync_engine

_ROOT = Path(__file__).resolve().parents[1]


def _mig176():
    path = _ROOT / "alembic" / "versions" / "176_remove_dead_snohomish_probate_rows.py"
    spec = importlib.util.spec_from_file_location("_mig176", path)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    return mig


_MIG = _mig176()
_DEAD, _URL, _TEMPLATE_ID = _MIG._DEAD_CLASS, _MIG._RECORDER_URL, _MIG._TEMPLATE_ROW_ID


def _upgrade() -> None:
    from alembic.operations import Operations
    from alembic.runtime.migration import MigrationContext

    with sync_engine.connect() as conn:
        ctx = MigrationContext.configure(conn)
        with Operations.context(ctx), ctx.begin_transaction():
            _mig176().upgrade()
        if conn.in_transaction():
            conn.commit()


def _insert(conn, *, county="snohomish", cls=_DEAD, url=_URL, active=False,
            types='["probate"]', rid=None) -> str:
    rid = rid or str(uuid.uuid4())
    conn.execute(text(
        "INSERT INTO county_connectors (id, county, state, record_types, scraper_class, "
        "scraper_mode, render_mode, base_url, health_status, active) VALUES "
        "(:id, :c, 'wa', :t, :cls, 'template', 'playwright', :u, 'unavailable', :a)"),
        {"id": rid, "c": county, "t": types, "cls": cls, "u": url, "a": active})
    return rid


@pytest.fixture
def rows():
    with sync_engine.begin() as conn:
        # The migrated test DB already holds 006's real row: take it out of the way so
        # the test controls every candidate, and put nothing back (176 removes it).
        conn.execute(text("DELETE FROM county_connectors WHERE scraper_class = :c "
                          "OR id::text = :t"), {"c": _DEAD, "t": _TEMPLATE_ID})
        ids = {
            "dead_class": _insert(conn),
            "template": _insert(conn, cls="", rid=_TEMPLATE_ID,
                                types='["probate", "pre_foreclosure"]'),
            # Lookalikes that must survive:
            "active_same_class": _insert(conn, active=True),
            "same_class_other_url": _insert(conn, url=_URL + "Backup/"),
            "same_class_more_types": _insert(conn, types='["probate", "divorce"]'),
            "empty_class_other_id": _insert(conn, cls="", types='["probate", "pre_foreclosure"]'),
            "other_county": _insert(conn, county="king"),
        }
    yield ids
    with sync_engine.begin() as conn:
        conn.execute(text("DELETE FROM county_connectors WHERE id::text = ANY(:i)"),
                     {"i": list(ids.values())})


_SURVIVORS = {"active_same_class", "same_class_other_url", "same_class_more_types",
              "empty_class_other_id", "other_county"}


def _present(ids: dict) -> set[str]:
    with sync_engine.connect() as conn:
        found = {r[0] for r in conn.execute(
            text("SELECT id::text FROM county_connectors WHERE id::text = ANY(:i)"),
            {"i": list(ids.values())})}
    return {k for k, v in ids.items() if v in found}


def test_upgrade_removes_only_the_two_dead_snohomish_rows(rows):
    _upgrade()
    assert _present(rows) == _SURVIVORS


def test_upgrade_is_idempotent(rows):
    _upgrade()
    _upgrade()
    assert _present(rows) == _SURVIVORS


def test_the_dead_class_no_longer_exists():
    import src.scrapers.king_wa_probate as kp

    assert not hasattr(kp, "SnohomishWaProbateScraper")


def test_no_source_file_still_names_the_dead_class():
    hits = [p for p in (_ROOT / "src").rglob("*.py")
            if "SnohomishWaProbateScraper" in p.read_text(encoding="utf-8")]
    assert hits == []
