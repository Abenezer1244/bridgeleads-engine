"""King Phase 2a: failures that were silent or misclassified now surface.

- King tax: a Socrata outage that outlasts the page retries is TRANSIENT, so the
  worker re-runs the job (bounded) instead of failing it for good.
- Trustee sale: a non-empty list served from a stale notice cache tells the
  customer it may be short.
- Watchdog: deferred lookups older than two weeks raise one ops alert a day.
"""
from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
import requests
from sqlalchemy import delete, text

from src.scrapers import king_wa_tax_delinquent as king_tax
from src.scrapers.reliability import TransientScrapeError, is_transient_scrape_error
from tests.test_nts_silent_empty import (  # noqa: F401 — fixtures reused by name
    _add_notice,
    _set_heartbeat,
    _TestCountyScraper,
    clean_county,
    sync_db,
)

# ─── King tax: exhausted transient Socrata failure ───────────────────────────
# safe_get is the external Socrata call; it is replaced so no request leaves the test.


def _fail_with(monkeypatch, exc: Exception) -> list[int]:
    calls: list[int] = []

    def _get(*_a, **_k):
        calls.append(1)
        raise exc

    monkeypatch.setattr(king_tax, "safe_get", _get)
    monkeypatch.setattr(king_tax.time, "sleep", lambda _s: None)
    return calls


def test_socrata_outage_after_retries_is_transient(monkeypatch):
    calls = _fail_with(monkeypatch, requests.exceptions.ReadTimeout("read timed out"))
    with pytest.raises(TransientScrapeError) as info:
        king_tax.KingWATaxDelinquentScraper()._fetch_page({}, 0, 0)
    assert is_transient_scrape_error(info.value)
    assert isinstance(info.value.__cause__, requests.exceptions.ReadTimeout)
    assert len(calls) == king_tax.settings.MAX_RETRIES
    assert f"after {len(calls)} attempt(s)" in str(info.value)


def test_a_rejected_query_stays_terminal(monkeypatch):
    resp = requests.Response()
    resp.status_code = 400
    calls = _fail_with(monkeypatch, requests.exceptions.HTTPError(response=resp))
    with pytest.raises(RuntimeError) as info:
        king_tax.KingWATaxDelinquentScraper()._fetch_page({}, 0, 0)
    assert not is_transient_scrape_error(info.value)
    assert len(calls) == 1  # no retry burned on a 4xx
    assert "after 1 attempt(s)" in str(info.value)


# ─── Trustee sale: stale cache, non-empty list ───────────────────────────────


def _scrape_with_scraper():
    scraper = _TestCountyScraper()
    records = asyncio.run(scraper.scrape("", ""))
    return records, scraper.scrape_warnings


def test_stale_cache_with_sales_warns_the_customer(sync_db, clean_county):  # noqa: F811
    _set_heartbeat(sync_db, datetime.now(UTC) - timedelta(days=5))
    _add_notice(sync_db, fetched_at=datetime.now(UTC) - timedelta(days=5))
    records, warnings = _scrape_with_scraper()
    assert len(records) == 1
    assert warnings == [
        "Some upcoming trustee sales may be missing from these results: "
        "our copy of the legal notices was not refreshed on schedule."
    ]


def test_fresh_cache_with_sales_has_no_warning(sync_db, clean_county):  # noqa: F811
    _set_heartbeat(sync_db, datetime.now(UTC) - timedelta(hours=6))
    _add_notice(sync_db, fetched_at=datetime.now(UTC) - timedelta(hours=6))
    records, warnings = _scrape_with_scraper()
    assert len(records) == 1 and warnings == []


# ─── Watchdog: deferred-lookup backlog age alert ─────────────────────────────

_COUNTY = "phase2_backlog_test"


@pytest.fixture
def backlog_rows(monkeypatch):
    from src.api.auth import hash_password
    from src.db.models import Job, Result, ScraperConfig, User
    from src.db.session import SyncSessionLocal
    from src.workers import ops_alerts
    from src.workers.scheduler_helpers import health

    # Never touch the live watchdog's gate, and never page anyone: a test-only gate
    # key, and no outbound route (the audit row the test reads is still written).
    gate = f"bl:test:deferred_backlog_scan:{uuid.uuid4().hex}"
    monkeypatch.setattr(health, "_DEFERRED_SCAN_GATE", gate)
    monkeypatch.setattr(ops_alerts.settings, "OPS_ALERT_EMAIL", "")
    monkeypatch.setattr(ops_alerts.settings, "OPS_ALERT_WEBHOOK_URL", "")

    def _clear_gate():
        r = health._redis(timeout_s=2)
        try:
            r.delete(gate)
        finally:
            r.close()

    _clear_gate()
    now = datetime.now(UTC)
    old, recent = now - timedelta(days=20), now - timedelta(days=2)
    with SyncSessionLocal() as s:
        user = User(
            id=str(uuid.uuid4()), email=f"p2b_{uuid.uuid4().hex[:8]}@test.bridgeleads.io",
            password_hash=hash_password("TestPass123!"), plan="pro",
            records_used=0, records_limit=1000,
        )
        s.add(user)
        s.flush()
        cfg = ScraperConfig(
            id=str(uuid.uuid4()), user_id=user.id, name="p2b", county=_COUNTY, state="WA",
            record_type="tax_delinquent", fields=["party_name"], enrichment=[],
            schedule={"frequency": "manual"}, deliver={"format": "csv", "emails": []},
        )
        s.add(cfg)
        s.flush()
        job = Job(id=str(uuid.uuid4()), user_id=user.id, scraper_config_id=cfg.id,
                  status="done", finished_at=old, records_found=6)
        s.add(job)
        s.flush()

        def row(created, enrichment, **cols):
            # A King PIN the owner/property sweeps can look up; party_name stays blank.
            cols.setdefault("parcel_id", "1234567890")
            s.add(Result(id=str(uuid.uuid4()), job_id=job.id, user_id=user.id,
                         created_at=created, enrichment_data=enrichment, **cols))

        pnf = {"mailing_recovery_outcome": "parcel_not_found",
               "mailing_source": "king_erealproperty+king_gis+king_rpacct"}
        # mailing
        row(old, {"mailing_lookup_deferred": True})                       # counts
        row(old, {"mailing_lookup_deferred": True}, mailing_address="1 A ST")  # filled
        row(recent, {"mailing_lookup_deferred": True})                    # too young
        # owner
        row(old, {"owner_lookup_deferred": True})                         # counts
        row(old, {"owner_lookup_deferred": False})                        # settled
        row(old, {"owner_lookup_deferred": True}, is_duplicate=True,
            duplicate_reason="same_run")                                  # sweep skips
        row(old, {"owner_lookup_deferred": True}, is_duplicate=True,
            duplicate_reason="prior_run")                                 # counts
        row(old, {"owner_lookup_deferred": True,
                  "delivery_excluded_reason": "over_quota"})              # never delivered
        row(old, {"owner_lookup_deferred": True,
                  "delivery_excluded_reason": "no_address"})              # counts
        row(old, {"owner_lookup_deferred": True, **pnf})                  # King: no such PIN
        row(old, {"owner_lookup_deferred": True}, parcel_id="12-34")      # not a King PIN
        # property
        row(old, {"property_lookup_deferred": True},
            property_address="(enrichment unavailable)")                  # counts
        row(old, {"property_lookup_deferred": True}, is_duplicate=True,
            duplicate_reason="prior_run")                                 # sweep skips dups
        row(old, {"property_lookup_deferred": True,
                  "property_recovery_attempts": 5})                       # out of attempts
        s.commit()
        uid, cid = user.id, cfg.id
    yield now
    _clear_gate()
    with SyncSessionLocal() as s:
        s.execute(delete(Result).where(Result.user_id == uid))
        s.execute(delete(Job).where(Job.scraper_config_id == cid))
        s.execute(delete(ScraperConfig).where(ScraperConfig.id == cid))
        s.execute(delete(User).where(User.id == uid))
        s.commit()


def test_old_deferred_lookups_alert_once_a_day(backlog_rows):
    from src.db.session import SyncSessionLocal
    from src.workers.scheduler_helpers.health import _alert_deferred_backlog

    now = backlog_rows
    t0 = datetime.now(UTC)  # count only this call's alert rows, not earlier runs'
    found = {(st, county, marker): n for st, county, marker, n in _alert_deferred_backlog(now)
             if county == _COUNTY}
    assert found == {
        ("WA", _COUNTY, "mailing_lookup_deferred"): 1,
        ("WA", _COUNTY, "owner_lookup_deferred"): 3,
        ("WA", _COUNTY, "property_lookup_deferred"): 1,
    }
    with SyncSessionLocal() as s:
        alerts = s.execute(text(
            "SELECT count(*) FROM audit_events WHERE event = 'ops_alert' "
            "AND path = 'deferred_backlog_stale:results' AND created_at >= :t"),
            {"t": t0}).scalar_one()
    assert alerts == 1
    # The day-long gate holds: the next watchdog tick does not scan again.
    assert _alert_deferred_backlog(now) == []
