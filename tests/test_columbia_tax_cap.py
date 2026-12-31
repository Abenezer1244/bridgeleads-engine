"""What a Columbia tax run bills, the customer can see (the 18-month recency cap).

Columbia is exempt from the cap (owner decision 2026-12-31). Before that, 22 of the 68
leads one production run billed were hidden, and all 68 would have been from 2027-01-01,
when the cap's oldest visible year moves from 2025 to 2026. The real run_scrape_job, list
endpoint, download and batch file run here with the cap's clock on both sides of that
midnight; only the clock is set.
"""
from __future__ import annotations

import asyncio
import csv
import io
import uuid
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import text

from src.api import tax_filters
from src.api.auth import create_secure_token, hash_password
from src.db.models import Job, PacsTaxStatus, ScraperConfig, User
from src.db.session import SyncSessionLocal, system_sync_session
from src.scrapers import asotin_wa_tax_delinquent as reader
from src.scrapers.columbia_wa_tax_delinquent import ColumbiaWATaxDelinquentScraper
from src.scrapers.enrichment.source_health import mark_source_healthy
from src.scrapers.ferry_wa_tax_delinquent import FerryWATaxDelinquentScraper
from src.utils.data_exporter import DataExporter
from src.workers import batch_export, tasks
from src.workers.pacs_tax_crawler import INVENTORY_KEY

_PARCEL = "1180050890000"
_CLOCKS = [date(2026, 12, 31), date(2027, 1, 1)]
_real_min_year = tax_filters.tax_cap_min_year


def _wipe() -> None:
    with system_sync_session() as s:
        s.execute(text("DELETE FROM pacs_tax_status WHERE county IN ('columbia', 'ferry')"))
        for county in ("columbia", "ferry"):
            s.execute(text("DELETE FROM external_source_health WHERE source_key = :k"),
                      {"k": INVENTORY_KEY(county)})
        s.commit()


@pytest.fixture
def cache():
    _wipe()
    with system_sync_session() as s:
        on = list(s.execute(text(
            "UPDATE county_connectors SET active = true WHERE county = 'columbia' AND NOT active "
            "AND record_types::text LIKE '%tax_delinquent%' RETURNING id")).scalars())
        s.commit()
    yield
    _wipe()
    with system_sync_session() as s:
        s.execute(text("UPDATE county_connectors SET active = false "
                       "WHERE id = ANY(CAST(:ids AS uuid[]))"), {"ids": [str(i) for i in on]})
        s.commit()


def _owes(oldest: int, as_of: date, *, county: str = "columbia", parcel: str = _PARCEL) -> None:
    with system_sync_session() as s:
        mark_source_healthy(s, INVENTORY_KEY(county))
        s.add(PacsTaxStatus(
            county=county, state="WA", parcel_id=parcel, outcome="found",
            owner_name="OWNER REDACTED", property_address="500 S 5TH ST, DAYTON, WA 99328",
            mailing_address="PO BOX 1, DAYTON, WA 99328", delinquent_amount=Decimal("812.40"),
            oldest_delinquent_year=oldest, years_owing=[oldest], as_of=as_of,
            checked_at=datetime.now(UTC)))
        s.commit()


def _set_clock(monkeypatch, today: date) -> None:
    """Every form of the cap reads its oldest visible year from tax_cap_min_year."""
    for module in (tax_filters, batch_export, reader):
        monkeypatch.setattr(module, "tax_cap_min_year", lambda _today: _real_min_year(today))


def _account() -> tuple[str, str]:
    start = datetime.now(UTC) - timedelta(days=10)
    uid, cfg = str(uuid.uuid4()), str(uuid.uuid4())
    with SyncSessionLocal() as s:
        s.add(User(
            id=uid, email=f"columbia_{uid[:8]}@test.bridgeleads.io",
            password_hash=hash_password("TestPass123!"), plan="business", records_limit=5000,
            records_used=0, subscription_status="active", quota_anchor_at=start,
            quota_period_start=start, quota_period_end=start + timedelta(days=30),
            records_period_start=start))
        s.flush()
        s.add(ScraperConfig(
            id=cfg, user_id=uid, name="Columbia tax", county="columbia", state="WA",
            record_type="tax_delinquent", fields=["party_name", "property_address"], enrichment=[],
            schedule={"frequency": "manual", "date_range_mode": "rolling_90"},
            deliver={"format": "csv", "emails": []}, active=True))
        s.commit()
    return uid, cfg


def _run(uid: str, cfg: str) -> tuple[str, str, int, int]:
    job_id = str(uuid.uuid4())
    with SyncSessionLocal() as s:
        s.add(Job(id=job_id, user_id=uid, scraper_config_id=cfg, status="pending", trigger="manual"))
        s.commit()
    tasks.run_scrape_job.apply(args=[job_id])
    with SyncSessionLocal() as s:
        status, billed, used = s.execute(text(
            "SELECT j.status, coalesce(j.billed_count, 0), u.records_used FROM jobs j "
            "JOIN users u ON u.id = j.user_id WHERE j.id = :j"), {"j": job_id}).one()
    return job_id, status, billed, used


def _rows(raw: bytes) -> list[dict]:
    return list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))


@pytest.mark.parametrize("today", _CLOCKS, ids=str)
async def test_a_2023_debt_is_billed_once_and_shown_everywhere(db, client, cache, monkeypatch, today):
    _set_clock(monkeypatch, today)
    assert 2023 < tax_filters.tax_cap_min_year(today)  # the cap would hide it
    files: list[bytes] = []
    build = DataExporter.export

    def _export(exporter, *args, **kwargs):
        path = build(exporter, *args, **kwargs)
        files.append(Path(path).read_bytes())
        return path

    monkeypatch.setattr(DataExporter, "export", _export)
    _owes(2023, today)
    uid, cfg = _account()
    job_id, status, billed, used = await asyncio.to_thread(_run, uid, cfg)
    assert (status, billed, used) == ("done", 1, 1)

    headers = {"Authorization": f"Bearer {create_secure_token(uid)}"}
    listed = await client.get(f"/jobs/{job_id}/results", headers=headers)
    assert listed.status_code == 200, listed.text
    assert [i["parcel_id"] for i in listed.json()["items"]] == [_PARCEL]
    download = await client.get(f"/jobs/{job_id}/download", params={"format": "csv"}, headers=headers)
    assert download.status_code == 200, download.text
    assert len(_rows(download.content)) == 1       # the file built from the list
    assert len(_rows(files[0])) == 1               # the file the run delivered
    chunks: list[bytes] = []
    batch_export.render_combined_csv(uid, [job_id], chunks.append)
    assert len(_rows(b"".join(chunks))) == 1       # a batch's combined file

    _, status, billed, used = await asyncio.to_thread(_run, uid, cfg)
    assert (status, billed, used) == ("done", 0, 1)  # the same debt is never billed again


@pytest.mark.parametrize("today", _CLOCKS, ids=str)
async def test_without_the_exemption_an_old_debt_is_dropped_before_billing(cache, monkeypatch, today):
    _set_clock(monkeypatch, today)
    monkeypatch.setattr(reader, "TAX_CAP_EXEMPT_SOURCES", frozenset())
    oldest_shown = _real_min_year(today)
    _owes(2023, date(2027, 1, 2))
    _owes(oldest_shown, date(2027, 1, 2), parcel="2008390053000")
    records = await ColumbiaWATaxDelinquentScraper().scrape("01/01/2026", "12/31/2026")
    assert [r.parcel_id for r in records] == ["2008390053000"]

    # through billing: the hidden debt is neither saved nor charged
    monkeypatch.setattr(tax_filters, "TAX_CAP_EXEMPT_SOURCES", frozenset())
    job_id, status, billed, used = await asyncio.to_thread(_run, *_account())
    assert (status, billed, used) == ("done", 1, 1)
    with SyncSessionLocal() as s:
        saved = s.execute(text("SELECT parcel_id FROM results WHERE job_id = :j"), {"j": job_id})
        assert saved.scalars().all() == ["2008390053000"]


async def test_ferry_is_unchanged(cache):
    """Ferry shares the reader but has no owner decision on the cap: it neither gains the
    exemption nor starts dropping old debts."""
    assert "ferry_taxsifter_tax" not in tax_filters.TAX_CAP_EXEMPT_SOURCES
    _owes(2023, date(2026, 12, 31), county="ferry", parcel="33735310001000")
    records = await FerryWATaxDelinquentScraper().scrape("01/01/2026", "12/31/2026")
    assert [r.enrichment_data["bill_year"] for r in records] == [2023]
