"""Asotin tax_delinquent: the rolling PACS tax crawl and the cache-reading scraper.

Real database (TEST_DATABASE_URL), real fixtures: a real statewide-layer answer for
three Asotin parcels and real PACS detail pages (owner names redacted). The crawl's
two network edges (statewide layer, PACS pass) are injected, exactly as the NTS
crawlers inject their fetchers.
"""
from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from src.db.session import system_sync_session
from src.scrapers.asotin_wa_tax_delinquent import AsotinWATaxDelinquentScraper
from src.scrapers.enrichment import pacs_tax
from src.scrapers.reliability import ScraperExecutionError
from src.workers import pacs_tax_crawler as crawler

_FIX = Path(__file__).parent / "fixtures"
_OWING, _PAID, _UNREACHED = "10014003000000000", "10040300100010000", "10040300800020000"
_PAGES = {_OWING: "asotin_pacs_detail_1651.html", _PAID: "asotin_pacs_detail_2712.html"}


_CLEAN = ("DELETE FROM pacs_tax_status WHERE county = 'asotin'",
          "DELETE FROM external_source_health WHERE source_key = 'pacs_tax_inventory:asotin'")


@pytest.fixture
def db():
    with system_sync_session() as s:
        for sql in _CLEAN:
            s.execute(text(sql))
        s.commit()
        yield s
        s.rollback()
        for sql in _CLEAN:
            s.execute(text(sql))
        s.commit()


# The pages' own "as of" is 2026-11-12: the crawl runs "that day", or every answer is stale.
_NOW = datetime(2026, 11, 12, 18, 0, tzinfo=UTC)


def _fetch(url: str) -> dict:
    layer = json.loads((_FIX / "wa_statewide_asotin_3_parcels.json").read_text(encoding="utf-8"))
    return {"count": len(layer["features"])} if "returnCountOnly" in url else layer


def _resolve(county, parcel_ids, *, time_budget_s):
    out = {}
    for pid in parcel_ids:
        page = _PAGES.get(pid)
        out[pid] = (pacs_tax.parse_tax((_FIX / page).read_text(encoding="utf-8"), pid) if page
                    else pacs_tax.TaxAnswer("source_unavailable"))
    return out


def _rows(db) -> dict:
    found = db.execute(text("SELECT * FROM pacs_tax_status WHERE county = 'asotin'"))
    return {m["parcel_id"]: SimpleNamespace(**m) for m in found.mappings().all()}


class TestCrawl:
    def test_inventory_then_one_pass(self, db):
        summary = crawler.crawl_county("asotin", db, fetch=_fetch, resolve=_resolve, now=_NOW)
        assert summary["inventory_added"] == 3
        assert (summary["asked"], summary["settled"], summary["owing"]) == (2, 2, 1)
        rows = _rows(db)
        owing, paid, unreached = rows[_OWING], rows[_PAID], rows[_UNREACHED]
        assert owing.delinquent_amount == Decimal("2270.78")
        assert owing.oldest_delinquent_year == 2026 and owing.as_of == date(2026, 11, 12)
        assert owing.owner_name == "OWNER REDACTED" and owing.checked_at is not None
        # A paid-up parcel keeps no name or address: only owing parcels are leads.
        assert paid.delinquent_amount == Decimal("0") and paid.owner_name is None
        assert paid.mailing_address is None and paid.checked_at is not None
        # Never asked (lease lost / budget): untouched, still first in line.
        assert unreached.attempted_at is None and unreached.checked_at is None

    def test_a_failed_answer_keeps_the_last_good_row(self, db):
        crawler.crawl_county("asotin", db, fetch=_fetch, resolve=_resolve, now=_NOW)
        before = _rows(db)[_OWING]

        def broken(county, parcel_ids, *, time_budget_s):
            return {pid: pacs_tax.TaxAnswer("unparsed") for pid in parcel_ids}

        crawler.crawl_county("asotin", db, fetch=_fetch, resolve=broken,
                             now=_NOW + timedelta(hours=1))
        after = _rows(db)[_OWING]
        assert after.delinquent_amount == before.delinquent_amount
        assert after.checked_at == before.checked_at      # freshness did not move
        assert after.attempted_at > before.attempted_at   # but it rotated back

    def test_a_page_for_another_parcel_is_not_an_answer(self, db):
        crawler.crawl_county("asotin", db, fetch=_fetch, resolve=_resolve, now=_NOW)
        before = _rows(db)[_OWING]

        def mismatch(county, parcel_ids, *, time_budget_s):
            return {pid: pacs_tax.TaxAnswer("parcel_mismatch") for pid in parcel_ids}

        crawler.crawl_county("asotin", db, fetch=_fetch, resolve=mismatch, now=_NOW)
        after = _rows(db)[_OWING]
        assert (after.delinquent_amount, after.outcome) == (before.delinquent_amount, "found")
        assert after.checked_at == before.checked_at  # never counted as coverage

    def test_the_inventory_is_read_once_a_week_not_every_run(self, db):
        crawler.crawl_county("asotin", db, fetch=_fetch, resolve=_resolve, now=_NOW)

        def no_fetch(url):
            raise AssertionError("inventory re-read inside its week")

        crawler.crawl_county("asotin", db, fetch=no_fetch, resolve=_resolve, now=_NOW)

    def test_a_layer_without_features_is_an_error_not_an_empty_county(self):
        with pytest.raises(ValueError):
            crawler.statewide_parcel_ids("asotin", lambda url: {"error": {"code": 400}})


class TestFalseZeros:
    """December 2026: for days every Asotin page read as owing nothing, and the crawl stored
    it as paid. A zero now needs a parcel showing debt on each side of it."""

    _TODAY = date(2026, 12, 28)
    _AT = datetime(2026, 12, 28, 6, 0, tzinfo=UTC)

    def _county(self, db, *, debtors: int = 12, parcels: int = 200):
        """Known prior-year debtors read four days ago, and one batch waiting to be read."""
        from src.scrapers.enrichment.source_health import mark_source_healthy

        read = self._AT - timedelta(days=4)
        for i in range(debtors):
            _seed(db, f"D{i:03d}", owing="900.00", oldest=2024)
        db.execute(text("UPDATE pacs_tax_status SET as_of = :d, attempted_at = :t, checked_at = :t "
                        "WHERE county = 'asotin'"), {"d": read.date(), "t": read})
        for i in range(parcels):
            db.execute(text("INSERT INTO pacs_tax_status (id, county, state, parcel_id) "
                            "VALUES (gen_random_uuid(), 'asotin', 'WA', :p)"), {"p": f"P{i:03d}"})
        mark_source_healthy(db, "pacs_tax_inventory:asotin")
        db.execute(text("UPDATE external_source_health SET last_success_at = :t "
                        "WHERE source_key = 'pacs_tax_inventory:asotin'"), {"t": self._AT})
        db.commit()

    def _pages(self, *, broken=lambda nth: False, paid=lambda nth: False, reach=10_000):
        """The county's pages. ``broken``/``paid`` take the parcel's (or the known debtor's)
        place in the pass; a broken page shows no debt to anyone."""
        self.asked: list[str] = []

        def resolve(county, parcel_ids, *, time_budget_s):
            out, nth_debtor = {}, 0
            for nth, pid in enumerate(parcel_ids):
                if nth >= reach:
                    out[pid] = pacs_tax.TaxAnswer("source_unavailable")
                    continue
                self.asked.append(pid)
                owes = pid.startswith("D") and not paid(nth_debtor)
                nth_debtor += pid.startswith("D")
                due = Decimal("900.00") if owes and not broken(nth) else Decimal("0")
                out[pid] = pacs_tax.TaxAnswer("found", as_of=self._TODAY, statements=[
                    pacs_tax.Statement(2024, "1", due, Decimal("0"), Decimal("0"))])
            return out

        return resolve

    def _crawl(self, db, resolve):
        def no_fetch(url):
            raise AssertionError("the inventory is current")

        return crawler.crawl_county("asotin", db, fetch=no_fetch, resolve=resolve, now=self._AT)

    @staticmethod
    def _state(db):
        rows = _rows(db).values()
        return (sum(1 for r in rows if (r.delinquent_amount or 0) > 0),
                {r.parcel_id for r in rows if r.parcel_id.startswith("P") and r.checked_at})

    def test_a_working_site_stores_every_zero(self, db):
        self._county(db)
        summary = self._crawl(db, self._pages())
        assert (summary["unproven"], summary["false_zero"]) == (0, False)
        owing, read = self._state(db)
        assert owing == 12 and len(read) == 200
        assert self.asked[0].startswith("D") and self.asked[-1].startswith("D")
        assert len(self.asked) == len(set(self.asked)) == 209  # one debtor per 25, plus one

    def test_a_site_showing_no_debt_changes_nothing_and_is_reported(self, db):
        self._county(db)
        before = _rows(db)
        summary = self._crawl(db, self._pages(broken=lambda nth: True))
        assert summary["false_zero"] and summary["unproven"] == summary["asked"] == 209
        assert (summary["settled"], _rows(db)) == (0, before)

    def test_after_an_outage_the_same_parcels_are_read_first(self, db):
        self._county(db)
        self._crawl(db, self._pages(broken=lambda nth: True))
        self._crawl(db, self._pages(reach=40))
        assert self.asked[1:26] == [f"P{i:03d}" for i in range(25)]
        assert len(self._state(db)[1]) == 25  # past the last debt seen: asked again next time

    @pytest.mark.parametrize("broken, proven", [
        (lambda nth: nth >= 30, range(0, 25)),    # stops showing debt during the pass
        (lambda nth: nth < 30, range(50, 200)),   # starts showing it again: 52 is the next debtor
    ])
    def test_a_site_that_changes_mid_pass_keeps_only_the_proven_part(self, db, broken, proven):
        self._county(db)
        summary = self._crawl(db, self._pages(broken=broken))
        owing, read = self._state(db)
        assert owing == 12 and read == {f"P{i:03d}" for i in proven}
        assert not summary["false_zero"] and summary["unproven"] > 0

    def test_a_known_debtor_who_paid_is_believed(self, db):
        self._county(db)
        summary = self._crawl(db, self._pages(paid=lambda nth: nth == 1))
        assert summary["unproven"] == 0
        owing, read = self._state(db)
        assert owing == 11 and len(read) == 200

    def test_a_first_load_knows_no_debtors_and_stores_what_it_reads(self, db):
        self._county(db, debtors=0)
        summary = self._crawl(db, self._pages())
        assert "unproven" not in summary and summary["settled"] == 200

    def test_the_alert_names_the_problem_once(self, db, monkeypatch):
        from src.scrapers.enrichment import pacs_parcel
        from src.workers import ops_alerts

        self._county(db)
        today = datetime.now(UTC).date()
        db.execute(text("UPDATE external_source_health SET last_success_at = now() "
                        "WHERE source_key = 'pacs_tax_inventory:asotin'"))
        db.execute(text("UPDATE pacs_tax_status SET checked_at = now() "
                        "WHERE county = 'asotin' AND checked_at IS NOT NULL"))
        db.commit()
        monkeypatch.setattr(self, "_TODAY", today, raising=False)
        monkeypatch.setattr(pacs_parcel, "resolve_tax", self._pages(broken=lambda nth: True))
        sent = []
        monkeypatch.setattr(ops_alerts, "send_ops_alert", lambda **kw: sent.append(kw["kind"]))
        crawler.crawl_pacs_tax_county("asotin")
        assert sent == ["pacs_tax_false_zero"]

    def test_only_asotin_asks_known_debtors_again(self):
        assert crawler._PROOF_COUNTIES == {"asotin"}


def _seed(db, parcel: str, *, owing: str, oldest: int | None, owner=True, mailing=True,
          checked=True):
    db.execute(text(
        "INSERT INTO pacs_tax_status (id, county, state, parcel_id, outcome, as_of, "
        "delinquent_amount, oldest_delinquent_year, owner_name, property_address, "
        "mailing_address, checked_at) VALUES (gen_random_uuid(), 'asotin', 'WA', :p, "
        "'found', :asof, :amt, :old, :own, :situs, :mail, :chk)"),
        {"p": parcel, "asof": date.today(), "amt": Decimal(owing), "old": oldest,
         "own": "OWNER REDACTED" if owner else None, "situs": "1 TEST ST, CLARKSTON, WA 99403",
         "mail": "PO BOX 1, CLARKSTON, WA 99403" if mailing else None,
         "chk": datetime.now(UTC) if checked else datetime.now(UTC) - timedelta(days=30)})
    from src.scrapers.enrichment.source_health import mark_source_healthy

    mark_source_healthy(db, "pacs_tax_inventory:asotin")  # the crawl's weekly inventory


class TestScraper:
    async def test_delivers_prior_year_debt_and_holds_incomplete_leads(self, db):
        # Years relative to today: "prior year" moves every January.
        year = date.today().year
        _seed(db, "1", owing="900.00", oldest=year - 1)                 # delivered
        _seed(db, "2", owing="2270.78", oldest=year)                    # current year only
        _seed(db, "3", owing="500.00", oldest=year - 1, mailing=False)  # held: no mailing
        _seed(db, "4", owing="0", oldest=None)                          # paid up
        _seed(db, "5", owing="4000.00", oldest=year - 4)                # old debt: Asotin has no cap
        db.commit()
        records = await AsotinWATaxDelinquentScraper().scrape("01/01/2026", "11/12/2026")
        assert [r.parcel_id for r in records] == ["5", "1"]  # largest debt first
        rec = records[1]
        assert rec.enrichment_data["source"] == "asotin_pacs_tax"
        assert rec.enrichment_data["bill_year"] == year - 1
        assert rec.enrichment_data["delinquent_amount"] == "900.00"
        today = date.today()
        assert rec.date_recorded == f"{today.month}/{today.day}/{today.year}"

    async def test_without_the_exemption_an_old_debt_is_dropped_before_billing(
            self, db, monkeypatch):
        from src.scrapers import asotin_wa_tax_delinquent as mod

        year = date.today().year
        _seed(db, "1", owing="900.00", oldest=year - 1)
        _seed(db, "5", owing="4000.00", oldest=year - 4)
        db.commit()
        monkeypatch.setattr(mod, "TAX_CAP_EXEMPT_SOURCES", frozenset())
        records = await AsotinWATaxDelinquentScraper().scrape("01/01/2026", "11/12/2026")
        assert [r.parcel_id for r in records] == ["1"]

    async def test_a_stale_or_partial_cache_fails_instead_of_answering(self, db):
        _seed(db, "1", owing="900.00", oldest=2025)
        for i in range(2, 4):
            _seed(db, str(i), owing="0", oldest=None, checked=False)
        db.commit()
        with pytest.raises(ScraperExecutionError):
            await AsotinWATaxDelinquentScraper().scrape("01/01/2026", "11/12/2026")

    async def test_an_empty_cache_is_never_a_zero(self, db):
        with pytest.raises(ScraperExecutionError):
            await AsotinWATaxDelinquentScraper().scrape("01/01/2026", "11/12/2026")


def test_the_crawl_is_registered_and_scheduled():
    import src.workers.scheduler  # noqa: F401 — installs the beat schedule
    from src.workers import app

    assert "src.workers.pacs_tax_crawler.crawl_pacs_tax" in app.tasks
    assert "src.workers.pacs_tax_crawler" in app.conf.include
    assert any(v["task"] == "src.workers.pacs_tax_crawler.crawl_pacs_tax"
               for v in app.conf.beat_schedule.values())
