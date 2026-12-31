"""A healthy crawl heartbeat must not vouch for an old Snohomish Tribune issue.

The heartbeat renews after ANY readable issue, so a legal-notices page that kept
linking an old PDF would stay "healthy" while the cache drained as its auctions passed,
and Auction Leads would finish DONE with a false "0 leads". Snohomish pre_foreclosure
reads the linked PDF directly and would deliver the old issue's notices as current.
The crawl heartbeat therefore renews only on a CURRENT issue (judged from the issue's
own filename date, so a sale-free week is still current). Real DB for the crawl cases;
the issue-age rule itself is pure.
"""
import asyncio
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import text

from src.scrapers import snohomish_wa_pre_foreclosure as snoho
from src.scrapers.reliability import ScraperExecutionError
from src.scrapers.sources.nts_pdf_archive import ISSUE_STALE_AFTER, issue_age_reason
from src.scrapers.trustee_sale import SnohomishWATrusteeSaleScraper, nts_crawl_heartbeat_key

_TEST_COUNTY = "snoho_stale_issue_test"
_PDF = "https://pacificpublishingcompany.media.clients.ellingtoncms.com/static-4/snoho/images/"


class TestIssueAgeReason:
    def test_three_weeks_is_still_current(self):
        today = date(2026, 11, 27)
        assert issue_age_reason(today - ISSUE_STALE_AFTER, today) is None

    def test_one_day_past_three_weeks_is_stale(self):
        today = date(2026, 11, 27)
        reason = issue_age_reason(today - ISSUE_STALE_AFTER - timedelta(days=1), today)
        assert reason and "22 days old" in reason

    def test_an_unknown_issue_date_is_not_evidence_of_staleness(self):
        assert issue_age_reason(None, date(2026, 11, 27)) is None


class TestPreForeclosureRefusesAnOldIssue:
    def test_an_old_linked_issue_is_refused(self):
        with pytest.raises(ScraperExecutionError, match="links an old issue"):
            snoho._refuse_stale_issue(_PDF + "Legals%20-%209-25-26.pdf", date(2026, 11, 27))

    def test_the_current_issue_is_accepted(self):
        snoho._refuse_stale_issue(_PDF + "Legals%20-%2011-25-26.pdf", date(2026, 11, 27))

    def test_an_undated_filename_is_accepted(self):
        snoho._refuse_stale_issue(_PDF + "Legals_current.pdf", date(2026, 11, 27))




# ─── the crawl heartbeat only renews on a CURRENT issue (real DB) ────────────

@pytest.fixture
def sync_db():
    from src.db.session import SyncSessionLocal

    with SyncSessionLocal() as s:
        yield s


@pytest.fixture
def clean_county(sync_db):
    def _wipe():
        sync_db.execute(text("DELETE FROM nts_notices WHERE county = :c"), {"c": _TEST_COUNTY})
        sync_db.execute(
            text("DELETE FROM external_source_health WHERE source_key = :k"),
            {"k": nts_crawl_heartbeat_key(_TEST_COUNTY)},
        )
        sync_db.commit()

    _wipe()
    yield
    _wipe()


def _issue_url(d: date) -> str:
    return _PDF + f"Legals%20-%20{d.month}-{d.day}-{d.year % 100:02d}.pdf"


def _crawl(monkeypatch, url: str, blocks: list[str]):
    """The real crawl path, given a linked issue URL and that issue's notice blocks.

    The page and the PDF are the network; a readable issue is (blocks, True)."""
    from src.workers import nts_crawler

    monkeypatch.setattr(nts_crawler, "_discover_latest_legals_pdf", lambda *_a, **_k: url)
    monkeypatch.setattr(nts_crawler, "_fetch_legals_issue", lambda _u: (blocks, True))
    return nts_crawler._crawl_pacific_publishing_pdf(
        page_url="https://www.snoho.com/", pdf_path_prefix="/static-4/snoho/images/",
        source="snoho_stale_issue_src", county=_TEST_COUNTY,
    )


def _heartbeat(sync_db):
    from src.scrapers.enrichment.source_health import get_source_state

    return get_source_state(sync_db, nts_crawl_heartbeat_key(_TEST_COUNTY))


class _TestCounty(SnohomishWATrusteeSaleScraper):
    COUNTY = _TEST_COUNTY


class TestHeartbeatNeedsACurrentIssue:
    def test_a_page_still_linking_an_old_issue_does_not_renew_the_heartbeat(
        self, sync_db, clean_county, monkeypatch
    ):
        old = datetime.now(UTC).date() - timedelta(days=40)
        summary = _crawl(monkeypatch, _issue_url(old), [])
        assert summary["issue_read"] is True and summary["heartbeat"] is False
        assert "days old" in summary["stale_issue"]
        assert _heartbeat(sync_db) is None
        # So Auction Leads cannot report the empty cache as a verified zero.
        with pytest.raises(ScraperExecutionError):
            asyncio.run(_TestCounty().scrape("", ""))

    def test_a_current_issue_with_no_trustee_sale_renews_it_and_is_a_verified_zero(
        self, sync_db, clean_county, monkeypatch
    ):
        summary = _crawl(monkeypatch, _issue_url(datetime.now(UTC).date()), [])
        assert summary["heartbeat"] is True and "stale_issue" not in summary
        assert _heartbeat(sync_db)["last_success_at"] is not None
        assert asyncio.run(_TestCounty().scrape("", "")) == []

    def test_an_undated_issue_filename_still_renews_it(self, sync_db, clean_county, monkeypatch):
        summary = _crawl(monkeypatch, _PDF + "Legals_current.pdf", [])
        assert summary["heartbeat"] is True


def _real_blocks() -> list[str]:
    """Every notice block of a real Tribune issue (its sales are long past)."""
    from pathlib import Path

    from src.scrapers.sources import nts_pdf

    raw = (Path(__file__).parent / "fixtures" / "nts_snoho_tribune_2026-08-05.pdf").read_bytes()
    return nts_pdf.split_notice_blocks(nts_pdf.normalize_pdf_text(nts_pdf.extract_pdf_text(raw)))


class TestAStaleIssueIsNotIngested:
    def test_parseable_notices_in_an_old_issue_are_not_stored(
        self, sync_db, clean_county, monkeypatch
    ):
        """Ingesting would refresh fetched_at, the fallback freshness signal of a
        county with no heartbeat, and keep an empty list looking fresh."""
        blocks = _real_blocks()
        assert blocks, "fixture must carry real notice blocks"
        summary = _crawl(monkeypatch, _issue_url(datetime.now(UTC).date() - timedelta(days=40)),
                         blocks)
        assert summary["stale_issue_blocks"] == len(blocks)
        assert summary["blocks"] == 0 and summary["upserted"] == 0
        assert summary["heartbeat"] is False
        stored = sync_db.execute(
            text("SELECT count(*) FROM nts_notices WHERE county = :c"), {"c": _TEST_COUNTY}
        ).scalar_one()
        assert stored == 0

    def test_the_same_notices_in_a_current_issue_are_stored(
        self, sync_db, clean_county, monkeypatch
    ):
        # Positive control for the test above: same blocks, current date, real writes.
        summary = _crawl(monkeypatch, _issue_url(datetime.now(UTC).date()), _real_blocks())
        assert summary["upserted"] > 0 and summary["heartbeat"] is True


class TestQueenAnneUsesTheSameGate:
    """King's Queen Anne News goes through the same crawl; its filenames are padded."""

    @pytest.mark.parametrize("age_days, renews", [(40, False), (0, True)])
    def test_a_dated_queen_anne_issue(self, sync_db, clean_county, monkeypatch, age_days, renews):
        d = datetime.now(UTC).date() - timedelta(days=age_days)
        url = ("https://pacificpublishingcompany.media.clients.ellingtoncms.com"
               f"/static-4/queenannenews/images/legals/QA%20Legals%20{d.month:02d}-"
               f"{d.day:02d}-{d.year % 100:02d}.pdf")
        assert _crawl(monkeypatch, url, [])["heartbeat"] is renews
