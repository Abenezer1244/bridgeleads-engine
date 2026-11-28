"""King LandmarkWeb never finishes a run with a window missing.

A 90-day chunk that failed used to be logged and skipped, and a search that matched
more rows than the one 1000-row page returned was kept as if complete. Both let a
run finish DONE with filings silently missing.
"""
import asyncio

import pytest

from src.scrapers.king_wa_probate import KingCountyLandmarkWebScraper, check_not_truncated


class _NoBrowser(KingCountyLandmarkWebScraper):
    """The real chunk loop with the browser steps stubbed out (no network, no captcha)."""

    def __init__(self, failing_chunk: int):
        super().__init__(record_type="probate")
        self.failing_chunk = failing_chunk
        self.calls = 0

    async def navigate(self, url):  # noqa: D102
        return None

    async def _accept_disclaimer(self):
        return None

    async def _solve_captcha_once(self):
        return None

    async def _install_captcha_route_interceptor(self):
        return None

    async def _search_chunk(self, date_from, date_to):
        self.calls += 1
        if self.calls == self.failing_chunk:
            raise TimeoutError("Page.fill: Timeout 30000ms exceeded")
        return []


def test_chunk_failure_propagates_with_its_own_type():
    s = _NoBrowser(failing_chunk=2)
    # 01/01 -> 12/31 walks several 90-day chunks; the 2nd fails.
    with pytest.raises(TimeoutError):
        asyncio.run(s.scrape("01/01/2026", "12/31/2026"))
    assert s.calls == 2  # stopped at the failure, did not skip on to later windows


def test_chunks_without_failure_complete():
    s = _NoBrowser(failing_chunk=0)
    assert asyncio.run(s.scrape("01/01/2026", "12/31/2026")) == []
    assert s.calls >= 4


def test_full_page_without_a_matching_count_raises():
    with pytest.raises(RuntimeError, match="full page of 1000 rows"):
        check_not_truncated({"recordsTotal": 1500, "recordsFiltered": 1500, "data": [{}] * 1000})
    # recordsTotal may be the whole table: a full page next to it is still suspect.
    with pytest.raises(RuntimeError):
        check_not_truncated({"recordsTotal": 9_000_000, "data": [{}] * 1000})
    # A null filtered count proves nothing.
    with pytest.raises(RuntimeError):
        check_not_truncated({"recordsTotal": None, "recordsFiltered": None, "data": [{}] * 1000})


def test_full_page_with_an_exact_count_passes():
    check_not_truncated({"recordsTotal": 9_000_000, "recordsFiltered": 1000, "data": [{}] * 1000})


def test_partial_pages_pass_whatever_the_counts_say():
    # The live count semantics are unverified; a page short of 1000 cannot be cut off.
    check_not_truncated({"recordsTotal": 9_000_000, "recordsFiltered": 9_000_000, "data": [{}] * 120})
    check_not_truncated({"recordsTotal": 0, "recordsFiltered": 0, "data": []})


def test_contradictory_counts_on_a_full_page_raise():
    # recordsTotal matching the page proves nothing when the filtered count says more.
    with pytest.raises(RuntimeError):
        check_not_truncated({"recordsTotal": 1000, "recordsFiltered": 1500, "data": [{}] * 1000})
    # Without a filtered count, recordsTotal equal to the page is the only proof.
    check_not_truncated({"recordsTotal": 1000, "data": [{}] * 1000})
