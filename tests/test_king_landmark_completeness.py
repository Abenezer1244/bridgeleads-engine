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
        self.windows: list[tuple[str, str]] = []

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
        self.windows.append((date_from, date_to))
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


def test_one_day_range_searches_that_day():
    # chunk_windows walks nothing for a zero-length span; that finished DONE with 0.
    s = _NoBrowser(failing_chunk=0)
    assert asyncio.run(s.scrape("03/05/2026", "03/05/2026")) == []
    assert s.windows == [("03/05/2026", "03/05/2026")]


def test_full_page_without_a_matching_count_raises():
    with pytest.raises(RuntimeError, match="matched 1500 rows but returned 1000"):
        check_not_truncated({"recordsTotal": 1500, "recordsFiltered": 1500, "data": [{}] * 1000})
    # recordsTotal may be the whole table: a full page next to it is still suspect.
    with pytest.raises(RuntimeError):
        check_not_truncated({"recordsTotal": 9_000_000, "data": [{}] * 1000})
    # A null filtered count proves nothing.
    with pytest.raises(RuntimeError):
        check_not_truncated({"recordsTotal": None, "recordsFiltered": None, "data": [{}] * 1000})


def test_full_page_with_an_exact_count_passes():
    check_not_truncated({"recordsTotal": 9_000_000, "recordsFiltered": 1000, "data": [{}] * 1000})


def test_a_one_row_gap_on_a_short_page_is_logged_not_fatal(caplog):
    # Live King 2026-11-30: 12 counted, 11 served on a 7-day window.
    with caplog.at_level("WARNING"):
        check_not_truncated({"recordsTotal": 12, "recordsFiltered": 12, "data": [{}] * 11})
    assert "counted 12 rows but served 11" in caplog.text


def test_a_larger_gap_or_an_empty_page_still_raises():
    with pytest.raises(RuntimeError, match="matched 750 rows but returned 500"):
        check_not_truncated({"recordsTotal": 9_000_000, "recordsFiltered": 750, "data": [{}] * 500})
    with pytest.raises(RuntimeError, match="matched 13 rows but returned 11"):
        check_not_truncated({"recordsFiltered": 13, "data": [{}] * 11})
    with pytest.raises(RuntimeError, match="matched 1 rows but returned 0"):
        check_not_truncated({"recordsFiltered": 1, "data": []})
    with pytest.raises(RuntimeError, match="matched 1001 rows but returned 1000"):
        check_not_truncated({"recordsFiltered": 1001, "data": [{}] * 1000})


def test_short_pages_that_hold_every_match_pass():
    check_not_truncated({"recordsTotal": 9_000_000, "recordsFiltered": 120, "data": [{}] * 120})
    check_not_truncated({"recordsTotal": 9_000_000, "data": [{}] * 120})  # whole-table total only
    check_not_truncated({"recordsTotal": 0, "recordsFiltered": 0, "data": []})


def test_contradictory_counts_on_a_full_page_raise():
    # recordsTotal matching the page proves nothing when the filtered count says more.
    with pytest.raises(RuntimeError):
        check_not_truncated({"recordsTotal": 1000, "recordsFiltered": 1500, "data": [{}] * 1000})
    # Without a filtered count, recordsTotal equal to the page is the only proof.
    check_not_truncated({"recordsTotal": 1000, "data": [{}] * 1000})


def _form(doctype="7", begin="03/01/2026", end="03/31/2026"):
    return {"doctype": doctype, "beginDate": begin, "endDate": end}


def test_search_form_must_be_the_search_asked_for():
    from src.scrapers.king_wa_probate import check_search_form
    from src.scrapers.reliability import TransientScrapeError, is_transient_scrape_error

    check_search_form(_form(), "7", "03/01/2026", "03/31/2026")
    check_search_form(_form(begin="3/1/2026"), "7", "03/01/2026", "03/31/2026")  # re-rendered
    bad = [
        (_form(doctype="60"), "7"),     # dropdown default instead of our category
        (_form(), None),                # category never selected
        (_form(begin=""), "7"),         # date fill failed
        (_form(end="02/28/2026"), "7"),  # stale window from the previous chunk
    ]
    for form, doctype in bad:
        with pytest.raises(TransientScrapeError) as info:
            check_search_form(form, doctype, "03/01/2026", "03/31/2026")
        assert is_transient_scrape_error(info.value)


def test_busy_recorder_is_retried_and_a_refusal_fails_loud():
    from src.scrapers.king_wa_probate import check_search_status, read_search_response
    from src.scrapers.reliability import TransientScrapeError, is_transient_scrape_error

    ok = '{"recordsTotal": 0, "recordsFiltered": 0, "data": []}'
    assert read_search_response(200, ok)["data"] == []
    for status in (408, 429, 500, 501, 502, 503, 504, 507, 599):
        with pytest.raises(TransientScrapeError) as info:
            check_search_status("DocumentTypeSearch", status)
        assert is_transient_scrape_error(info.value)
    with pytest.raises(TransientScrapeError):
        read_search_response(503, "<html>busy</html>")
    for status in (403, 404):
        with pytest.raises(RuntimeError) as info:
            check_search_status("GetSearchResults", status)
        assert not is_transient_scrape_error(info.value)


class _FakePage:
    """page.evaluate answers in order; anything past the script is a failure."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.calls = 0

    async def evaluate(self, *_a, **_k):
        self.calls += 1
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def test_a_busy_first_step_is_reported_before_the_second_runs():
    from src.scrapers.reliability import TransientScrapeError

    s = KingCountyLandmarkWebScraper(record_type="probate")
    s.page = _FakePage(429, RuntimeError("second fetch blew up"))
    form = {"doctype": "7", "beginDate": "03/01/2026", "endDate": "03/31/2026"}
    with pytest.raises(TransientScrapeError):
        asyncio.run(s._execute_document_search(form, "token"))
    assert s.page.calls == 1  # step 2 never ran


def test_two_ok_steps_return_the_results_envelope():
    s = KingCountyLandmarkWebScraper(record_type="probate")
    s.page = _FakePage(200, {"status": 200, "body": '{"recordsTotal": 0, "data": []}'})
    form = {"doctype": "7", "beginDate": "03/01/2026", "endDate": "03/31/2026"}
    assert asyncio.run(s._execute_document_search(form, "token"))["data"] == []


# ─── Adversarial review fixes ────────────────────────────────────────────────

def test_an_empty_valued_category_the_scraper_selected_is_accepted():
    from src.scrapers.king_wa_probate import check_search_form
    from src.scrapers.reliability import TransientScrapeError

    check_search_form(_form(doctype=""), "", "03/01/2026", "03/31/2026")  # "All Categories"
    with pytest.raises(TransientScrapeError):
        check_search_form(_form(doctype=""), None, "03/01/2026", "03/31/2026")  # none picked
    # The form reads null when the dropdown is missing or nothing is selected: that is
    # never the selected empty option.
    with pytest.raises(TransientScrapeError):
        check_search_form(_form(doctype=None), "", "03/01/2026", "03/31/2026")
    with pytest.raises(RuntimeError):  # a non-ASCII digit count is not a count
        check_not_truncated({"recordsFiltered": "١٢", "data": [{}] * 1000})


def test_counts_sent_as_strings_are_still_checked():
    with pytest.raises(RuntimeError, match="matched 1500 rows but returned 1000"):
        check_not_truncated({"recordsFiltered": "1500", "data": [{}] * 1000})
    check_not_truncated({"recordsFiltered": "1000", "data": [{}] * 1000})


class _JsonWindow(KingCountyLandmarkWebScraper):
    """The real page loop; the DOM must never be read after a JSON search."""

    def __init__(self, rows):
        super().__init__(record_type="probate")
        self._json_results = rows

    async def _extract_page_dom(self):
        raise AssertionError("DOM read after an authoritative JSON result")

    async def _go_next_page(self):
        raise AssertionError("paged the DOM after an authoritative JSON result")


def test_an_empty_json_result_is_authoritative():
    assert asyncio.run(_JsonWindow([])._extract_all_pages()) == []


def test_a_json_result_is_the_whole_window():
    from tests.test_king_probate_rows import _row

    row = _row(**{"5": "BANEZ MATILDE UMIPIG", "6": "BANEZ JOSELITO U",
                  "14": "PID: 3424049092 QTR: NW SEC: 34 TWP: 24 RGE: 4"})
    (rec,) = asyncio.run(_JsonWindow([row])._extract_all_pages())
    assert rec.parcel_id == "3424049092"
