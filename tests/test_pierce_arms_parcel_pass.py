"""Pierce ARMS: the parcel pass must start on results page 1, or the run retries.

The parcel pass walks the results forward from wherever the grid is. Before
2026-11-27 a failed "First page" click was swallowed, so on a multi-page search the
pass started on the last page and every earlier page's rows were delivered without a
parcel (and without the address lookups that need one) while the run reported DONE.

Real Chromium on a local page that mimics the ARMS pager: a page-index dropdown and a
First button whose click handler is controlled per test.
"""
import pytest

from src.scrapers import pierce_wa_probate as arms
from src.scrapers.pierce_wa_probate import PierceWAProbateScraper
from src.scrapers.reliability import TransientScrapeError

_SELECT_ID = "cphNoMargin_cphNoMargin_OptionsBar1_ItemList"


def _html(on_first_click: str, *, with_button: bool = True) -> str:
    button = (f"<input type='image' id='OptionsBar1_imgFirst' onclick=\"{on_first_click}\">"
              if with_button else "")
    options = "".join(f"<option>{i}</option>" for i in range(1, 5))
    return (f"<html><body><select id='{_SELECT_ID}'>{options}</select>{button}"
            f"<script>document.getElementById('{_SELECT_ID}').selectedIndex = 3;</script>"
            "</body></html>")


_RESET_NOW = f"document.getElementById('{_SELECT_ID}').selectedIndex = 0; return false;"
_RESET_LATE = (f"setTimeout(() => document.getElementById('{_SELECT_ID}').selectedIndex = 0,"
               " 1200); return false;")
_NO_RESET = "return false;"


@pytest.fixture
async def scraper(monkeypatch):
    from playwright.async_api import async_playwright

    monkeypatch.setattr(arms, "_PAGE_ADVANCE_POLL_MS", 300)
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        try:
            s = PierceWAProbateScraper()
            s.page = await browser.new_page()
            yield s
        finally:
            await browser.close()


async def test_reset_to_page_one_is_confirmed(scraper):
    await scraper.page.set_content(_html(_RESET_NOW))
    await scraper._return_to_first_page(pages_walked=4)
    assert await scraper._page_index() == 0


async def test_a_late_reset_is_still_accepted(scraper):
    """ARMS can apply the postback after the click's own wait has given up."""
    await scraper.page.set_content(_html(_RESET_LATE))
    await scraper._return_to_first_page(pages_walked=4)
    assert await scraper._page_index() == 0


async def test_a_reset_landing_in_the_final_wait_is_accepted(scraper, monkeypatch):
    """The reset lands after the last in-loop check (Codex Low): no needless retry."""
    monkeypatch.setattr(arms, "_PAGE_ADVANCE_POLLS", 1)
    checks: list[int] = []
    real_index = scraper._page_index

    async def counted_index() -> int:
        idx = await real_index()
        checks.append(idx)
        return idx
    monkeypatch.setattr(scraper, "_page_index", counted_index)
    late = (f"setTimeout(() => document.getElementById('{_SELECT_ID}').selectedIndex = 0,"
            " 150); return false;")
    await scraper.page.set_content(_html(late))
    await scraper._return_to_first_page(pages_walked=4)
    # The in-loop check still saw the last page; only the final check saw page 1.
    assert checks == [3, 0]


async def test_a_reset_that_never_lands_retries_the_run(scraper):
    await scraper.page.set_content(_html(_NO_RESET))
    with pytest.raises(TransientScrapeError):
        await scraper._return_to_first_page(pages_walked=4)


async def test_a_missing_first_button_on_a_multipage_search_retries_the_run(scraper):
    await scraper.page.set_content(_html(_NO_RESET, with_button=False))
    with pytest.raises(TransientScrapeError):
        await scraper._return_to_first_page(pages_walked=4)


async def test_a_single_page_search_needs_no_reset(scraper):
    """One page: no First control, no dropdown, nothing to do."""
    await scraper.page.set_content("<html><body>results</body></html>")
    await scraper._return_to_first_page(pages_walked=1)


# ── the pass itself: a failed navigation step retries the run ────────────────
# A results page with one instrument; clicking it swaps in a detail view carrying
# the instrument dropdown, a Legal Description tab and the parcel. "Back to Results"
# swaps the results back. Each test removes or breaks one step.
_INST = "202611010001"
_DETAIL = (
    f"<select id='cphNoMargin_OptionsBar1_ItemList'><option value='1'>{_INST}</option></select>"
    "<span>Legal Description</span><table><tr><th>Parcel Id:</th><td>0123456789</td></tr></table>"
)


def _results(*, back_link: bool = True, instrument: bool = True, next_button: str = "") -> str:
    back = ("<a href='#' onclick=\"document.body.innerHTML = window.RESULTS; return false;\">"
            "Back to Results</a>") if back_link else ""
    cell = (f"<td class='fauxDetailLink' onclick=\"document.body.innerHTML = window.DETAIL;\">"
            f"{_INST}</td>") if instrument else "<td>no rows</td>"
    pages = 2 if next_button else 1
    options = "".join(f"<option>{i}</option>" for i in range(1, pages + 1))
    results = (f"<select id='{_SELECT_ID}'>{options}</select>{next_button}"
               f"<table><tr>{cell}</tr></table>")
    return (f"<html><body>{results}<script>window.RESULTS = {results!r};"
            f"window.DETAIL = {(_DETAIL + back)!r};</script></body></html>")


def _record():
    return arms.ScrapedRecord(enrichment_data={"instrument_number": _INST})


async def test_a_single_page_pass_fills_the_parcel_as_a_string(scraper):
    rec = _record()
    await scraper.page.set_content(_results())
    await scraper._fetch_parcels_from_detail([rec])
    assert rec.parcel_id == "0123456789"  # leading zero kept


async def test_no_way_back_to_the_results_retries_the_run(scraper):
    await scraper.page.set_content(_results(back_link=False))
    with pytest.raises(TransientScrapeError):
        await scraper._fetch_parcels_from_detail([_record()])


async def test_a_results_page_without_instruments_retries_the_run(scraper):
    await scraper.page.set_content(_results(instrument=False))
    with pytest.raises(TransientScrapeError):
        await scraper._fetch_parcels_from_detail([_record()])


_INST2 = "202611010002"


def _two_pages(page_one_link: bool = True) -> str:
    """Page 1 and page 2, each with one instrument. Next swaps in page 2 and moves the
    page dropdown; Back to Results returns to whichever results page was last shown."""
    def results(idx: int, inst: str, nxt: bool, link: bool = True) -> str:
        opts = "".join(f"<option{' selected' if i == idx else ''}>{i + 1}</option>"
                       for i in range(2))
        nxt_btn = ("<input type='image' id='OptionsBar1_imgNext' "
                   "onclick=\"window.RESULTS = window.P2; document.body.innerHTML = window.P2;"
                   " return false;\">") if nxt else ""
        cell = (f"<td class='fauxDetailLink' onclick=\"document.body.innerHTML = "
                f"window.DETAIL_{inst};\">{inst}</td>") if link else f"<td>{inst}</td>"
        return f"<select id='{_SELECT_ID}'>{opts}</select>{nxt_btn}<table><tr>{cell}</tr></table>"

    def detail(inst: str, parcel: str) -> str:
        return (f"<select id='cphNoMargin_OptionsBar1_ItemList'><option value='1'>{inst}</option>"
                f"</select><span>Legal Description</span><table><tr><th>Parcel Id:</th>"
                f"<td>{parcel}</td></tr></table><a href='#' onclick=\"document.body.innerHTML ="
                f" window.RESULTS; return false;\">Back to Results</a>")
    p1, p2 = results(0, _INST, True, page_one_link), results(1, _INST2, False)
    return (f"<html><body>{p1}<script>window.RESULTS = {p1!r}; window.P2 = {p2!r};"
            f"window.DETAIL_{_INST} = {detail(_INST, '0123456789')!r};"
            f"window.DETAIL_{_INST2} = {detail(_INST2, '9876543210')!r};</script></body></html>")


async def test_two_pages_both_get_their_parcels(scraper):
    """Back to Results, then the confirmed Next advance, reaches page 2 (Codex)."""
    first, second = _record(), arms.ScrapedRecord(enrichment_data={"instrument_number": _INST2})
    await scraper.page.set_content(_two_pages())
    await scraper._fetch_parcels_from_detail([first, second])
    assert (first.parcel_id, second.parcel_id) == ("0123456789", "9876543210")


async def test_a_page_without_detail_links_is_skipped_when_it_holds_nothing_pending(scraper):
    """Page 1 shows bare instrument numbers (no detail link) and its row already has a
    parcel; page 2's row is still read (Codex High)."""
    second = arms.ScrapedRecord(enrichment_data={"instrument_number": _INST2})
    await scraper.page.set_content(_two_pages(page_one_link=False))
    await scraper._fetch_parcels_from_detail([second])
    assert second.parcel_id == "9876543210"


async def test_an_unreadable_page_holding_a_pending_row_retries_the_run(scraper):
    first = _record()
    await scraper.page.set_content(_two_pages(page_one_link=False))
    with pytest.raises(TransientScrapeError):
        await scraper._fetch_parcels_from_detail([first])


async def test_the_pass_stops_once_every_pending_row_was_read(scraper):
    """Only page 1's row needs a parcel: page 2 is never visited, so nothing there
    (including a broken Next) can fail the run (Codex High)."""
    rec = _record()
    stuck = "<input type='image' id='OptionsBar1_imgNext' onclick='return false;'>"
    await scraper.page.set_content(_results(next_button=stuck))
    await scraper._fetch_parcels_from_detail([rec])
    assert rec.parcel_id == "0123456789"


async def test_a_next_page_that_never_advances_retries_the_run(scraper, monkeypatch):
    """Two pages, Next does nothing: the old pass stopped and reported success."""
    monkeypatch.setattr(arms, "_PAGE_RETRY_BACKOFF_MS", (0, 0))
    stuck = "<input type='image' id='OptionsBar1_imgNext' onclick='return false;'>"
    rec, on_page_two = _record(), arms.ScrapedRecord(enrichment_data={"instrument_number": _INST2})
    await scraper.page.set_content(_results(next_button=stuck))
    with pytest.raises(TransientScrapeError):
        await scraper._fetch_parcels_from_detail([rec, on_page_two])
    assert rec.parcel_id == "0123456789"  # page 1 was read before the failure
