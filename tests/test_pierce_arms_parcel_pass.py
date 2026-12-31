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
_SHOWN = f"<span id='{arms._INSTRUMENT_ID}'>{{}}</span>"  # the filing a detail page prints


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
    + _SHOWN.format(_INST) + "<span>Legal Description</span><table><tr><th>Parcel Id:</th><td>0123456789</td></tr></table>"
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
                f"</select>{_SHOWN.format(inst)}<span>Legal Description</span><table><tr><th>Parcel Id:</th>"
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


# ── a parcel always belongs to the filing it is filed under ──────────────────
# ARMS can apply a dropdown change late. How it brings the new filing in is unknown, so
# each way is tried: a whole new page, a new panel, or new text in the same cell.
_SWAPS = {
    "page": "document.body.innerHTML = detail(i)",
    "panel": "document.getElementById('panel').innerHTML = panel(i); shown(i)",
    "text": "document.getElementById('pin').textContent = pins[i]; shown(i)",
}


def _slow_detail(how: str, pins: list[str], delay_ms: int) -> str:
    """One results row per pin; the detail dropdown shows pin i only after delay_ms."""
    insts = [f"20261101000{i}" for i in range(len(pins))]
    # Attributes are single-quoted so the page can sit inside a script's double quotes.
    return f"""<html><body></body><script>
const pins = {pins!r}, insts = {insts!r};
const panel = i => "<table><tr><th>Parcel Id:</th><td><span id='pin'>" + pins[i] + "</span></td></tr></table>";
const detail = i => "<select id='cphNoMargin_OptionsBar1_ItemList' onchange='pick(this.selectedIndex)'>"
  + insts.map((t, n) => "<option value='" + n + "'" + (n == i ? " selected" : "") + ">" + t + "</option>").join("")
  + "</select><span>Legal Description</span><div id='panel'>" + panel(i) + "</div>"
  + "<a href='#' onclick='results(); return false;'>Back to Results</a>"
  + "<span id='{arms._INSTRUMENT_ID}'>" + insts[i] + "</span>";
const shown = i => document.getElementById('{arms._INSTRUMENT_ID}').textContent = insts[i];
function pick(i) {{ if ({delay_ms} >= 0) setTimeout(() => {{ {_SWAPS[how]}; }}, {delay_ms}); }}
function results() {{ document.body.innerHTML = "<table>" + insts.map((t, n) =>
  "<tr><td class='fauxDetailLink' onclick='document.body.innerHTML = detail(" + n + ")'>" + t + "</td></tr>").join("") + "</table>"; }}
results();
</script></html>"""


def _leads(n: int) -> list:
    return [arms.ScrapedRecord(enrichment_data={"instrument_number": f"20261101000{i}"})
            for i in range(n)]


@pytest.mark.parametrize("how", _SWAPS)
@pytest.mark.parametrize("delay_ms", [0, 900])
async def test_a_late_filing_gets_its_own_parcel(scraper, how, delay_ms):
    leads = _leads(3)
    await scraper.page.set_content(
        _slow_detail(how, ["1111111111", "2222222222", "3333333333"], delay_ms))
    await scraper._fetch_parcels_from_detail(leads)
    assert [r.parcel_id for r in leads] == ["1111111111", "2222222222", "3333333333"]
    assert scraper._detail_failures == 0


async def test_two_filings_on_one_parcel_both_get_it(scraper):
    leads = _leads(2)
    await scraper.page.set_content(_slow_detail("text", ["1111111111"] * 2, 900))
    await scraper._fetch_parcels_from_detail(leads)
    assert [r.parcel_id for r in leads] == ["1111111111"] * 2


@pytest.mark.parametrize("how", _SWAPS)
async def test_a_blank_field_does_not_take_the_filing_before_it(scraper, how):
    leads = _leads(3)
    await scraper.page.set_content(
        _slow_detail(how, ["1111111111", "", "3333333333"], 900))
    await scraper._fetch_parcels_from_detail(leads)
    assert [r.parcel_id for r in leads] == ["1111111111", None, "3333333333"]


async def test_filings_that_never_open_get_no_parcel(scraper, monkeypatch):
    """One filing opened, the rest never did: theirs stay empty, and it is counted."""
    monkeypatch.setattr(arms, "_LANDING_POLLS", 3)
    leads = _leads(3)
    await scraper.page.set_content(_slow_detail("text", ["1111111111", "2", "3"], -1))
    await scraper._fetch_parcels_from_detail(leads)
    assert [r.parcel_id for r in leads] == ["1111111111", None, None]
    assert scraper._detail_failures == 2


async def test_when_no_filing_ever_opens_the_run_retries(scraper, monkeypatch):
    monkeypatch.setattr(arms, "_LANDING_POLLS", 3)
    await scraper.page.set_content(_slow_detail("text", ["1111111111", "2", "3"], -1))
    with pytest.raises(TransientScrapeError):
        await scraper._fetch_parcels_from_detail(_leads(3)[1:])


async def test_a_filing_without_the_field_does_not_hide_the_next_one(scraper):
    leads = _leads(3)
    html = _slow_detail("panel", ["1111111111", "", "3333333333"], 900).replace(
        "const panel = i => ", "const panel = i => !pins[i] ? 'No legal description' : ")
    await scraper.page.set_content(html)
    await scraper._fetch_parcels_from_detail(leads)
    assert [r.parcel_id for r in leads] == ["1111111111", None, "3333333333"]


async def test_the_filing_on_screen_is_read_before_the_others(scraper):
    """The dropdown lists another filing first: the opened one is still never re-selected."""
    leads = _leads(3)
    html = _slow_detail("text", ["1111111111", "2222222222", "3333333333"], 900).replace(
        "insts.map((t, n) => \"<option", "insts.map((t, n) => [t, n]).reverse().map(([t, n]) => \"<option"
    ).replace("pick(this.selectedIndex)", "pick(Number(this.value))")
    await scraper.page.set_content(html)
    await scraper._fetch_parcels_from_detail(leads)
    assert [r.parcel_id for r in leads] == ["1111111111", "2222222222", "3333333333"]


async def test_the_value_below_the_label_is_read_fresh_too(scraper):
    """The other layout the reader supports: a short cell beside, the parcel in the next row."""
    leads = _leads(3)
    html = _slow_detail("text", ["1111111111", "2222222222", "3333333333"], 900).replace(
        "<td><span id='pin'>", "<td>#</td></tr><tr><td><span id='pin'>")
    await scraper.page.set_content(html)
    await scraper._fetch_parcels_from_detail(leads)
    assert [r.parcel_id for r in leads] == ["1111111111", "2222222222", "3333333333"]


async def test_a_late_page_that_opens_on_another_tab_is_still_read(scraper):
    leads = _leads(2)
    html = _slow_detail("page", ["1111111111", "2222222222"], 900).replace(
        "<span>Legal Description</span><div id='panel'>\" + panel(i)",
        "<span onclick='document.getElementById(`panel`).innerHTML = panel(\" + i + \")'>"
        "Legal Description</span><div id='panel'>\" + ''")
    await scraper.page.set_content(html)
    await scraper._fetch_parcels_from_detail(leads)
    assert [r.parcel_id for r in leads] == ["1111111111", "2222222222"]


async def test_a_page_showing_another_filing_is_never_read(scraper, monkeypatch):
    """The dropdown moves but the page keeps printing the filing before it: no parcel."""
    monkeypatch.setattr(arms, "_LANDING_POLLS", 3)
    leads = _leads(2)
    html = _slow_detail("text", ["1111111111", "2222222222"], 0).replace("; shown(i)", "")
    await scraper.page.set_content(html)
    await scraper._fetch_parcels_from_detail(leads)
    assert [r.parcel_id for r in leads] == ["1111111111", None]


async def test_a_page_without_its_instrument_number_retries_the_run(scraper, monkeypatch):
    """ARMS stops printing the number: nothing can be confirmed, so nothing is read."""
    monkeypatch.setattr(arms, "_LANDING_POLLS", 3)
    html = _slow_detail("page", ["1111111111", "2222222222"], 0).replace(
        f"id='{arms._INSTRUMENT_ID}'", "id='gone'")
    await scraper.page.set_content(html)
    with pytest.raises(TransientScrapeError):
        await scraper._fetch_parcels_from_detail(_leads(2))


# ── as on the live site: each filing is a new document, served late ──────────
_SITE = "http://arms.test"


async def _serve(page, pins: list[str], delay_ms: int, held=None) -> None:
    """Results and detail pages as real navigations. Every detail page but the first is
    answered delay_ms late (or only once ``held`` is set), so the filing before stays on
    screen meanwhile."""
    import asyncio
    insts = [f"20261101000{i}" for i in range(len(pins))]

    async def handle(route):
        url = route.request.url
        if "/detail" in url:
            i = int(url.rsplit("=", 1)[1])
            if i:
                await (held.wait() if held else asyncio.sleep(delay_ms / 1000))
            opts = "".join(f"<option value='{n}'{' selected' if n == i else ''}>{t}</option>"
                           for n, t in enumerate(insts))
            body = (f"<select id='cphNoMargin_OptionsBar1_ItemList' "
                    f"onchange=\"location.href='/detail?i=' + this.value\">{opts}</select>"
                    f"{_SHOWN.format(insts[i])}<span>Legal Description</span><table><tr>"
                    f"<th>Parcel Id:</th><td>{pins[i]}</td></tr></table>"
                    "<a href='/results'>Back to Results</a>")
        else:
            body = "<table>" + "".join(
                f"<tr><td class='fauxDetailLink' onclick=\"location.href='/detail?i={n}'\">"
                f"{t}</td></tr>" for n, t in enumerate(insts)) + "</table>"
        await route.fulfill(content_type="text/html", body=f"<html><body>{body}</body></html>")

    await page.route(f"{_SITE}/**", handle)
    await page.goto(f"{_SITE}/results")


async def test_late_new_pages_each_get_their_own_parcel(scraper):
    leads = _leads(3)
    await _serve(scraper.page, ["1111111111", "2222222222", "3333333333"], 900)
    await scraper._fetch_parcels_from_detail(leads)
    assert [r.parcel_id for r in leads] == ["1111111111", "2222222222", "3333333333"]
    assert scraper._detail_failures == 0


async def test_a_portal_that_stops_answering_retries_the_run(scraper, monkeypatch):
    """The next filing is never served: nothing hangs, the filing still on screen is never
    filed under it, and the run retries rather than deliver rows without parcels."""
    import asyncio
    monkeypatch.setattr(arms, "_LANDING_POLLS", 3)
    leads, held = _leads(3), asyncio.Event()
    await _serve(scraper.page, ["1111111111", "2222222222", "3333333333"], 0, held)
    try:
        with pytest.raises(TransientScrapeError):
            await asyncio.wait_for(scraper._fetch_parcels_from_detail(leads), 60)
    finally:
        held.set()
    assert [r.parcel_id for r in leads] == ["1111111111", None, None]


@pytest.mark.parametrize("fill_ms", [0, 600])
@pytest.mark.parametrize("hidden", [" hidden", ""])
async def test_an_empty_field_opens_its_tab_before_counting_as_blank(scraper, hidden, fill_ms):
    leads = _leads(2)
    html = _slow_detail("page", ["1111111111", "2222222222"], 900).replace(
        "<div id='panel'>\" + panel(i)",
        "<div id='panel'>\" + (i ? `<table" + hidden + "><tr><th>Parcel Id:</th><td></td></tr></table>`"
        " : panel(i))"
    ).replace("<span>Legal Description</span>",
              "<span onclick='setTimeout(() => document.getElementById(`panel`).innerHTML = panel(\""
              " + i + \"), " + str(fill_ms) + ")'>"
              "Legal Description</span>")
    await scraper.page.set_content(html)
    await scraper._fetch_parcels_from_detail(leads)
    assert [r.parcel_id for r in leads] == ["1111111111", "2222222222"]


async def test_running_out_of_time_on_an_empty_field_is_not_a_blank(scraper, monkeypatch):
    """The wait ends before the field wait does: no parcel, and counted as unread."""
    monkeypatch.setattr(arms, "_LANDING_POLLS", 3)
    monkeypatch.setattr(arms, "_FIELD_POLLS", 1_000)
    leads = _leads(1)
    await scraper.page.set_content(_slow_detail("page", [""], 0))
    await scraper._fetch_parcels_from_detail(leads)
    assert leads[0].parcel_id is None
    assert scraper._detail_failures == 1
