"""County portal failures of December 2026, replayed in real Chromium.

Each page below carries only the markup the live portal served on 2026-12-26 that the
scraper acts on; no record on them is real. Pages are served for the portal's own host
with page.route, so nothing reaches the network.
"""
from __future__ import annotations

import re
from urllib.parse import parse_qs

import pytest

from src.scrapers.reliability import ScraperBlockedError, TransientScrapeError
from src.scrapers.templates.eagleweb import _ZERO_ITEMS_RE, EagleWebScraper, _search_ceiling

_HOST = "quickdocs.lewiscountywa.gov"
_ROOT = f"https://{_HOST}/recorder"
_FORM = """<!DOCTYPE html><html><title>Document Search</title><body>{note}
<form name="docSearch" action="/recorder/eagleweb/docSearchPOST.jsp" method="POST">
<input type="text" id="{ids}Start" name="from"><input type="text" id="{ids}End" name="to">
<input type="submit" value="Search"></form></body></html>"""
_RESULTS = """<html><body><p>1 items found, displaying all items.</p><table>
<thead><tr><th>Description</th><th>Summary</th></tr></thead><tbody><tr>
<td><a href="/recorder/eagleweb/viewDoc.jsp?node=1">DEATH CERTIFICATE<br>3600001</a></td>
<td>{day} 09:00:00 AM Grantor: EXAMPLE PERSON</td></tr></tbody></table></body></html>"""


class _Portal:
    """An EagleWeb portal that publishes through ``ceiling`` (None: any date)."""

    def __init__(self, landing: str, *, ids="RecordingDateID", ceiling: str | None = None):
        self.landing, self.ids, self.ceiling = landing, ids, ceiling
        self.searches: list[tuple[str, str]] = []

    def _form(self, note=""):
        return _FORM.format(note=note, ids=self.ids)

    async def serve(self, route):
        path, body = route.request.url.split(_HOST)[1], self.landing
        if "loginPOST" in path or "docSearch.jsp" in path:
            body = self._form()
        elif "login.jsp" in path:
            body = ('<form action="/recorder/web/loginPOST.jsp" method="POST">'
                    '<button type="submit" name="submit">Public Log In</button></form>')
        elif "docSearchPOST" in path:
            sent = parse_qs(route.request.post_data or "")
            window = (sent["from"][0], sent["to"][0])
            self.searches.append(window)
            if self.ceiling and _key(window[1]) > _key(self.ceiling):
                body = self._form(f"<p>Recording Date cannot end after {self.ceiling}</p>")
            else:
                body = "<script>location.replace('/recorder/eagleweb/docSearchResults.jsp?searchId=0')</script>"
        elif "docSearchResults" in path:
            body = _RESULTS.format(day=self.searches[-1][0])
        elif path == "/":
            body = '<html><head><meta http-equiv="REFRESH" content="0;url=/recorder/web/"></head></html>'
        await route.fulfill(status=200, content_type="text/html", body=body)

    async def scrape(self, date_from: str, date_to: str, start=f"{_ROOT}/web/"):
        scraper = EagleWebScraper(start, "lewis", "WA", ["probate"], record_type="probate")
        async with scraper:
            await scraper.page.route(f"https://{_HOST}/**", self.serve)

            async def navigate(url, **_kw):  # the real one resolves DNS first
                await scraper.page.goto(url, wait_until="domcontentloaded")

            scraper.navigate = navigate
            return await scraper.scrape(date_from, date_to), scraper


def _key(mdy: str) -> tuple[int, ...]:
    m, d, y = (int(x) for x in mdy.split("/"))
    return y, m, d


_ACKNOWLEDGE = ('<form action="/recorder/web/loginPOST.jsp" method="POST">'
                '<input type="submit" value="I Acknowledge"></form>')
_AGREE = '<form action="/recorder/web/login.jsp"><button type="submit">Agree</button></form>'
_CHALLENGE = "<title>Just a moment...</title><p>Performance and Security by Cloudflare</p><form></form>"


async def test_a_window_past_the_published_date_is_searched_up_to_it():
    portal = _Portal(_ACKNOWLEDGE, ceiling="12/24/2026")
    records, scraper = await portal.scrape("12/19/2026", "12/26/2026")
    assert portal.searches == [("12/19/2026", "12/26/2026"), ("12/19/2026", "12/24/2026")]
    assert len(records) == 1
    assert scraper.covered_to == "12/24/2026"
    assert "only through 12/24/2026" in scraper.scrape_warnings[0]


async def test_later_chunks_past_the_published_date_are_not_asked_for():
    portal = _Portal(_ACKNOWLEDGE, ceiling="12/10/2026")
    _records, scraper = await portal.scrape("12/01/2026", "12/26/2026")
    assert portal.searches[-1] == ("12/08/2026", "12/10/2026")
    assert scraper.covered_to == "12/10/2026"


async def test_a_published_date_on_a_chunk_boundary_is_still_recorded():
    portal = _Portal(_ACKNOWLEDGE, ceiling="12/08/2026")
    _records, scraper = await portal.scrape("12/01/2026", "12/20/2026")
    assert scraper.covered_to == "12/08/2026"


async def test_a_window_wholly_unpublished_is_a_failure_never_a_zero():
    with pytest.raises(TransientScrapeError, match="published recordings only through 12/10/2026"):
        await _Portal(_ACKNOWLEDGE, ceiling="12/10/2026").scrape("12/19/2026", "12/26/2026")


async def test_a_portal_with_no_limit_covers_the_whole_window():
    records, scraper = await _Portal(_ACKNOWLEDGE).scrape("12/19/2026", "12/26/2026")
    assert len(records) == 1 and scraper.covered_to is None and scraper.scrape_warnings == []


async def test_a_landing_page_that_only_forwards_is_followed():  # Pacific
    records, _s = await _Portal(_ACKNOWLEDGE, ids="RecDateID").scrape(
        "12/19/2026", "12/22/2026", start=f"https://{_HOST}/")
    assert len(records) == 1


async def test_the_public_login_is_found_as_a_button_too():  # Thurston
    records, _s = await _Portal(_AGREE, ids="recordingDateID").scrape("12/19/2026", "12/26/2026")
    assert len(records) == 1


async def test_a_bot_check_is_reported_as_a_block(monkeypatch):  # Spokane
    async def no_wait(self, timeout_s=0):
        pass

    monkeypatch.setattr(EagleWebScraper, "_wait_through_cloudflare", no_wait)
    with pytest.raises(ScraperBlockedError, match="cloudflare"):
        await _Portal(_CHALLENGE).scrape("12/19/2026", "12/26/2026")


async def test_no_search_is_run_without_our_dates():
    portal = _Portal(_ACKNOWLEDGE, ids="SomeNewDateField")
    with pytest.raises(TransientScrapeError, match="date fields never appeared"):
        await portal.scrape("12/19/2026", "12/26/2026")
    assert portal.searches == []


def test_the_zero_marker_is_an_exact_zero():
    assert _ZERO_ITEMS_RE.search("0 items found")
    assert not _ZERO_ITEMS_RE.search("100 items found")
    assert not _ZERO_ITEMS_RE.search("1,000 items found")
    assert _search_ceiling("Recording Date cannot end after 1/2/2027").strftime("%Y-%m-%d") == "2027-01-02"
    assert _search_ceiling("verified through December 24, 2026") is None


# --- Okanogan (Tyler SelfService)

async def _tyler(serve):
    from src.scrapers.templates.tyler_selfservice import TylerSelfServiceScraper

    scraper = TylerSelfServiceScraper(base_url="https://okanogancountywa-web.tylerhost.net/Web",
                                      county="okanogan", state="WA", record_types=["probate"],
                                      record_type="probate")
    async with scraper:
        await scraper.page.route(re.compile("tylerhost"), serve)

        async def navigate(url, **_kw):
            response = await scraper.page.goto(url, wait_until="domcontentloaded")
            scraper.nav_status = response.status

        scraper.navigate = navigate
        await scraper.navigate(scraper.base_url)
        return await scraper._bypass_disclaimer(), scraper


async def test_an_aborted_disclaimer_click_is_tried_again():
    clicks: list[str] = []

    async def serve(route):
        if route.request.method == "POST":
            clicks.append("click")
            if len(clicks) == 1:
                return await route.abort("aborted")
            return await route.fulfill(status=200, content_type="text/html", body="<p>Home</p>")
        await route.fulfill(status=200, content_type="text/html", body=(
            '<form method="POST" action="/Web/accept"><button id="submitDisclaimerAccept" disabled>'
            "I Accept</button></form>"))

    from src.config import settings

    assert settings.MAX_RETRIES > 1
    accepted, _s = await _tyler(serve)
    assert accepted and len(clicks) == 2


async def test_a_refused_portal_is_a_block_not_a_layout_change():
    from src.scrapers.templates.tyler_selfservice import TylerSelfServiceScraper

    s = TylerSelfServiceScraper(base_url="https://okanogancountywa-web.tylerhost.net/Web",
                                county="okanogan", state="WA", record_types=["probate"], record_type="probate")
    async with s:
        async def refused(_url, **_kw):
            s.nav_status = 403

        s.navigate = refused
        with pytest.raises(ScraperBlockedError, match="HTTP 403"):
            await s.scrape("12/19/2026", "12/26/2026")


async def test_a_refusal_on_the_second_try_is_a_block_too():
    visits: list[str] = []

    async def serve(route):
        if route.request.method == "POST":
            return await route.abort("aborted")
        visits.append("get")
        if len(visits) > 1:
            return await route.fulfill(status=403, content_type="text/html", body="Forbidden")
        await route.fulfill(status=200, content_type="text/html", body=(
            '<form method="POST" action="/Web/accept"><button id="submitDisclaimerAccept">I Accept</button></form>'))

    with pytest.raises(ScraperBlockedError, match="HTTP 403"):
        await _tyler(serve)


# --- Benton's auction crawl reuses this search and reconciles cancellations against it

async def test_a_shortened_window_never_certifies_the_benton_crawl(monkeypatch):
    from src.scrapers.sources import nts_benton_crawl as crawl

    async def nothing(self, *_a, **_k):
        return True

    async def shortened(self):
        self.covered_to = "12/24/2026"

    for name in ("navigate", "_accept_disclaimer", "_configure_search"):
        monkeypatch.setattr(EagleWebScraper, name, nothing)
    monkeypatch.setattr(EagleWebScraper, "_submit_search", shortened)
    with pytest.raises(RuntimeError, match="only through 12/24/2026"):
        await crawl.collect("12/20/2026", "12/26/2026")
