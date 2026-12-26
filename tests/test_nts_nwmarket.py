"""Asotin NTS source (Lewiston Tribune legal notices on nwmarket.com).

Runs against a REAL saved advert page (2026-11-12), the listing's own markup,
and two real Asotin trustee-sale PDFs (MTC 2026-10-09 sale; Aztec, postponed twice).
"""
from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from src.scrapers.sources import nts_nwmarket as nwm
from src.scrapers.sources import nts_pdf
from src.scrapers.sources import nts_tacoma_index as nts

_FIX = Path(__file__).parent / "fixtures"


def _notice(name: str) -> str:
    return nts_pdf.normalize_pdf_text(nts_pdf.extract_pdf_text((_FIX / name).read_bytes()))


def _advert(n: int) -> str:
    return f"https://www.nwmarket.com/marketplace/advert/-notices_{n}"


_NEXT = '<a title="Next Page" href="#" class="page-link">'


def _listing(*ads: tuple[int, str], more=True) -> str:
    """Listing markup as the site serves it (2026-12-26), without the notices' text."""
    return (_NEXT if more else "") + "".join(
        f'<div id="advert_{n}"><time datetime="{day} 00:00:00.0">Post Date</time>'
        f'<div class="footer-button"><a href="{_advert(n)}" class="button">Show More</a></div></div>'
        for n, day in ads)


class TestDiscovery:
    def test_each_listed_advert_keeps_its_own_post_date(self):
        assert nwm.listed_adverts(_listing((9, "2026-12-01"), (7, "2026-11-22"))) == [
            (_advert(9), date(2026, 12, 1)), (_advert(7), date(2026, 11, 22))]

    def test_an_undated_advert_never_borrows_a_neighbours_date(self):
        html = _listing((9, "2026-12-01")) + '<time datetime="2026-11-30 0">' + _listing((8, "2026-11-22"))
        assert dict(nwm.listed_adverts(html))[_advert(8)] == date(2026, 11, 22)

    def test_another_hosts_link_is_not_an_advert(self):
        assert nwm.listed_adverts(_listing((9, "2026-12-01")).replace("nwmarket.com", "evil.example")) == []

    def test_advert_page_yields_its_pdf(self):
        html = (_FIX / "nts_nwmarket_advert_2318.html").read_text(encoding="utf-8")
        assert nwm.extract_pdf_url(html) == (
            "https://www.nwmarket.com/marketplace/image/notices/156590/156590_pdf.pdf")

    def test_a_page_without_a_pdf_is_none(self):
        assert nwm.extract_pdf_url("<html><body>Listing no longer available</body></html>") is None


class TestAsotinNotices:
    def test_mtc_notice_parses_every_field(self):
        text = _notice("nts_nwmarket_asotin_155936.pdf")
        assert nwm.is_asotin_property(text)
        p = nts.parse_tacoma_notice(text)
        assert p["ts_number"] == "WA01000007-26-1"
        assert p["parcel"] == "10040300800020000"  # 17 digits, kept whole
        assert p["auction_date"] == "October 9, 2026"
        assert p["property_address"] == "909 WALK LANE, CLARKSTON, WA 99403"
        assert p["principal_owing"] == Decimal("303723.49")
        assert p["trustee"] == "MTC Financial Inc. dba Trustee Corps"

    def test_aztec_notice_takes_the_last_postponement_and_a_clean_address(self):
        text = _notice("nts_nwmarket_asotin_155674.pdf")
        assert nwm.is_asotin_property(text)
        p = nts.parse_tacoma_notice(text)
        # Sale sentence says July 10; continued to Aug 14, then to Sept 11.
        assert (p["auction_date"], p["auction_time"]) == ("September 11, 2026", "10:00 AM")
        assert p["property_address"] == "1104 8th Street, Clarkston, WA 99403"
        assert p["ts_number"] == "REF-366189"
        assert p["principal_owing"] == Decimal("227084.99")
        assert nts.is_valid_nts(p)

    def test_rows_are_tagged_asotin_and_this_source(self):
        p = nts.parse_tacoma_notice(_notice("nts_nwmarket_asotin_155936.pdf"))
        row = nts.notice_to_row(p, source_url="https://www.nwmarket.com/x.pdf", today=date(2026, 9, 1),
                                source=nwm.SOURCE, county=nwm.COUNTY)
        assert row is not None and (row["source"], row["county"]) == ("lmtribune_nwmarket", "asotin")

    def test_another_countys_notice_is_not_asotin(self):
        king = (_FIX / "nts_king_postponed_guiler.txt").read_text(encoding="utf-8")
        assert not nwm.is_asotin_property(king)

    @pytest.mark.parametrize("text", [
        # A sale held at the Asotin courthouse, or a court in Asotin, is not the property.
        "will sell at main stairs Asotin County Courthouse the real property situated in "
        "the County of Garfield, State of Washington",
        "SUPERIOR COURT OF WASHINGTON FOR THE COUNTY OF ASOTIN In re the Estate of",
    ])
    def test_asotin_venue_or_court_alone_is_not_an_asotin_property(self, text):
        assert not nwm.is_asotin_property(text)


def test_the_crawl_task_is_registered_and_scheduled():
    import src.workers.nts_crawler  # noqa: F401 — import registers the @app.task crawlers
    import src.workers.scheduler  # noqa: F401 — import installs the beat schedule
    from src.workers import app

    assert "src.workers.nts_crawler.crawl_nts_nwmarket_asotin" in app.tasks
    tasks = {v["task"] for v in app.conf.beat_schedule.values()}
    assert "src.workers.nts_crawler.crawl_nts_nwmarket_asotin" in tasks


def test_the_crawl_runs_twice_a_day_so_one_failed_run_costs_half_a_day():
    import src.workers.scheduler  # noqa: F401 — import installs the beat schedule
    from src.workers import app

    sched = app.conf.beat_schedule["crawl-nts-nwmarket-asotin"]["schedule"]
    assert sched.hour == {10, 22} and sched.minute == {0}


def test_a_readable_non_sale_pdf_is_a_read_not_an_extraction_failure():
    # Real 2026-11-12 WSU bid notice: enough text to be a real read, no trustee sale.
    from src.workers.nts_crawler import _NWM_MIN_TEXT_CHARS

    text = _notice("nts_nwmarket_other_156590.pdf")
    assert len(text) >= _NWM_MIN_TEXT_CHARS
    assert nts_pdf.split_notice_blocks(text) == []
    assert not nwm.is_asotin_property(text)


# --- a listing fetch retries transient failures (prod 2026-11-16: one DNS blip lost the day)

class _Resp:
    def __init__(self, status):
        self.status_code = status


def _answers(*items):
    it = iter(items)

    def fetch():
        a = next(it)
        if isinstance(a, BaseException):
            raise a
        return a
    return fetch


def test_a_dns_failure_is_retried_and_the_answer_used():
    from src.workers.nts_crawler import _get_with_retry

    waits: list[float] = []
    ok = _Resp(200)
    resp, attempts, last = _get_with_retry(
        _answers(ValueError("Target host could not be resolved"), _Resp(503), ok), waits=(0, 15, 45), sleep=waits.append)
    assert (resp, attempts, last) == (ok, 3, None)
    assert waits == [15, 45]


def test_network_errors_and_429_are_retried_until_exhausted():
    import requests

    from src.workers.nts_crawler import _get_with_retry

    resp, attempts, last = _get_with_retry(
        _answers(requests.ConnectionError("reset"), _Resp(429), requests.Timeout("slow")),
        waits=(0, 1, 1), sleep=lambda _s: None)
    assert resp is None and attempts == 3 and isinstance(last, requests.Timeout)


def test_a_refused_target_or_a_4xx_is_never_retried():
    from src.workers.nts_crawler import _get_with_retry

    calls: list[int] = []

    def refused():
        calls.append(1)
        raise ValueError("Target is not allowed")              # an SSRF refusal
    with pytest.raises(ValueError, match="not allowed"):
        _get_with_retry(refused, waits=(0, 1, 1), sleep=lambda _s: None)
    assert calls == [1]
    gone = _Resp(404)
    assert _get_with_retry(_answers(gone), waits=(0, 1, 1), sleep=lambda _s: None) == (gone, 1, None)


def test_a_celery_time_limit_is_never_swallowed():
    from src.workers.nts_crawler import _get_with_retry

    class SoftTimeLimitExceeded(Exception):
        pass
    with pytest.raises(SoftTimeLimitExceeded):
        _get_with_retry(_answers(SoftTimeLimitExceeded()), waits=(0, 1), sleep=lambda _s: None)


def test_the_other_dns_failure_is_retried_but_an_ssl_error_is_not():
    import requests

    from src.workers.nts_crawler import _get_with_retry

    ok = _Resp(200)
    assert _get_with_retry(_answers(ValueError("Target host did not resolve"), ok),
                           waits=(0, 1), sleep=lambda _s: None) == (ok, 2, None)
    with pytest.raises(requests.exceptions.SSLError):
        _get_with_retry(_answers(requests.exceptions.SSLError("bad cert"), ok),
                        waits=(0, 1), sleep=lambda _s: None)


def test_no_retry_starts_past_the_deadline_and_a_discarded_answer_is_closed():
    from src.workers.nts_crawler import _get_with_retry

    closed: list[int] = []

    class Busy(_Resp):
        def close(self):
            closed.append(self.status_code)

    resp, attempts, last = _get_with_retry(
        _answers(Busy(503), _Resp(200)), waits=(0, 15), sleep=lambda _s: None,
        deadline=100.0, clock=lambda: 90.0)              # 90 + 15 >= 100: no second try
    assert (resp, attempts, str(last)) == (None, 1, "HTTP 503")
    assert closed == [503]


# --- discovery over the listing pages (the sitemap answers 404 since 2026-11-16)

class _Page:
    def __init__(self, text="", status=200):
        self.text, self.status_code = text, status


def _discover(monkeypatch, pages: dict[int, _Page], since: date):
    from src.workers import nts_crawler

    asked: list[str] = []
    monkeypatch.setattr(nts_crawler.time, "sleep", lambda _s: None)

    def get(url, **_kw):
        asked.append(url)
        return pages[int(url.split("page=")[1]) if "page=" in url else 1]

    return nts_crawler._nwm_discover(get, since, headers={}, deadline=None), asked


def test_discovery_walks_back_to_the_window_start_and_reads_oldest_first(monkeypatch):
    pages = {1: _Page(_listing((9, "2026-12-01"), (8, "2026-11-28"))),
             2: _Page(_listing((7, "2026-11-22"), (6, "2026-11-10"))),
             3: _Page(_listing((5, "2026-11-09")))}
    (due, newest), asked = _discover(monkeypatch, pages, date(2026, 11, 13))
    assert [u for u, _v in due] == [_advert(7), _advert(8), _advert(9)]
    assert newest == date(2026, 12, 1) and len(asked) == 3


@pytest.mark.parametrize("broken", [_Page(status=404), _Page("<html>Maintenance</html>")])
def test_an_unreadable_listing_page_is_a_failure_not_a_quiet_week(monkeypatch, broken):
    with pytest.raises(RuntimeError, match="listing page 2"):
        _discover(monkeypatch, {1: _Page(_listing((9, "2026-12-01"))), 2: broken}, date(2026, 11, 13))


def test_the_page_without_a_next_link_is_the_listings_last(monkeypatch):
    pages = {1: _Page(_listing((9, "2026-12-01"), (8, "2026-11-28"))),
             2: _Page(_listing((7, "2026-11-22"), more=False))}
    (due, _newest), asked = _discover(monkeypatch, pages, date(2026, 1, 1))
    assert len(due) == 3 and len(asked) == 2


def test_an_advert_the_page_shows_but_we_cannot_read_is_a_failure(monkeypatch):
    undated = _Page(_listing((9, "2026-12-01"), more=False) + '<div id="advert_8" class="list">')
    with pytest.raises(RuntimeError, match="read 1 of 2 adverts"):
        _discover(monkeypatch, {1: undated}, date(2026, 11, 13))


def test_a_site_that_ignores_the_page_number_is_a_failure(monkeypatch):
    same = _Page(_listing((9, "2026-12-01"), (8, "2026-11-28")))
    with pytest.raises(RuntimeError, match="repeats"):
        _discover(monkeypatch, {1: same, 2: same}, date(2026, 1, 1))


@pytest.mark.parametrize(("days_old", "vouches"), [(2, True), (25, False)])
def test_a_paper_that_stopped_posting_is_never_recorded_as_read(monkeypatch, days_old, vouches):
    """The whole crawl on the real test database, the site and alerts replaced."""
    from datetime import UTC, datetime, timedelta

    from src.workers import nts_crawler, ops_alerts

    posted = (datetime.now(UTC).date() - timedelta(days=days_old)).isoformat()
    beats, alerts = [], []
    monkeypatch.setattr(nts_crawler, "_nwm_window_start", lambda _db, today: today - timedelta(days=60))
    monkeypatch.setattr(nts_crawler, "_nwm_discover",
                        lambda *_a, **_k: ([], date.fromisoformat(posted)))
    monkeypatch.setattr(nts_crawler, "_record_crawl_heartbeat", lambda _db, c: beats.append(c))
    monkeypatch.setattr(ops_alerts, "send_ops_alert", lambda kind, key, *_a, **_k: alerts.append(key))
    nts_crawler.crawl_nts_nwmarket_asotin()
    assert (beats == ["asotin"]) is vouches
    assert ("nts_crawl_stopped:lmtribune_nwmarket" in alerts) is not vouches


def test_after_an_outage_the_window_reaches_back_to_the_last_complete_read(monkeypatch):
    from datetime import UTC, datetime

    from src.scrapers.enrichment import source_health
    from src.workers.nts_crawler import _nwm_window_start

    def last(day):
        monkeypatch.setattr(source_health, "get_source_state", lambda _db, _k: day and {
            "last_success_at": datetime.fromisoformat(day).replace(tzinfo=UTC)})

    today = date(2026, 12, 26)
    for day, start in (("2026-12-25", date(2026, 12, 19)), ("2026-11-15", date(2026, 11, 13)),
                       ("2026-01-01", date(2026, 10, 27)), (None, date(2026, 12, 19))):
        last(day)
        assert _nwm_window_start(None, today) == start


def test_an_old_advert_that_fails_holds_the_heartbeat_for_three_tries(monkeypatch, redis_client):
    """Catching up on an outage: a failed advert older than the usual window is asked for
    again, and one that never reads does not stop the source for good."""
    from datetime import UTC, datetime, timedelta

    from src.utils import safe_http
    from src.workers import nts_crawler

    today = datetime.now(UTC).date()
    ad = (_advert(990000001), (today - timedelta(days=20)).isoformat())
    beats: list[str] = []
    monkeypatch.setattr(nts_crawler.time, "sleep", lambda _s: None)
    monkeypatch.setattr(nts_crawler, "_nwm_discover", lambda *_a, **_k: ([ad], today))
    monkeypatch.setattr(nts_crawler, "_record_crawl_heartbeat", lambda _db, c: beats.append(c))
    monkeypatch.setattr(nts_crawler, "_alert_if_crawl_barren", lambda *_a, **_k: None)

    def down(*_a, **_k):
        raise ConnectionError("reset")

    monkeypatch.setattr(safe_http, "safe_get_following", down)
    good = (_advert(990000002), today.isoformat())
    for _run in range(2):
        nts_crawler.crawl_nts_nwmarket_asotin()
    assert beats == []
    # Third and last try: the hold is over, and a run that read something may vouch.
    monkeypatch.setattr(nts_crawler, "_nwm_discover", lambda *_a, **_k: ([ad, good], today))
    page = (_FIX / "nts_nwmarket_advert_2318.html").read_text(encoding="utf-8")

    def answers(url, **_k):
        if url == ad[0]:
            raise ConnectionError("reset")
        return SimpleNamespace(status_code=200, url=url, text=page)

    monkeypatch.setattr(safe_http, "safe_get_following", answers)
    monkeypatch.setattr(nts_crawler, "_fetch_pdf_text", lambda _u: "CALL FOR BIDS " * 40)
    nts_crawler.crawl_nts_nwmarket_asotin()
    assert beats == ["asotin"]
    # Given up on: a later run no longer asks for it, so it cannot crowd out newer ones.
    asked: list[str] = []
    monkeypatch.setattr(safe_http, "safe_get_following", lambda url, **_k: asked.append(url) or down())
    nts_crawler.crawl_nts_nwmarket_asotin()
    assert ad[0] not in asked
