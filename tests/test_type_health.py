"""What each kind of probe outcome is called, and how it is stored per record type."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
import requests
from playwright.async_api import Error as PlaywrightError
from playwright.async_api import TimeoutError as PlaywrightTimeout
from sqlalchemy.exc import OperationalError

from src.db.models import CountyConnector
from src.db.session import SyncSessionLocal
from src.scrapers.base_scraper import ScrapedRecord
from src.scrapers.registry import UnsupportedCountyError
from src.scrapers.reliability import (
    ScraperBlockedError,
    ScraperExecutionError,
    SourceUnavailableError,
    TransientScrapeError,
)
from src.workers.scheduler_helpers import health
from src.workers.scheduler_helpers import type_health as th
from tests.test_canary_check import _portal, connector  # noqa: F401 -- fixture

# ruff: noqa: F811


def _http(code):
    response = requests.Response()
    response.status_code = code
    return requests.HTTPError(response=response)


@pytest.mark.parametrize(("exc", "state"), [
    (PlaywrightTimeout("Timeout 30000ms exceeded."), th.SOURCE_UNAVAILABLE),
    (requests.ConnectionError("reset"), th.SOURCE_UNAVAILABLE),
    (_http(503), th.SOURCE_UNAVAILABLE),
    (PlaywrightError("net::ERR_CONNECTION_RESET"), th.SOURCE_UNAVAILABLE),
    (TransientScrapeError("x", "p", "never rendered"), th.SOURCE_UNAVAILABLE),
    (SourceUnavailableError("clark", "nts", "on hold"), th.SOURCE_UNAVAILABLE),
    # A block is retried like a hiccup but is not one.
    (ScraperBlockedError("spokane", "EagleWeb", "check"), th.ACCESS_BLOCKED),
    (_http(403), th.ACCESS_BLOCKED), (_http(429), th.ACCESS_BLOCKED), (_http(401), th.ACCESS_BLOCKED),
    (RuntimeError("results table missing"), th.PARSER_FAILURE),
    (ScraperExecutionError("x", "p", "layout changed"), th.PARSER_FAILURE),
    (ValueError("no header"), th.PARSER_FAILURE), (_http(404), th.PARSER_FAILURE),
    (PlaywrightError("Page crashed"), th.WORKER_FAILURE),
    (OperationalError("SELECT 1", {}, Exception("gone")), th.WORKER_FAILURE),
    (UnsupportedCountyError("x"), th.WORKER_FAILURE),
    (ScraperExecutionError("cowlitz", "nts", "review", health_state=th.DATA_QUALITY_FAILURE),
     th.DATA_QUALITY_FAILURE),
])
def test_each_failure_has_its_own_name(exc, state):
    assert th.classify_failure(exc) == state


def test_records_are_healthy_only_when_usable_and_whole():
    named = health._Found([ScrapedRecord(party_name="EXAMPLE PERSON")])
    assert th.judge_records(named)[0] == th.HEALTHY
    named.warnings = ["one source failed"]
    assert th.judge_records(named)[0] == th.DEGRADED
    assert th.judge_records([ScrapedRecord()])[0] == th.DATA_QUALITY_FAILURE


def test_an_entry_remembers_the_last_success_and_when_failing_began():
    t0 = datetime(2026, 12, 1, tzinfo=UTC)
    good = th.next_entry(None, th.HEALTHY, "", 3, t0)
    first = th.next_entry(good, th.PARSER_FAILURE, "d", None, t0 + timedelta(hours=1))
    second = th.next_entry(first, th.ACCESS_BLOCKED, "d", None, t0 + timedelta(hours=2))
    assert second["last_success_at"] == t0.isoformat()
    assert second["failing_since"] == first["checked_at"]
    zero = th.next_entry(second, th.VERIFIED_ZERO, "", 0, t0 + timedelta(hours=3))
    assert zero["failing_since"] is None and zero["last_success_at"] == zero["checked_at"]


def test_an_old_verdict_says_nothing_about_today():
    now = datetime(2026, 12, 26, tzinfo=UTC)
    entry = th.next_entry(None, th.HEALTHY, "", 3, now - timedelta(hours=71))
    assert th.current_state(entry, now) == th.HEALTHY
    assert th.current_state(entry, now + timedelta(hours=2)) == th.UNKNOWN
    assert th.current_state({}, now) == th.current_state(None, now) == th.UNKNOWN


def _stored(c):
    with SyncSessionLocal() as s:
        return s.get(CountyConnector, c.id).type_health


def _tick(c, record_type):
    verdict: dict = {}
    health._probe_unit(c, record_type, [], verdict)
    c.last_checked = datetime.now(UTC)
    assert health._record_unit(c, record_type, verdict)


def test_one_types_verdict_never_touches_a_siblings(connector, monkeypatch):
    c = connector(["probate", "pre_foreclosure"])
    _portal(monkeypatch, now=lambda rt: [ScrapedRecord(party_name="EXAMPLE")] if rt == "probate"
            else ScraperBlockedError("x", "p", "check"), history=[])
    _tick(c, "probate")
    _tick(c, "pre_foreclosure")
    stored = _stored(c)
    assert (stored["probate"]["state"], stored["probate"]["records"]) == (th.HEALTHY, 1)
    assert stored["pre_foreclosure"]["state"] == th.ACCESS_BLOCKED
    assert stored["pre_foreclosure"]["records"] is None  # a failure is never a count


@pytest.mark.parametrize(("history", "state"), [
    ([ScrapedRecord(party_name="EXAMPLE")], th.HEALTHY), ([], th.DATA_QUALITY_FAILURE),
    ([ScrapedRecord()], th.DATA_QUALITY_FAILURE),  # older records, none of them usable
    (RuntimeError("x"), th.DEGRADED),
])
def test_an_empty_week_is_judged_on_its_own_evidence(connector, monkeypatch, history, state):
    c = connector()  # the connector says healthy throughout
    _portal(monkeypatch, now=[], history=history)
    _tick(c, "probate")
    assert _stored(c)["probate"]["state"] == state


def test_an_empty_auction_list_from_a_fresh_cache_is_a_verified_zero(connector, monkeypatch):
    c = connector(["trustee_sale"])
    _portal(monkeypatch, now=[], history=[])
    _tick(c, "trustee_sale")
    assert _stored(c)["trustee_sale"]["state"] == th.VERIFIED_ZERO


def test_the_stored_detail_never_carries_the_scrapers_text(connector, monkeypatch):
    _portal(monkeypatch, now=RuntimeError("owner EXAMPLE PERSON"), history=[])
    c = connector()
    _tick(c, "probate")
    assert "EXAMPLE" not in _stored(c)["probate"]["detail"]


def test_an_empty_week_with_a_failed_part_is_never_good(connector, monkeypatch):
    c = connector()
    partial = health._Found([])
    partial.warnings = ["one city did not answer"]
    _portal(monkeypatch, now=partial, history=[ScrapedRecord(party_name="EXAMPLE")])
    _tick(c, "probate")
    assert _stored(c)["probate"]["state"] == th.DEGRADED
    assert _stored(c)["probate"]["last_success_at"] is None


def test_a_stated_failure_stores_fixed_words(connector, monkeypatch):
    c = connector()
    _portal(monkeypatch, history=[], now=ScraperExecutionError(
        "x", "p", "owner EXAMPLE PERSON", health_state=th.DATA_QUALITY_FAILURE))
    _tick(c, "probate")
    assert _stored(c)["probate"]["detail"] == th.STATED_DETAIL[th.DATA_QUALITY_FAILURE]


def test_the_matrix_refuses_a_county_it_does_not_know(connector, capsys):
    from scripts.county_health import main

    c = connector()
    assert main(["spoknae"]) == 2 and "spoknae" in capsys.readouterr().out
    assert main([c.county.lower()]) == 1  # known, never probed: not proven good
