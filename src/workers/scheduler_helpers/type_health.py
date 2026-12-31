"""What the canary last saw for each (connector, record type), in words that say what to do.

``health_status`` stays the one flag that decides what customers are offered; this is the
operator's view beside it (migration 208, scripts/county_health.py).
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta

HEALTHY = "healthy"                            # records extracted
VERIFIED_ZERO = "verified_zero"                # the source proved it has none right now
DEGRADED = "degraded"                          # answered, but not proven whole
SOURCE_UNAVAILABLE = "source_unavailable"      # portal down, timing out, or not publishing
ACCESS_BLOCKED = "access_blocked"              # refused: bot check, 401/403/429
PARSER_FAILURE = "parser_failure"              # it answered and we could not read it
WORKER_FAILURE = "worker_failure"              # our side: browser, database, no scraper
DATA_QUALITY_FAILURE = "data_quality_failure"  # records came back unusable or unreviewed
UNKNOWN = "unknown"                            # never probed, or not recently

# What a scraper's own stated state means. Fixed words, never the exception's text: that can
# carry a name off the page, and this is stored.
STATED_DETAIL = {
    SOURCE_UNAVAILABLE: "the notice cache has not been refreshed by a complete crawl lately",
    DATA_QUALITY_FAILURE: "recorded notices are waiting for operator review or a parcel match",
}

GOOD = frozenset({HEALTHY, VERIFIED_ZERO})
# About 70 pairs, at least 2 of the longest unchecked an hour: a pair normally comes round
# within two days. After three, the last verdict says nothing about today.
STALE_AFTER = timedelta(hours=72)


def classify_failure(exc: BaseException) -> str:
    """The state an exception from a probe means. Most specific class first."""
    import requests
    from playwright.async_api import Error as PlaywrightError
    from playwright.async_api import TimeoutError as PlaywrightTimeout
    from redis.exceptions import RedisError
    from sqlalchemy.exc import SQLAlchemyError

    from src.scrapers.registry import UnsupportedCountyError
    from src.scrapers.reliability import (
        ScraperBlockedError,
        SourceUnavailableError,
        TransientScrapeError,
    )

    # A scraper that knows better says so (trustee_sale: a stale or unreviewed cache).
    stated = getattr(exc, "health_state", None)
    if stated:
        return stated
    if isinstance(exc, (UnsupportedCountyError, SQLAlchemyError, RedisError, MemoryError)):
        return WORKER_FAILURE
    if isinstance(exc, ScraperBlockedError):
        return ACCESS_BLOCKED
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        code = exc.response.status_code
        return (ACCESS_BLOCKED if code in (401, 403, 429)
                else SOURCE_UNAVAILABLE if code >= 500 else PARSER_FAILURE)
    if isinstance(exc, (SourceUnavailableError, TransientScrapeError, PlaywrightTimeout,
                        requests.RequestException, TimeoutError, ConnectionError)):
        return SOURCE_UNAVAILABLE
    if isinstance(exc, PlaywrightError):
        text = str(exc).lower()
        if "net::err" in text:
            return SOURCE_UNAVAILABLE
        if any(m in text for m in ("crashed", "closed", "executable", "launch")):
            return WORKER_FAILURE
    return PARSER_FAILURE


def judge_records(records) -> tuple[str, str]:
    """(state, detail) for a probe that returned records."""
    if not any(getattr(r, "party_name", None) or getattr(r, "parcel_id", None)
               or getattr(r, "property_address", None) for r in records):
        return DATA_QUALITY_FAILURE, "no record names an owner, a parcel or an address"
    if getattr(records, "warnings", None):
        return DEGRADED, "the scraper reported a partial result"
    return HEALTHY, ""


def next_entry(previous: dict | None, state: str, detail: str, records: int | None,
               now: datetime) -> dict:
    """The stored entry after this verdict: a good one moves last_success_at and ends the
    failing stretch; any other keeps when the stretch began."""
    prev = previous or {}
    stamp = now.isoformat()
    good = state in GOOD
    return {
        "state": state, "detail": detail[:300], "records": records, "checked_at": stamp,
        "last_success_at": stamp if good else prev.get("last_success_at"),
        "failing_since": None if good else prev.get("failing_since") or stamp,
    }


def current_state(entry: dict | None, now: datetime | None = None) -> str:
    """The entry's state today: UNKNOWN when it was never probed or not recently."""
    try:
        checked = datetime.fromisoformat((entry or {})["checked_at"])
        state = entry["state"]
    except (KeyError, TypeError, ValueError):
        return UNKNOWN
    return state if (now or datetime.now(UTC)) - checked <= STALE_AFTER else UNKNOWN
