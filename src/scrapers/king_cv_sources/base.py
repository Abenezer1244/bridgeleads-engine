"""The contract every King code-violation source adapter meets, plus shared ArcGIS paging.

An adapter is one jurisdiction's public code-enforcement feed. It:
  * has a stable `key` (enrichment_data.source) and a `jurisdiction` label for the
    customer-facing scope note;
  * implements `fetch(date_from, date_to)` (MM/DD/YYYY, both inclusive) returning
    ScrapedRecord objects with a per-case raw_html_hash of sha256("{key}|{case id}")[:32];
  * retries its own transient failures (settings.MAX_RETRIES, settings.DEFAULT_TIMEOUT)
    and RAISES when a failure survives them, never returning a truncated list;
  * keeps its own structural canary: a sizeable scan that parses to nothing raises.

The connector decides what one source's failure means for the job; an adapter only
reports it by raising.
"""
from __future__ import annotations

import random
import re
import time
from abc import ABC, abstractmethod

import requests

from src.config import settings
from src.scrapers.base_scraper import ProgressCallback, ScrapedRecord
from src.utils.logger import setup_logger
from src.utils.safe_http import safe_get

_logger = setup_logger("scraper.king_cv_sources")

HEADERS = {"User-Agent": "Mozilla/5.0 BridgeLeads/1.0"}

# Backoff seconds per attempt, jittered to desync shared-IP retries (same as SDCI/Tacoma).
_RETRY_BACKOFF = (1, 3, 7)
_RETRY_STATUS = frozenset({429, 500, 502, 503, 504})

# A scan at least this large that parses to zero records is a source-format break, not an
# empty window (the threshold SDCI and Tacoma already use).
CANARY_MIN_ROWS = 100

# Defensive page guard: a service that never returns a short final page cannot loop forever.
MAX_PAGES = 1000

# Cap stored free-ish labels so a runaway source value cannot bloat a row.
LABEL_MAX = 120

_PIN_SEPARATORS = re.compile(r"[\s\-]")


_CELERY_TIME_LIMITS = ("SoftTimeLimitExceeded", "TimeLimitExceeded")


def _chain(exc: BaseException) -> list[BaseException]:
    """Every exception reachable from ``exc`` through __cause__ AND __context__, once each."""
    seen: set[int] = set()
    found: list[BaseException] = []
    stack: list[BaseException] = [exc]
    while stack:
        node = stack.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        found.append(node)
        stack.extend(n for n in (node.__context__, node.__cause__) if n is not None)
    return found


def celery_time_limit(exc: BaseException) -> BaseException | None:
    """The Celery time limit anywhere in ``exc``'s cause/context graph, else None.

    Matched by class name so this package never imports Celery. A time limit is the job's
    deadline, never a source failure, so no retry loop or fallback may absorb it.
    """
    return next((n for n in _chain(exc) if type(n).__name__ in _CELERY_TIME_LIMITS), None)


def raise_if_time_limit(exc: BaseException) -> None:
    """Re-raise the Celery time limit in ``exc``'s chain. Call first in every catch-all.

    Every wrapper that links to the deadline is detached from it first: raising the deadline
    inside the wrapper's handler makes the wrapper its __context__, and a wrapper still
    pointing back at the deadline would close a reference cycle.
    """
    deadline = celery_time_limit(exc)
    if deadline is None:
        return
    if deadline is not exc:
        for node in _chain(exc):
            if node is deadline:
                continue
            if node.__cause__ is deadline:
                node.__cause__ = None
            if node.__context__ is deadline:
                node.__context__ = None
    raise deadline


class DateRangeTooLargeError(RuntimeError):
    """The date range holds more than one run of this source can collect.

    Running again later would fail the same way, so the connector tells the customer to
    use a shorter date range instead.
    """


def normalize_king_pin(raw: object) -> str | None:
    """A King County PIN as the 10-digit string the Assessor uses, else None.

    Dashes and spaces are dropped ("338990-0395" -> "3389900395"). Leading zeros are kept
    because the value is never treated as a number, and nothing is padded or guessed: a
    value that is not exactly 10 digits is not a PIN we can prove.
    """
    if raw is None:
        return None
    pin = _PIN_SEPARATORS.sub("", str(raw))
    return pin if len(pin) == 10 and pin.isdigit() else None


class ArcGISErrorBodyError(RuntimeError):
    """ArcGIS answered HTTP 200 with an ``{"error": ...}`` body or no ``features``.

    Usually a throttle or overload, so it is retried like a 5xx; a persistent bad query
    still fails loud once the retries are spent.
    """


def is_retryable(exc: Exception) -> bool:
    """True for transient failures (timeout, dropped connection, 429/5xx, ArcGIS error
    body); False for SSRF refusals (ValueError) and other 4xx, which a retry cannot fix."""
    if isinstance(exc, ArcGISErrorBodyError):
        return True
    if isinstance(exc, (requests.exceptions.Timeout, requests.exceptions.ConnectionError)):
        return True
    if isinstance(exc, requests.exceptions.HTTPError) and exc.response is not None:
        return exc.response.status_code in _RETRY_STATUS
    return False


def get_json_with_retries(url: str, params: dict, *, what: str, require_features: bool) -> dict:
    """GET one ArcGIS endpoint as JSON with bounded retries; raise when it cannot answer.

    ``require_features`` is True for a layer query (a body without ``features`` is a
    failure, never "0 results") and False for layer metadata.
    """
    last_exc: Exception | None = None
    for attempt in range(1, settings.MAX_RETRIES + 1):
        try:
            # SSRF defense in depth: the fixed HTTPS endpoint is re-validated on every
            # attempt and must be on the scrape allowlist the adapter registered.
            resp = safe_get(url, params=params, headers=HEADERS, timeout=settings.DEFAULT_TIMEOUT,
                            require_allowlisted=True)
            resp.raise_for_status()
            data = resp.json()
            # A query answer's features must be a list of feature objects: "features": null
            # or a non-object entry is a malformed body, never "0 results".
            if (not isinstance(data, dict) or "error" in data
                    or (require_features and not (
                        isinstance(data.get("features"), list)
                        and all(isinstance(f, dict) and isinstance(f.get("attributes"), dict)
                                for f in data["features"])))):
                err = ""
                if isinstance(data, dict) and isinstance(data.get("error"), dict):
                    message = data["error"].get("message")  # server text only, never the object
                    err = message[:160] if isinstance(message, str) else ""
                # P0-04: the body's shape, never the body (it can hold records).
                shape = f"keys {sorted(data)[:10]}" if isinstance(data, dict) else type(data).__name__
                raise ArcGISErrorBodyError(
                    f"{what}: ArcGIS returned an error or malformed body: {err or shape}")
            return data
        except Exception as exc:
            raise_if_time_limit(exc)
            last_exc = exc
            if attempt >= settings.MAX_RETRIES or not is_retryable(exc):
                break
            wait = _RETRY_BACKOFF[min(attempt - 1, len(_RETRY_BACKOFF) - 1)] + random.uniform(0, 0.5)
            _logger.warning("%s failed (attempt %d/%d): %s; retrying in %.1fs",
                            what, attempt, settings.MAX_RETRIES, str(exc)[:120], wait)
            time.sleep(wait)
    raise RuntimeError(
        f"{what} failed after {settings.MAX_RETRIES} attempt(s); aborting this source rather "
        f"than returning a truncated result: {str(last_exc)[:160]}"
    ) from last_exc


def arcgis_query_all(url: str, params: dict, *, page_size: int, what: str,
                     on_page=None, geometry: bool = False) -> list[dict]:
    """Every feature's attributes for one ArcGIS query, paged with resultOffset
    (``geometry``: and its outline, under "geometry").

    ``params`` must carry an ``orderByFields`` that makes the order total, or offset
    paging can skip or repeat rows at page boundaries. Paging continues while the server
    flags ``exceededTransferLimit`` or returns a full page.
    """
    rows: list[dict] = []
    offset = 0
    for page_num in range(MAX_PAGES):
        data = get_json_with_retries(
            url, {**params, "resultRecordCount": page_size, "resultOffset": offset, "f": "json"},
            what=f"{what} page {page_num + 1} (offset {offset})", require_features=True)
        features = data["features"]
        rows.extend({**f["attributes"], "geometry": f.get("geometry")} if geometry else f["attributes"]
                    for f in features)
        if on_page is not None:
            on_page(page_num + 1, len(rows))
        if not features and data.get("exceededTransferLimit"):
            raise RuntimeError(
                f"{what}: ArcGIS returned an empty page at offset {offset} while flagging more "
                f"rows; aborting this source rather than returning a truncated result")
        if not features or (not data.get("exceededTransferLimit") and len(features) < page_size):
            return rows
        # Advance by what the server actually returned: a server that caps a page below
        # page_size while flagging exceededTransferLimit would otherwise skip rows.
        offset += len(features)
    raise RuntimeError(f"{what}: hit the {MAX_PAGES}-page guard without a short final page")


class CodeViolationSource(ABC):
    """One jurisdiction's code-enforcement feed (see the module docstring for the contract)."""

    #: enrichment_data.source for every record this adapter returns.
    key: str
    #: How the jurisdiction reads in "Collected from the code enforcement records of ...".
    jurisdiction: str

    def __init__(self) -> None:
        self.on_progress: ProgressCallback | None = None

    def _progress(self, pages: int, records: int) -> None:
        if self.on_progress is not None:
            self.on_progress(pages, 0, records)

    @abstractmethod
    async def fetch(self, date_from: str, date_to: str) -> list[ScrapedRecord]:
        """Cases opened between date_from and date_to (MM/DD/YYYY, inclusive)."""

    def check_canary(self, fetched: int, parsed: int) -> None:
        """Raise when a sizeable scan parsed to nothing: a field rename or format change."""
        if fetched >= CANARY_MIN_ROWS and parsed == 0:
            raise RuntimeError(
                f"{self.key}: scanned {fetched} rows but none parsed to a case with a date; "
                f"likely a source-format change"
            )
