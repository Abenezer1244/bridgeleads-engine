"""King County's current property-tax foreclosure action: which parcels, and the sale date.

The Treasurer files a Certificate of Delinquency in Superior Court each year and publishes
it as a PDF on the county's foreclosure page. Its Exhibit A lists every parcel in the action.
That filing is the only thing here that makes a parcel "in foreclosure": three unpaid years
on their own do not.

Only the account numbers, the redemption deadline and the sale date are read. The exhibit
also prints owner names and addresses; they are never extracted (data minimization, and the
owner comes from the parcel record).
"""
from __future__ import annotations

import html
import re
from dataclasses import dataclass, field
from datetime import date, datetime
from urllib.parse import urlparse

from src.api.middleware.security import add_scrape_domain
from src.config import settings
from src.scrapers.sources.nts_pdf import extract_pdf_text
from src.utils.logger import setup_logger
from src.utils.safe_http import safe_get

_logger = setup_logger("scraper.king_tax_foreclosure")

_BASE = ("https://kingcounty.gov/en/dept/executive-services/buildings-property/"
         "treasury-operations/tax-foreclosures")
PROCESS_URL = f"{_BASE}/process-resources"
_CDN_HOST = "cdn.kingcounty.gov"
add_scrape_domain("kingcounty.gov")
add_scrape_domain(_CDN_HOST)

_HEADERS = {"User-Agent": "Mozilla/5.0 BridgeLeads/1.0"}
# The 2026 exhibit is 51 pages; a filing past this is refused, never silently cut short.
_MAX_PAGES = 400
_MAX_BYTES = 30 * 1024 * 1024

_LINK_RE = re.compile(r'href="(https://cdn\.kingcounty\.gov/[^"]*/foreclosure/[^"]*cod\.pdf[^"]*)"', re.I)
_ACCOUNT_RE = re.compile(r"(?m)^\s*(\d{6})-(\d{4})-(\d{2})\s*$")
_BLOCK_RE = re.compile(r"Tax,\s*Interest,\s*Penalties", re.I)
_REDEEM_RE = re.compile(r"on or before\s+([A-Z][a-z]+ \d{1,2}, \d{4})")
_SALE_RE = re.compile(
    r"([A-Z][a-z]+ \d{1,2}, \d{4})\s*:\s*Sale date for the (\d{4}) foreclosure cycle", re.I)
_YEAR_IN_LINK = re.compile(r"/(\d{4})-action/")


class ForeclosureListError(RuntimeError):
    """The filing could not be read whole, so no parcel may be called in or out of it."""


@dataclass(frozen=True)
class ForeclosureAction:
    parcels: frozenset[str] = field(default_factory=frozenset)  # 10-digit PINs
    cycle: int | None = None
    redeem_by: date | None = None
    sale_date: date | None = None
    source_url: str | None = None


def _day(text: str) -> date | None:
    try:
        return datetime.strptime(text.strip(), "%B %d, %Y").date()
    except ValueError:
        return None


def _plain(page: str) -> str:
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", page)))


def certificate_link(page: str) -> tuple[str, int | None]:
    """The certificate PDF's address and its cycle year, from the county's own page."""
    links = [html.unescape(m) for m in _LINK_RE.findall(page)]
    if not links:
        raise ForeclosureListError("the county page links no Certificate of Delinquency")
    url = links[0]
    if urlparse(url).hostname != _CDN_HOST:
        raise ForeclosureListError("the certificate link leaves the county's own host")
    year = _YEAR_IN_LINK.search(url)
    return url, int(year.group(1)) if year else None


def sale_date_for(page: str, cycle: int | None) -> date | None:
    """The sale date the county states for this cycle; None when it names another cycle."""
    for day, year in _SALE_RE.findall(_plain(page)):
        if cycle is not None and int(year) == cycle:
            return _day(day)
    return None


def parse_exhibit(text: str) -> tuple[frozenset[str], date | None]:
    """The parcels in Exhibit A and the redemption deadline.

    The exhibit prints one account line and one totals line per parcel. When the two counts
    drift apart the text was not read whole, and a parcel missing from the list would be
    called "not in foreclosure": refuse instead."""
    accounts = _ACCOUNT_RE.findall(text)
    parcels = frozenset(major + minor for major, minor, _check in accounts)
    blocks = len(_BLOCK_RE.findall(text))
    if not parcels or abs(len(accounts) - blocks) > max(2, blocks // 50):
        raise ForeclosureListError(
            f"exhibit not read whole: {len(accounts)} accounts, {blocks} totals")
    redeem = _REDEEM_RE.search(re.sub(r"\s+", " ", text))
    return parcels, _day(redeem.group(1)) if redeem else None


def _get(url: str, deadline: float | None):
    resp = safe_get(url, headers=_HEADERS, timeout=settings.DEFAULT_TIMEOUT, deadline=deadline)
    resp.raise_for_status()
    return resp


def fetch_action(*, deadline: float | None = None) -> ForeclosureAction:
    """The current action, read whole, or ForeclosureListError / a requests error."""
    process = _get(PROCESS_URL, deadline).text
    url, cycle = certificate_link(process)
    body = _get(url, deadline).content
    if not body.startswith(b"%PDF") or len(body) > _MAX_BYTES:
        raise ForeclosureListError("the certificate is not a readable PDF")
    text = extract_pdf_text(body, max_pages=_MAX_PAGES + 1)
    parcels, redeem_by = parse_exhibit(text)
    sale = sale_date_for(_get(_BASE, deadline).text, cycle)
    _logger.info("King tax foreclosure %s: %d parcels, sale date %s", cycle, len(parcels), sale)
    return ForeclosureAction(parcels, cycle, redeem_by, sale, url)
