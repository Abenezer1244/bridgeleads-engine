"""Asotin County NTS ingestion adapter: Lewiston Tribune legal notices on nwmarket.com.

WA law (RCW 61.24.040) requires each Notice of Trustee Sale to be published in a legal
newspaper of the county. Asotin's run in the Lewiston Tribune, whose legal notices are
hosted on iPublish MarketPlace (www.nwmarket.com), ONE notice per PDF at
``/marketplace/image/notices/<id>/<id>_pdf.pdf``, each linked from an advert page
``/marketplace/advert/-Notices_<n>``. The feed mixes Idaho and Washington notices from
several counties (probate, bids, hearings, summons) with the occasional trustee sale.

Discovery: the legal-notices category pages, newest first, 25 adverts each, read with
``?page=N`` until a page is older than the window. (The published sitemap answers 404 since
the site's maintenance of 2026-11-16.) robots.txt allows ``/marketplace/category/`` but not
``/marketplace/search/``, which the page's own pager calls; it asks for a 20 s crawl delay,
which the crawler honours on every request.

Completeness (as nts_columbian): every recent advert's PDF is parsed. The listing
snippet is too short to pre-filter safely, so ``is_valid_nts`` + ``is_asotin_property``
are the backstops.

Pure functions, no network; the crawler injects the fetcher.
"""
from __future__ import annotations

import re
from datetime import date
from urllib.parse import urljoin

BASE_URL = "https://www.nwmarket.com"
LISTING_URL = BASE_URL + "/marketplace/category/legal-notices"
CRAWL_DELAY_S = 20.0  # robots.txt Crawl-Delay
# nts_notices.source is varchar(32) and part of the natural key.
SOURCE = "lmtribune_nwmarket"
COUNTY = "asotin"
_HOST = "www.nwmarket.com"

# One advert on a listing page: its post date, then its own "Show More" link. Between them
# there is never another advert's date, so a date is never read against the wrong advert.
_LISTED = re.compile(
    r'<time datetime="(\d{4}-\d{2}-\d{2})[^"]*">(?:(?!<time ).)*?'
    r'href="https://www\.nwmarket\.com(/marketplace/advert/-notices_\d+)"', re.I | re.S)
_PDF_HREF = re.compile(r"""href=["'](/marketplace/image/notices/(\d+)/\2_pdf\.pdf)["']""")
# Where the PROPERTY is, never just where the sale is held or a court sits: the
# statutory "situated in the County of Asotin, State of Washington" and the recording
# reference "records of Asotin County, Washington" (both seen on live 2026 notices).
_ASOTIN_PROPERTY = re.compile(
    r"situated\s+in\s+the\s+County\s+of\s+Asotin\s*,\s*State\s+of\s+Washington"
    r"|records\s+of\s+Asotin\s+County\s*,\s*(?:State\s+of\s+)?Washington",
    re.I,
)


def listed_adverts(listing_html: str) -> list[tuple[str, date]]:
    """``(advert_url, post date)`` for every advert on one listing page, in page order."""
    out = {f"https://{_HOST}{path.lower()}": date.fromisoformat(day)
           for day, path in _LISTED.findall(listing_html)}
    return list(out.items())


def advert_count(listing_html: str) -> int:
    """How many adverts the page shows, read or not."""
    return len(set(re.findall(r'id="advert_(\d+)"', listing_html)))


def has_next_page(listing_html: str) -> bool:
    return 'title="Next Page"' in listing_html


def extract_pdf_url(advert_html: str) -> str | None:
    """The notice PDF linked from an advert page, absolute on our host, or None."""
    m = _PDF_HREF.search(advert_html)
    return urljoin(BASE_URL, m.group(1)) if m else None


def is_asotin_property(notice_text: str) -> bool:
    """True when the notice's real property lies in Asotin County, Washington."""
    return bool(_ASOTIN_PROPERTY.search(notice_text))
