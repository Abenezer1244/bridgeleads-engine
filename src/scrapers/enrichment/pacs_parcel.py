"""Owner mailing addresses from Tyler/Harris PACS PropertyAccess portals, BY PARCEL.

WHY THIS EXISTS
---------------
Every lead in a county without its own mailing source is enriched through the WA
statewide parcel layer, which is situs-only and answers ``mailing_address=None`` by
design (county_gis.py). Measured 2026-10-02 on done jobs: Benton probate 0/7,
Chelan 0/2, Okanogan 0/13, Clark 0/1,634 (Clark has its own module, clark_pic).
Eight WA counties publish the owner mailing address per parcel on a PACS portal
with no login: Benton, Clallam, Jefferson, Grant, Whatcom, Island, Chelan and Asotin. The
same ASP.NET form serves all of them (``propertySearchOptions$geoid``, verified on
each portal 2026-10-02; Island was offline for maintenance that day).

IDENTITY (Codex P1)
-------------------
``prop_id`` is the portal's own integer key, not our parcel, so a parcel is only
trusted when the chain closes on it twice: the results grid must hold EXACTLY ONE
row whose "Parcel # / Geo ID" cell is our parcel, and that row's detail page must
echo the same parcel in its identity cell. Any other page is ``parcel_mismatch``,
never an address. The owner-NAME search in pacs.py is not reused here: a name is
weak evidence and that path never carried a parcel at all.

Benton probate parcel ``131073011125003`` (admin job bc8d507c, BridgeLeads
mailing NULL) resolves through this chain to one record whose detail page shows
a "Mailing Address:" cell; the county publishes it, BridgeLeads did not read it.

OUTCOMES
--------
``found`` is the only outcome that carries an address. ``none`` (the owner block
prints no address), ``parcel_not_found`` and ``parcel_mismatch`` are settled
answers about the parcel. ``ambiguous`` (several grid rows, or co-owner cells that
disagree), ``unparsed``, ``request_failed`` and ``source_unavailable`` mean we do
not know and stay retryable; none of them is ever recorded as "no mailing".

PACING
------
One stream fleet-wide per county (SourceAdmission lease), every request paced,
a 403/429 stops the pass and opens the shared source_health cooldown for that
county. Two requests per parcel (search POST, detail GET) plus one form GET per
pass for the ASP.NET tokens.

LICENSING
---------
Portals whose pages carry the RCW 42.56.070 no-commercial-lists clause (Chelan,
Grant, Island, Whatcom) answer to the same kill switch as every other restricted
source, ``COUNTY_GIS_RESTRICTED_MAILING_ENABLED``. The product owner cleared them
on 2026-10-02. Only the mailing address is read; owner names are never stored or
logged.
"""
from __future__ import annotations

import random
import re
import time
from contextlib import contextmanager
from dataclasses import dataclass

import requests
from bs4 import BeautifulSoup

from src.config import settings
from src.scrapers.enrichment.pacs import (
    _HEADERS,
    compose_pacs_mailing,
    normalize_pacs_parcel,
    ownership_year,
    pacs_detail_url,
    pacs_owner_names,
    parse_pacs_detail_html,
    post_search,
    search_type_field,
)
from src.scrapers.enrichment.snohomish_assessor_roll import (
    AMBIGUOUS,
    FOUND,
    SOURCE_UNAVAILABLE,
    MailingAnswer,
)
from src.utils.logger import setup_logger
from src.utils.pinned_http import pinned_session

_logger = setup_logger("enrichment.pacs_parcel")

NONE = "none"
PARCEL_NOT_FOUND = "parcel_not_found"
PARCEL_MISMATCH = "parcel_mismatch"
UNPARSED = "unparsed"
REQUEST_FAILED = "request_failed"
SETTLED = frozenset({FOUND, NONE, PARCEL_NOT_FOUND, PARCEL_MISMATCH})


@dataclass(frozen=True)
class PacsSite:
    county: str
    search_url: str  # the PropertySearch.aspx page, with its cid
    license_restricted: bool
    # A county whose leads carry a SHORTER id than its Geo ID: the land record is the
    # short id plus this suffix. Empty for every county without that evidence.
    land_suffix: str = ""
    short_id_len: int = 0
    # Parcel ids start with a letter and the portal finds only the dashed spelling (Island,
    # live 2026-12-29). Every other county keeps deferring a lettered id.
    lettered: bool = False

    @property
    def source_key(self) -> str:
        """Health / admission / provenance slug: one per county, so a block on one
        portal never cools the others."""
        return f"pacs_{self.county}"

    def land_id(self, query: str) -> str | None:
        """The Geo ID a short caller id names (zeros kept), or None when it is not one.

        Width is read off the caller's own spelling, never the zero-stripped key, so a
        shorter id is never padded into an eligible one (Codex).
        """
        if self.land_suffix and re.fullmatch(rf"[0-9]{{{self.short_id_len}}}", query or ""):
            return query + self.land_suffix
        return None


# origin + cid are per county on purpose (Codex): the vendor is shared, the
# deployment is not. Verified 2026-10-02 by loading each search form.
PACS_SITES: dict[str, PacsSite] = {
    "benton": PacsSite("benton", "https://propertysearch.co.benton.wa.us/propertyaccess/PropertySearch.aspx?cid=0", False),
    # Clallam leads carry the statewide layer's 12-digit id; the portal prints 16 digits.
    # The county's own parcel layer maps each 12-digit GEO_12 to ONE PROP_ID, and that is
    # the portal's id + "0000" row in 33 of 33 parcels checked live 2026-10-31. A base
    # can also hold other suffixes ("1000", "2001"), which stay ambiguous.
    "clallam": PacsSite("clallam", "https://websrv22.clallam.net/propertyaccess/PropertySearch.aspx?cid=0", False,
                        land_suffix="0000", short_id_len=12),
    "jefferson": PacsSite("jefferson", "https://trueweb.jeffcowa.us/propertyaccess/PropertySearch.aspx?cid=0", False),
    "grant": PacsSite("grant", "https://propertysearch.grantcountywa.gov/propertyaccess/PropertySearch.aspx?cid=10", True),
    "whatcom": PacsSite("whatcom", "https://property.whatcomcounty.us/propertyaccess/PropertySearch.aspx?cid=0", True),
    "island": PacsSite("island", "https://assessor.islandcountywa.gov/propertyaccess/PropertySearch.aspx?cid=0", True,
                       lettered=True),
    "chelan": PacsSite("chelan", "https://pacs.co.chelan.wa.us/PropertyAccess/PropertySearch.aspx?cid=91", True),
    # Vendor-hosted (cid=10); Geo IDs are 17 digits. No RCW 42.56.070 clause on the page (2026-11-12).
    "asotin": PacsSite("asotin", "https://propertysearch.trueautomation.com/PropertyAccess/PropertySearch.aspx?cid=10", False),
    # Harris PACS 9.0; Geo IDs are 13 digits (= statewide ORIG_PARCEL_ID). Its detail page
    # needs a year (pacs.ownership_year). Disclaimer cites RCW 42.56 authorization only,
    # no 42.56.070 commercial clause (read 2026-11-14).
    "columbia": PacsSite("columbia", "https://propertysearch.co.columbia.wa.us/PropertyAccess/PropertySearch.aspx?cid=0", False),
}

_PACE_S = 3.0
_JITTER_S = 1.0
_TIMEOUT_S = 25
_RETRY_BACKOFF_S = 8.0
# One call's wall-clock budget; parcels past it defer to mailing recovery.
# ponytail: fixed budget per call, pass one in from the caller if a job needs more.
CALL_BUDGET_S = 120.0  # the recovery tick shares 480 s across every county
# The budget is checked before each parcel, so a call can overrun it by at most one
# parcel's worst case (two requests that each time out once): bounded, accepted.
_LEASE_WAIT_S = 10.0


def _reserve_s() -> float:
    """Seconds to keep in hand before starting another parcel: two paced requests
    that each run to their timeout once. Read at call time, not import time, so
    the pacing knobs stay honest when they change. The first parcel is always
    attempted; without that a budget shorter than one reservation did nothing."""
    return 2 * (_PACE_S + _JITTER_S + _TIMEOUT_S)
_UNPARSED_STREAK_LIMIT = 3
_BLOCK_STATUSES = (403, 429)
# Benton heads the column "Parcel # / Geo ID"; Clallam and Island head it "Geographic ID"
# (live 2026-10-31), which `geo\s*id` alone never matched.
_GEO_HEADER_RE = re.compile(r"geo(?:graphic)?\s*id|parcel", re.I)


def _http_get(session: requests.Session, url: str) -> requests.Response:
    return session.get(url, timeout=_TIMEOUT_S, allow_redirects=False)


def _http_post(session: requests.Session, url: str, data: dict) -> requests.Response:
    """The search postback, its one same-origin redirect followed (pacs.post_search)."""
    return post_search(session, url, data, _TIMEOUT_S)


def _form_tokens(html: str) -> dict[str, str] | None:
    """The ASP.NET hidden fields a postback must echo. None when this is not the form."""
    soup = BeautifulSoup(html, "html.parser")
    fields = {i.get("name"): i.get("value", "") for i in soup.find_all("input") if i.get("name")}
    if "propertySearchOptions$geoid" not in fields or "__VIEWSTATE" not in fields:
        return None
    return {k: v for k, v in fields.items() if k.startswith("__")}


_PAGE_HEADING_RE = re.compile(r"(\d+)\s*-\s*(\d+)\s+of\s+(\d+)")


def _grid_is_complete(soup: BeautifulSoup, data_rows: int) -> bool | None:
    """True when this page IS the whole result set, False when there is more, None
    when the page does not say. The heading reads "1 - 1 of 1"; a longer set prints
    page links in the paging cell (live 2026-10-31: "1 - 25 of 12772")."""
    heading = soup.find(id=re.compile(r"pageHeading"))
    m = _PAGE_HEADING_RE.search(heading.get_text(" ")) if heading else None
    if m is None:
        return None
    first, last, total = (int(g) for g in m.groups())
    paging = soup.find("td", class_="paging")
    if (paging is not None and paging.find("a")) or total > last:
        return False
    return first == 1 and last == total == data_rows


def parse_results(html: str, parcel_key: str, land_id: str | None = None
                  ) -> tuple[str, str | None, str | None]:
    """(outcome, prop_id, matched_key) for a search-results page, judged against
    ``parcel_key``; ``matched_key`` is the key the detail page must then name.

    The grid is matched on its Geo ID column, never on position: exactly one row
    whose cell normalises to our parcel is required. A page with rows for OTHER
    parcels only (the portal's prefix search) is ``parcel_not_found``; several
    rows for ours is ``ambiguous``.

    Two pages are NOT a settled "not found" (Codex): a row whose Geo ID only EXTENDS
    ours (Clallam prints 16 digits, `0630115504300000`, where another source has the
    12-digit `063011550430`) is ``ambiguous``: charged and capped, never re-fetched
    for free; and a row whose Geo ID cell cannot be read at all (``unparsed``).

    ``land_id`` (PacsSite.land_id, zeros kept) is the one extension a site has proven
    equal to the short id. Its row is ours only when it is the ONLY row extending our
    id and the page is the whole result set; otherwise ``ambiguous``, or ``unparsed``
    when the page does not say whether it is complete (Codex).
    """
    soup = BeautifulSoup(html, "html.parser")
    table = soup.find("table", id=re.compile(r"resultsTable"))
    if table is None:
        if "None found" in soup.get_text(" "):
            return PARCEL_NOT_FOUND, None, None
        return UNPARSED, None, None
    heads = [th.get_text(" ", strip=True) for th in table.find_all("th")]
    geo_col = next((i for i, h in enumerate(heads) if _GEO_HEADER_RE.search(h)), None)
    if geo_col is None:
        return UNPARSED, None, None
    exact: list[str | None] = []
    land: list[str | None] = []
    extends_ours = unreadable = False
    data_rows = 0
    for tr in table.find_all("tr"):
        tds = tr.find_all("td")
        if len(tds) <= geo_col:
            # A header row has no <td>; the paging footer ("Page: 1") is one spanning cell.
            # Anything else this short is a data row we could not read the identity of,
            # which must not let the page read as a settled "not found" (Codex).
            unreadable = unreadable or len(tds) > 1
            continue
        data_rows += 1
        text = tds[geo_col].get_text(" ", strip=True)
        cell = normalize_pacs_parcel(text)
        if cell is None:
            unreadable = True
            continue
        if cell == parcel_key:
            hits = exact
        elif land_id is not None and query_digits(text) == land_id:
            hits = land     # compared zeros kept: stripping must not make a match
        else:
            extends_ours = extends_ours or cell.startswith(parcel_key)
            continue
        link = tr.find("a", href=re.compile(r"prop_id=\d+", re.I))
        m = re.search(r"prop_id=(\d{1,12})", link["href"], re.I) if link else None
        hits.append(m.group(1) if m else None)
    if not exact and not land:
        if unreadable:
            return UNPARSED, None, None
        if extends_ours:
            return AMBIGUOUS, None, None
        return PARCEL_NOT_FOUND, None, None
    if len(exact) + len(land) > 1:
        return AMBIGUOUS, None, None
    if land:
        if unreadable:
            return UNPARSED, None, None
        if extends_ours:
            return AMBIGUOUS, None, None
        complete = _grid_is_complete(soup, data_rows)
        if complete is None:
            return UNPARSED, None, None
        if not complete:
            return AMBIGUOUS, None, None
    prop_id = (exact or land)[0]
    if not prop_id:
        return UNPARSED, None, None
    return FOUND, prop_id, parcel_key if exact else normalize_pacs_parcel(land_id)


def parse_accounts(html: str, parcel_key: str) -> list[str] | None:
    """The property ids of a parcel the county lists under SEVERAL accounts, or None.

    Only a page that says it is the whole result set, every row of which is readable,
    with two or more rows naming exactly our parcel (no row merely extending it) and a
    distinct property id on each. Anything else stays ``ambiguous``.
    """
    soup = BeautifulSoup(html, "html.parser")
    table = soup.find("table", id=re.compile(r"resultsTable"))
    if table is None:
        return None
    heads = [th.get_text(" ", strip=True) for th in table.find_all("th")]
    geo_col = next((i for i, h in enumerate(heads) if _GEO_HEADER_RE.search(h)), None)
    if geo_col is None:
        return None
    ids: list[str] = []
    data_rows = 0
    for tr in table.find_all("tr"):
        tds = tr.find_all("td")
        if len(tds) <= geo_col:
            if len(tds) > 1:
                return None  # a short data row we cannot read
            continue
        data_rows += 1
        if normalize_pacs_parcel(tds[geo_col].get_text(" ", strip=True)) != parcel_key:
            return None  # another parcel, or one extending ours, on the page
        link = tr.find("a", href=re.compile(r"prop_id=\d+", re.I))
        m = re.search(r"prop_id=(\d{1,12})", link["href"], re.I) if link else None
        if not m:
            return None
        ids.append(m.group(1))
    if (not 2 <= len(ids) <= _MAX_ACCOUNTS or len(set(ids)) != len(ids)
            or not _grid_is_complete(soup, data_rows)):
        return None
    return ids


# A parcel costs one search plus one page per account. Capping the accounts bounds how
# far one parcel can run past a pass's budget (the reserve assumes two requests); a
# parcel listed under more than this stays ambiguous. Columbia has a parcel under 5
# accounts (2010380021261, live 2026-11-17).
_MAX_ACCOUNTS = 8


def parse_detail(html: str, parcel_key: str) -> MailingAnswer:
    """One Property.aspx page -> its answer about ``parcel_key`` (already normalised)."""
    page = parse_pacs_detail_html(html)
    if not page["geo_ids"]:
        return MailingAnswer(UNPARSED)
    if len(page["geo_ids"]) != 1 or normalize_pacs_parcel(page["geo_ids"][0]) != parcel_key:
        # Never take an address off a page that does not name exactly this parcel.
        return MailingAnswer(PARCEL_MISMATCH)
    blocks = page["mailing"]
    if not blocks:
        return MailingAnswer(UNPARSED)
    if all(not lines for lines in blocks):
        return MailingAnswer(NONE)
    if any(not lines for lines in blocks):
        # One owner prints an address and a co-owner prints none: the page does not
        # say whose address the parcel's mail goes to. Ambiguous, never found (Codex).
        return MailingAnswer(AMBIGUOUS)
    composed = {compose_pacs_mailing(lines) for lines in blocks}
    if None in composed:
        return MailingAnswer(UNPARSED)
    if len(composed) != 1:
        return MailingAnswer(AMBIGUOUS)  # co-owners with different addresses
    return MailingAnswer(FOUND, mailing_address=composed.pop(), role="owner",
                         owner_name=pacs_owner_names(html))


def _request(do, still_held) -> tuple[requests.Response | None, str | None]:
    """One request with one retry on timeout/connection/5xx. (response, block_reason).

    A 403/429 is the county refusing us: the pass stops and the source cools down.
    A request that failed twice is REQUEST_FAILED at the caller: it cost the county
    a request, so it spends a recovery attempt rather than rotating for free.
    """
    for attempt in (1, 2):
        if attempt == 2:
            time.sleep(_RETRY_BACKOFF_S + random.uniform(0, _JITTER_S))  # noqa: S311
            if not still_held():
                return None, None
        try:
            resp = do()
        except (requests.Timeout, requests.ConnectionError) as exc:
            if attempt == 1:
                continue
            _logger.warning("pacs_parcel request %s", type(exc).__name__)
            return None, None
        if resp.status_code in _BLOCK_STATUSES:
            return None, f"HTTP {resp.status_code}"
        if resp.status_code >= 500 and attempt == 1:
            continue
        if resp.status_code != 200:
            _logger.warning("pacs_parcel HTTP %d", resp.status_code)
            return None, None
        return resp, None
    return None, None


def query_digits(value: object) -> str:
    """What is SENT to the portal: the caller's parcel with separators removed and
    leading zeros KEPT. The county's search may be fixed-width (Clallam's Geo IDs
    start with 0); only the comparison key strips zeros (Codex P2). A trailing "-OUT"
    (see pacs.normalize_pacs_parcel) is not part of the searched id."""
    return re.sub(r"[\s.\-]", "", re.sub(r"-OUT$", "", str(value or "").strip(), flags=re.I))


def _resolve_one(session, site: PacsSite, tokens: dict, parcel_key: str, still_held,
                 query: str | None = None, mode: dict | None = None, land_id: str | None = None,
                 parse=None, make=MailingAnswer, year: str | None = None,
                 combine=None, deadline: float | None = None) -> tuple:
    """Search POST, then detail GET, for one parcel. (answer, block_reason).
    `mode` is the form's search-mode field (pacs.search_type_field); `land_id` is
    PacsSite.land_id for this parcel's callers, or None. `parse(html, key)` reads the
    detail page (default: the mailing answer); `make(outcome)` builds every other
    answer, so the tax pass shares this exact identity chain. `year` (pacs.ownership_year)
    is named on both requests, so search and detail read the same roll."""
    parse = parse or parse_detail
    data = {**tokens, **(mode or {}), "propertySearchOptions$geoid": query or parcel_key,
            "propertySearchOptions$search": "Search",
            **({"propertySearchOptions$taxyear": year} if year else {})}
    resp, blocked = _request(lambda: _http_post(session, site.search_url, data), still_held)
    if blocked or resp is None:
        return make(REQUEST_FAILED), blocked
    outcome, prop_id, matched_key = parse_results(resp.text, parcel_key, land_id)
    accounts = (parse_accounts(resp.text, parcel_key)
                if outcome == AMBIGUOUS and combine is not None else None)
    if accounts:
        # One parcel under several accounts: read every account's page and let
        # `combine` judge the parcel (tax pass only). Each page must name our parcel
        # AND the account asked for, so one page served twice is never counted twice
        # (Codex). Any failure, block or lost lease is the whole parcel's answer:
        # a partial set of accounts is never combined.
        answers = []
        for account in accounts:
            # The pass's budget holds between accounts too: a parcel cut short is
            # deferred whole, so the batch's answers commit before the time limit (Codex).
            if deadline is not None and time.monotonic() > deadline:
                return make(SOURCE_UNAVAILABLE), None
            time.sleep(_PACE_S + random.uniform(0, _JITTER_S))  # noqa: S311
            if not still_held():
                return make(SOURCE_UNAVAILABLE), None
            url = pacs_detail_url(site.search_url, account, year)
            page, blocked = _request(lambda u=url: _http_get(session, u), still_held)
            if blocked or page is None:
                return make(REQUEST_FAILED), blocked
            if parse_pacs_detail_html(page.text)["prop_ids"] != [account]:
                return make(PARCEL_MISMATCH), None
            answers.append(parse(page.text, parcel_key))
        return combine(answers), None
    if outcome != FOUND:
        return make(outcome), None
    time.sleep(_PACE_S + random.uniform(0, _JITTER_S))  # noqa: S311
    if not still_held():
        return make(SOURCE_UNAVAILABLE), None
    url = pacs_detail_url(site.search_url, prop_id, year)
    resp, blocked = _request(lambda: _http_get(session, url), still_held)
    if blocked or resp is None:
        return make(REQUEST_FAILED), blocked
    # The detail page must name the row the grid matched, not either spelling (Codex).
    return parse(resp.text, matched_key), None


def resolve_mailing(county: str, parcel_ids: list[str], *, time_budget_s: float = CALL_BUDGET_S
                    ) -> dict[str, MailingAnswer]:
    """Owner mailing addresses for one county's PACS parcels, keyed by CALLER id.

    Every requested id gets an answer. Parcels this call did not reach (budget,
    lease, cooldown, a block mid-pass) are ``source_unavailable``, so the caller
    defers them. Never raises for a source problem.
    """
    return _run_pass(county, parcel_ids, time_budget_s, parse_detail, MailingAnswer)


def resolve_tax(county: str, parcel_ids: list[str], *, time_budget_s: float = CALL_BUDGET_S
                ) -> dict:
    """Tax statements (+ owner, situs, mailing) per parcel: ``pacs_tax.TaxAnswer`` keyed
    by caller id, with every guarantee of ``resolve_mailing`` (same lease, pacing,
    block cooldown, identity chain and layout-drift breaker)."""
    from src.scrapers.enrichment import pacs_tax

    return _run_pass(county, parcel_ids, time_budget_s, pacs_tax.parse_tax, pacs_tax.TaxAnswer,
                     combine=pacs_tax.combine_accounts)


def _run_pass(county: str, parcel_ids: list[str], time_budget_s: float, parse, make,
              combine=None) -> dict:
    """One paced, lease-guarded pass over a county's parcels; see resolve_mailing."""
    from src.scrapers.enrichment.source_admission import SourceAdmission
    from src.scrapers.enrichment.source_health import (
        SourceUnavailableError,
        check_source_or_raise,
        record_source_blocked,
    )

    out = {pid: make(SOURCE_UNAVAILABLE) for pid in parcel_ids}
    site = PACS_SITES.get((county or "").lower())
    if site is None:
        return out
    if site.license_restricted and not settings.COUNTY_GIS_RESTRICTED_MAILING_ENABLED:
        return out
    by_key: dict[str, list[str]] = {}
    queries: dict[str, str] = {}  # key -> the longest caller spelling (zeros kept)
    # key -> the land id every caller of that key names; None as soon as two callers
    # disagree (one 12-digit spelling, one not), so one caller never lends another
    # an equivalence its own spelling does not carry (Codex).
    land_ids: dict[str, str | None] = {}
    unsupported = 0
    for pid in parcel_ids:
        key = normalize_pacs_parcel(pid)
        lettered = key is not None and key[0].isalpha()
        if (lettered and not site.lettered) or (key is None and re.search(r"[A-Za-z]", str(pid or ""))):
            # A real id in a format this site's search cannot take was never asked
            # about. It used to be recorded PARCEL_NOT_FOUND - a settled answer - with no
            # request at all. It stays source_unavailable: deferred, not charged.
            unsupported += 1
        elif key is None:
            out[pid] = make(PARCEL_NOT_FOUND)   # empty or all zeros: no parcel
        else:
            by_key.setdefault(key, []).append(pid)
            q = str(pid).strip() if lettered else query_digits(pid)
            if len(q) > len(queries.get(key, "")):
                queries[key] = q
            lid = site.land_id(q)
            land_ids[key] = lid if land_ids.get(key, lid) == lid else None
    if unsupported:
        _logger.info("%s: %d parcel id(s) in a format this lookup cannot search; deferred",
                     site.source_key, unsupported)
    if not by_key:
        return out

    counts: dict[str, int] = {}
    deadline = time.monotonic() + time_budget_s
    with SourceAdmission(site.source_key, max_wait_s=_LEASE_WAIT_S) as admission:
        if not admission.holds_lease:
            _logger.info("%s: lease not held; %d parcel(s) deferred", site.source_key, len(by_key))
            return out
        try:
            check_source_or_raise(site.source_key)
        except SourceUnavailableError as exc:
            _logger.info("%s: %s; %d parcel(s) deferred", site.source_key, exc, len(by_key))
            return out
        session = pinned_session()
        session.headers.update(_HEADERS)
        time.sleep(_PACE_S + random.uniform(0, _JITTER_S))  # noqa: S311
        resp, blocked = _request(lambda: _http_get(session, site.search_url), admission.still_held)
        if blocked:
            record_source_blocked(site.source_key, f"PACS search form {blocked}")
            return out
        tokens = _form_tokens(resp.text) if resp is not None else None
        if tokens is None:
            _logger.warning("%s: search form unreadable; %d parcel(s) deferred", site.source_key, len(by_key))
            return out
        mode = search_type_field(resp.text, "account-number")
        if mode is None:
            _logger.warning("%s: search form offers no account-number search; %d parcel(s) "
                            "deferred", site.source_key, len(by_key))
            return out
        try:
            year = ownership_year(site.search_url, resp.text)
        except ValueError:
            # Which roll is current is unknown: an answer could name a past owner.
            _logger.warning("%s: search form offers no tax year; %d parcel(s) deferred",
                            site.source_key, len(by_key))
            return out
        streak = 0
        reserve = _reserve_s()
        for i, (key, callers) in enumerate(by_key.items()):
            if i and time.monotonic() + reserve > deadline:
                break
            time.sleep(_PACE_S + random.uniform(0, _JITTER_S))  # noqa: S311
            if not admission.still_held():
                break
            answer, blocked = _resolve_one(session, site, tokens, key, admission.still_held,
                                           query=queries[key], mode=mode, land_id=land_ids[key],
                                           parse=parse, make=make, year=year, combine=combine,
                                           deadline=deadline)
            if blocked:
                record_source_blocked(site.source_key, f"PACS {blocked}")
                _logger.warning("%s blocked (%s); pass stopped", site.source_key, blocked)
                break
            for pid in callers:
                out[pid] = answer
            counts[answer.outcome] = counts.get(answer.outcome, 0) + 1
            streak = streak + 1 if answer.outcome == UNPARSED else 0
            if streak >= _UNPARSED_STREAK_LIMIT:
                _logger.error("%s: %d unparsed pages in a row; layout drift, pass stopped",
                              site.source_key, streak)
                break
    # Counts only: no parcels, no addresses, no names in logs.
    _logger.info("%s: %d parcel(s) requested, outcomes %s", site.source_key, len(by_key), counts)
    return out


def parse_prefix_results(html: str, prefix: str) -> tuple[str, str | None]:
    """(outcome, geo_id) for an account-number search on a truncated parcel ``prefix``.

    The portal's account-number search is a prefix search. Only a page that IS the whole
    result set (``_grid_is_complete is True``), every row's Geo ID read, and exactly one
    15-digit Geo ID starting literally with ``prefix`` is ``found``. Several matches, an
    incomplete or unreadable page, is ``ambiguous``/``unparsed``; none is not found.
    """
    soup = BeautifulSoup(html, "html.parser")
    table = soup.find("table", id=re.compile(r"resultsTable"))
    if table is None:
        return (PARCEL_NOT_FOUND, None) if "None found" in soup.get_text(" ") else (UNPARSED, None)
    heads = [th.get_text(" ", strip=True) for th in table.find_all("th")]
    geo_col = next((i for i, h in enumerate(heads) if _GEO_HEADER_RE.search(h)), None)
    if geo_col is None:
        return UNPARSED, None
    geos: list[str] = []
    for tr in table.find_all("tr"):
        tds = tr.find_all("td")
        if len(tds) <= geo_col:
            if len(tds) > 1:
                return UNPARSED, None  # a data row whose identity cannot be read
            continue
        cell = tds[geo_col].get_text("", strip=True)
        # Digits and dashes only: never synthesise an id from a malformed cell (Codex).
        if not re.fullmatch(r"\d[\d-]*\d", cell):
            return UNPARSED, None
        geos.append(cell.replace("-", ""))
    if _grid_is_complete(soup, len(geos)) is not True:
        return AMBIGUOUS, None
    matches = sorted({g for g in geos if len(g) == 15 and g.startswith(prefix)})
    if not matches:
        return PARCEL_NOT_FOUND, None
    return (FOUND, matches[0]) if len(matches) == 1 else (AMBIGUOUS, None)


# ── platted legal descriptions ───────────────────────────────────────────────

# A recorder index's legal description: "Subdivision HORN RAPIDS DIV01 Lot 25 Block 3".
_PLATTED_RE = re.compile(r"Subdivision\s+(.+?)\s+Lot\s+0*(\d{1,4})\s+Block\s+0*(\d{1,4})\b(?!\s*[-&,/])", re.I)
_PLAT_WORDS = {"EST": "ESTATES", "DIV": "DIVISION", "ADD": "ADDITION", "HGTS": "HEIGHTS",
               "VLG": "VILLAGE", "PH": "PHASE"}
# Said by one source and not the other about the same plat.
_PLAT_NOISE = frozenset({"NO", "OF", "THE", "PLAT", "FINAL", "ALTERATION", "REPLAT", "RPLT"})


@dataclass(frozen=True)
class PlattedLot:
    plat: str
    lot: int
    block: int


def platted_lot(index_text: str) -> PlattedLot | None:
    """The one subdivision lot a recorder index row describes, or None when it names several
    entries, a lot range or no block."""
    if len(re.findall(r"\bSubdivision\b", index_text, re.I)) != 1:
        return None
    m = _PLATTED_RE.search(index_text)
    return PlattedLot(m.group(1).strip(), int(m.group(2)), int(m.group(3))) if m else None


def plat_key(name: str) -> tuple[str, ...]:
    """A plat name's words, comparable between the recorder ("COLUMBIA CENTER EST NO02") and
    the assessor ("COLUMBIA CENTER ESTATES #2, PLAT ALTERATION OF")."""
    words = re.findall(r"[A-Z]+|\d+", name.upper().replace("'", ""))
    return tuple(sorted(str(int(w)) if w.isdigit() else _PLAT_WORDS.get(w, w)
                        for w in words if w not in _PLAT_NOISE))


def plat_code(form_html: str, plat: str) -> str | None:
    """The assessor's code for ``plat``: the one listed subdivision with the same name."""
    select = BeautifulSoup(form_html, "html.parser").find(
        "select", attrs={"name": "propertySearchOptions$subdivision"})
    want = plat_key(plat)
    if select is None or not want:
        return None
    codes = []
    for option in select.find_all("option"):
        named = re.fullmatch(r"\s*\d+\s*\((.*)\)\s*", option.get_text(" ", strip=True), re.S)
        if named and plat_key(named.group(1)) == want:
            codes.append(option.get("value"))
    return codes[0] if len(codes) == 1 else None


def parse_plat_results(html: str, lot: PlattedLot) -> str | None:
    """The single 15-digit parcel whose legal description is exactly this lot and block, from
    a page that IS the plat's whole result set. A row in the block that mentions the lot any
    other way (LOTS 24 & 25, a portion) makes it unsure: None."""
    soup = BeautifulSoup(html, "html.parser")
    table = soup.find("table", id=re.compile(r"resultsTable"))
    if table is None:
        return None
    heads = [th.get_text(" ", strip=True) for th in table.find_all("th")]
    geo_col = next((i for i, h in enumerate(heads) if _GEO_HEADER_RE.search(h)), None)
    legal_col = next((i for i, h in enumerate(heads) if "legal" in h.lower()), None)
    if geo_col is None or legal_col is None:
        return None
    seen, exact, near = 0, [], 0
    in_block = re.compile(rf"\bBL(?:OC)?K\.?\s*0*{lot.block}\b", re.I)
    this_lot = re.compile(rf"\bLOT\.?\s*0*{lot.lot}\b(?!\s*(?:&|,\s*\d|-|AND\b|THRU\b|TO\b))", re.I)
    any_lot = re.compile(rf"\bLOTS?\b[^:;]*?\b0*{lot.lot}\b", re.I)
    partial = re.compile(r"\b(?:PORTION|PTN|LESS|EXC(?:EPT)?|OF\s+LOT|N|S|E|W)\b", re.I)
    for tr in table.find_all("tr"):
        tds = tr.find_all("td")
        if len(tds) <= max(geo_col, legal_col):
            if len(tds) > 1:
                return None
            continue
        seen += 1
        geo = tds[geo_col].get_text("", strip=True).replace("-", "")
        legal = " ".join(tds[legal_col].get_text(" ").split())
        if not legal:
            return None         # a row that cannot be read cannot be ruled out
        if not in_block.search(legal) or not any_lot.search(legal):
            continue
        head = legal.split(" SUBJECT TO", 1)[0]
        if this_lot.search(legal) and re.fullmatch(r"\d{15}", geo) and not partial.search(head):
            exact.append(geo)
        else:
            near += 1
    if _grid_is_complete(soup, seen) is not True:
        return None
    return exact[0] if len(exact) == 1 and not near else None


def resolve_platted_lots(county: str, lots: list[PlattedLot], *,
                         time_budget_s: float = CALL_BUDGET_S) -> dict[PlattedLot, str | None]:
    """The single parcel each platted legal description names on the current roll, or None.

    Reads the assessor's own subdivision search (Benton: public domain, the same portal as
    resolve_mailing). A CANDIDATE only, as resolve_prefixes: an index prints the legal cut
    short, so a second lot could be hidden, and an operator compares it with the recording."""
    out: dict[PlattedLot, str | None] = dict.fromkeys(lots)
    with _open_search(county, time_budget_s) as search:
        if search is None or not lots:
            return out
        form = search.post({"propertySearchOptions$advanced": "Advanced >>"}, search.basic)
        fields = _all_fields(form) if form else None
        if not fields or "propertySearchOptions$subdivision" not in fields:
            return out
        for lot in dict.fromkeys(lots):
            code = plat_code(form, lot.plat)
            if code is None:
                continue
            page = search.post({
                "propertySearchOptions$subdivision": code, "propertySearchOptions$propertyType": "R",
                "propertySearchOptions$recordsPerPage": "250",
                "propertySearchOptions$search": "Search"}, fields)
            out[lot] = parse_plat_results(page, lot) if page else None
    return out


def _all_fields(html: str) -> dict[str, str]:
    """Every field of the search form with its current value, as a browser would send it."""
    soup = BeautifulSoup(html, "html.parser")
    fields = {i["name"]: i.get("value", "") for i in soup.find_all("input")
              if i.get("name") and i.get("type") not in ("submit", "button", "checkbox", "radio")}
    for select in soup.find_all("select"):
        chosen = select.find("option", selected=True) or select.find("option")
        if select.get("name"):
            fields[select["name"]] = chosen.get("value", "") if chosen else ""
    return fields


@dataclass
class _Search:
    """An open search form on one county's portal, inside its single-stream lease."""
    site: PacsSite
    session: requests.Session
    basic: dict[str, str]          # the form's hidden fields, search mode and roll year
    deadline: float
    still_held: object
    blocked: bool = False

    def post(self, data: dict[str, str], base: dict[str, str]) -> str | None:
        """One paced postback: the page, or None. One attempt: a failed lookup stays open."""
        if self.blocked or time.monotonic() > self.deadline or not self.still_held():
            return None
        time.sleep(_PACE_S + random.uniform(0, _JITTER_S))  # noqa: S311
        try:
            r = _http_post(self.session, self.site.search_url, {**base, **data})
        except (requests.Timeout, requests.ConnectionError):
            return None
        if r.status_code in _BLOCK_STATUSES:
            from src.scrapers.enrichment.source_health import record_source_blocked

            record_source_blocked(self.site.source_key, f"PACS HTTP {r.status_code}")
            self.blocked = True
        return r.text if r.status_code == 200 else None


@contextmanager
def _open_search(county: str, time_budget_s: float):
    """A county's search form ready to post to, or None when it may not or cannot be used."""
    from src.scrapers.enrichment.source_admission import SourceAdmission
    from src.scrapers.enrichment.source_health import (
        SourceUnavailableError,
        check_source_or_raise,
        record_source_blocked,
    )

    site = PACS_SITES.get((county or "").lower())
    if site is None or (site.license_restricted
                        and not settings.COUNTY_GIS_RESTRICTED_MAILING_ENABLED):
        yield None
        return
    deadline = time.monotonic() + time_budget_s
    with SourceAdmission(site.source_key, max_wait_s=_LEASE_WAIT_S) as admission:
        def opened() -> _Search | None:
            if not admission.holds_lease:
                return None
            try:
                check_source_or_raise(site.source_key)
            except SourceUnavailableError:
                return None
            session = pinned_session()
            session.headers.update(_HEADERS)
            time.sleep(_PACE_S + random.uniform(0, _JITTER_S))  # noqa: S311
            resp, blocked = _request(lambda: _http_get(session, site.search_url), admission.still_held)
            if blocked:
                record_source_blocked(site.source_key, f"PACS search form {blocked}")
                return None
            tokens = _form_tokens(resp.text) if resp is not None else None
            mode = search_type_field(resp.text, "account-number") if resp is not None else None
            if tokens is None or mode is None:
                return None
            try:
                year = ownership_year(site.search_url, resp.text)
            except ValueError:
                return None  # which roll is current is unknown
            basic = {**tokens, **mode, **({"propertySearchOptions$taxyear": year} if year else {})}
            return _Search(site, session, basic, deadline, admission.still_held)

        yield opened()


def resolve_prefixes(county: str, prefixes: list[str], *, time_budget_s: float = CALL_BUDGET_S
                     ) -> dict[str, str | None]:
    """The single parcel each truncated index ``prefix`` names on the current roll, or
    None. Same lease, form, roll-year and block handling as resolve_mailing; one
    request per prefix, never retried here, nothing guessed: any doubt is None.

    A match is a CANDIDATE: the caller corroborates it before treating it as the
    recording's parcel (Codex: a complete grid proves uniqueness on today's roll only).
    """
    out: dict[str, str | None] = dict.fromkeys(prefixes)
    todo = sorted({p for p in prefixes if re.fullmatch(r"\d{10,14}", p or "")})
    if not todo:
        return out
    with _open_search(county, time_budget_s) as search:
        if search is None:
            return out
        for prefix in todo:
            page = search.post({"propertySearchOptions$geoid": prefix,
                                "propertySearchOptions$search": "Search"}, search.basic)
            if page is not None:
                outcome, geo = parse_prefix_results(page, prefix)
                out[prefix] = geo if outcome == FOUND else None
    return out
