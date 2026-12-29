"""Tyler PACS PropertyAccess name-based lookup.

PACS (Property Appraisal / Collection System) PropertyAccess is a Tyler
Technologies product used by many WA counties for public property search.
Portals like Chelan, Douglas, Pend Oreille, and Island all run PACS at URLs
like https://<host>/propertyaccess/?cid=<N>.

This module isolates the HTTP-only name-based search: given a PACS URL and
an owner name, return the matching property address and, from the property's
detail page, its owner mailing address. Pattern extracted from
src/scrapers/templates/acclaimweb.py so it can be reused from the post-scrape
enrichment pipeline (workers/tasks.py) for ANY county whose connector has
assessor_url set to a PACS portal. The parcel-keyed lookup that the mailing
enrichment uses lives in pacs_parcel.py and shares the detail-page parser here.

No browser, no AI — it's an ASP.NET page with VIEWSTATE/EVENTVALIDATION
tokens posted back to the same URL.

WHERE THE MAILING ADDRESS IS (verified on Benton's portal, 2026-10-02): the
search RESULTS grid has the columns Property ID, Parcel # / Geo ID, Type, Tax
Area, Property Address, Legal Description, Owner Name, Appraised Value. It has
NO mailing column. Only the detail page (Property.aspx?prop_id=N) carries a
labelled "Mailing Address:" cell, in the owner block, apart from the situs
"Address:" cell in the property block. Until 2026-10-02 this module built
``mailing`` out of the grid's address cell, which is the SITUS: every mailing
address it produced was the property address copied over, a fabricated
owner-occupancy fact. The grid parser no longer returns ``mailing`` at all.
"""

import re
from urllib.parse import parse_qs, urljoin, urlparse

import requests
from bs4 import BeautifulSoup

from src.api.middleware.security import validate_scraping_target
from src.utils.logger import setup_logger
from src.utils.pinned_http import pinned_session

_logger = setup_logger("scraper.enrichment.pacs")

_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0",
}

# Detail-page labels, lower-cased and without the trailing colon. The parcel label
# varies by PACS version: Benton prints "Parcel # / Geo ID:", Clallam/Jefferson
# "Geographic ID:". "Address:" is the situs; "Mailing Address:" is the owner's.
_GEO_LABELS = frozenset({"parcel # / geo id", "geographic id", "geo id"})
_MAILING_LABELS = frozenset({"mailing address"})
_SITUS_LABELS = frozenset({"address", "situs address", "situs"})
_PROP_ID_LABELS = frozenset({"property id"})
# A deliverable first line: a house number, or a box / route / PMB form. Lines
# before it are addressees ("C/O ...", a trust name), which we do not collect.
_STREET_RE = re.compile(
    r"^(?:\d|P\.?\s*O\.?\s*BOX\b|POST OFFICE BOX\b|BOX\b|PMB\b|RR\b|HC\b|GENERAL DELIVERY\b)",
    re.I,
)
_LOCALITY_RE = re.compile(r"^(?P<city>.+?)\s*,?\s+(?P<state>[A-Z]{2})\s+(?P<zip>\d{5}(?:-\d{4})?)$")


def is_pacs_url(url: str | None) -> bool:
    """Return True if url looks like a Tyler PACS PropertyAccess portal."""
    if not url:
        return False
    low = url.lower()
    return "/propertyaccess" in low or "propertyaccess/" in low


def normalize_pacs_parcel(value: object) -> str | None:
    """Digits only, leading zeros dropped; None for anything that is not a parcel.

    Parcel ids must stay STRINGS end to end; this key is only ever compared, never
    stored. Hyphens, spaces and dots are formatting ("0530084-000100000" and
    "0530084000100000" are the same Clallam parcel); leading zeros are stripped on
    BOTH sides of every comparison so a zero-padded recorder id still matches.

    A trailing "-OUT" is Columbia's "outside city limits" mark ("1080090180000-OUT" on
    the portal is "1080090180000" on the statewide list; checked live 2026-11-16).

    Island's ids are a letter and 12 digits ("R19999-123-4560"); the letter is part of the
    parcel's identity, so it stays in the key and no zero is dropped.
    """
    raw = re.sub(r"-OUT$", "", str(value or "").strip(), flags=re.I)
    raw = re.sub(r"[\s.\-]", "", raw)
    if re.fullmatch(r"[RS][0-9]{12}", raw):
        return raw
    if not raw.isdigit():
        return None
    return raw.lstrip("0") or None


def _cell_lines(td) -> list[str]:
    """A table cell's visible lines, split on <br>, blank lines dropped."""
    for br in td.find_all("br"):
        br.replace_with("\n")
    return [" ".join(ln.split()) for ln in td.get_text("\n").split("\n") if ln.strip()]


def pacs_owner_names(html_text: str) -> str | None:
    """The detail page's owner names ("Name:" cells), joined with " & ", or None."""
    soup = BeautifulSoup(html_text, "html.parser")
    owners = [td.find_next_sibling("td").get_text(" ", strip=True)
              for td in soup.find_all("td", string=re.compile(r"^\s*Name:\s*$"))
              if td.find_next_sibling("td")]
    return " & ".join(dict.fromkeys(o for o in owners if o))[:512] or None


def parse_pacs_detail_html(html_text: str) -> dict:
    """The identity and address cells of a PACS Property.aspx page.

    Returns ``{"geo_ids": [...], "prop_ids": [...], "situs": [lines...] | None,
    "mailing": [[lines...], ...]}``. ``mailing`` has one line-list per owner block
    (co-owners each get a "Mailing Address:" cell); an owner block whose cell is
    empty contributes an empty list, so the caller can tell "the county prints no
    address" from "the page has no such label". Pure function, no HTTP.
    """
    soup = BeautifulSoup(html_text, "html.parser")
    out: dict = {"geo_ids": [], "prop_ids": [], "situs": None, "mailing": []}
    for td in soup.find_all("td"):
        label = td.get_text(" ", strip=True).rstrip(":").strip().lower()
        if not label:
            continue
        value_td = td.find_next_sibling("td")
        if value_td is None:
            continue
        if label in _GEO_LABELS:
            lines = _cell_lines(value_td)
            if lines:
                out["geo_ids"].append(lines[0])
        elif label in _PROP_ID_LABELS:
            lines = _cell_lines(value_td)
            if lines:
                out["prop_ids"].append(lines[0])
        elif label in _MAILING_LABELS:
            out["mailing"].append(_cell_lines(value_td))
        elif label in _SITUS_LABELS and out["situs"] is None:
            out["situs"] = _cell_lines(value_td)
    return out


def compose_pacs_mailing(lines: list[str]) -> str | None:
    """One "Mailing Address:" cell -> the comma-joined string results.mailing_address holds.

    Addressee lines before the first deliverable line are dropped; a trailing
    "CITY, ST 99320[-1234]" locality is normalised to "CITY, ST ZIP"; anything the
    county printed in another shape (a foreign address, a bare locality) is kept
    as printed so no source information is destroyed. None when there is no
    deliverable line at all, which the caller treats as unparsed, never as "none".
    """
    lines = [ln.strip() for ln in lines if ln and ln.strip()]
    start = next((i for i, ln in enumerate(lines) if _STREET_RE.match(ln)), None)
    if start is None:
        return None
    parts = lines[start:]
    m = _LOCALITY_RE.match(parts[-1].upper()) if len(parts) >= 2 else None
    if m:
        parts[-1] = f"{m['city'].strip().rstrip(',')}, {m['state']} {m['zip']}"
    return ", ".join(parts)[:512]  # results.mailing_address is String(512)


# Portals whose Property.aspx answers HTTP 500 without &year= (Columbia, 2026-11-14).
# Their search and detail requests name the newest year the search form offers: the
# county says that roll shows current ownership ("2026 - 2027" in November 2026). Read
# from the form on every pass, never fixed, so the roll-over follows the county.
_YEAR_HOSTS = frozenset({"propertysearch.co.columbia.wa.us"})
_TAXYEAR_FIELD = "propertySearchOptions$taxyear"


def ownership_year(pacs_url: str, form_html: str) -> str | None:
    """The year this portal's requests must name, or None for a portal that needs none.

    Raises ValueError when the portal needs a year and its form offers none: a lookup
    in an unknown roll could read a past owner.
    """
    if (urlparse(pacs_url).hostname or "").lower() not in _YEAR_HOSTS:
        return None
    select = BeautifulSoup(form_html or "", "html.parser").find("select", attrs={"name": _TAXYEAR_FIELD})
    years = [o.get("value", "") for o in select.find_all("option")] if select else []
    years = [y for y in years if re.fullmatch(r"\d{4}", y)]
    if not years:
        raise ValueError("PACS search form offers no tax year")
    return max(years)


def pacs_detail_url(pacs_url: str, prop_id: str, year: str | None = None) -> str:
    """The Property.aspx detail URL on the same portal (same origin, same cid), naming
    ``year`` when the portal needs one (see ``ownership_year``)."""
    parsed = urlparse(pacs_url)
    if parsed.scheme != "https" or not parsed.netloc:
        raise ValueError("PACS portal URL must be https")  # same origin, same scheme as the search
    cid = (parse_qs(parsed.query).get("cid") or ["0"])[0]
    if not cid.isdigit():
        raise ValueError("PACS cid must be numeric")
    if year is not None and not re.fullmatch(r"\d{4}", year):
        raise ValueError("PACS year must be four digits")
    base = pacs_url.split("?", 1)[0]
    if not base.endswith("/"):
        base = base.rsplit("/", 1)[0] + "/"
    query = f"cid={cid}&prop_id={prop_id}" + (f"&year={year}" if year else "")
    return urljoin(base, f"Property.aspx?{query}")


def _norm_name(text: str) -> str:
    return " ".join(re.sub(r"[^A-Z0-9&' ]", " ", (text or "").upper()).split())


def owner_cell_matches(cell: str, owner_name: str) -> bool:
    """The grid's Owner Name cell names the searched owner: exactly, or as the first
    of co-owners ("QUERY & SPOUSE"). The portal search is a starts-with match, so a
    search for DOE JANE can return DOE JANET; that row is not an answer (Codex P1)."""
    cell_n, q = _norm_name(cell), _norm_name(owner_name)
    return bool(q) and (cell_n == q or cell_n.startswith(q + " &"))


def parse_pacs_result_html(html_text: str, owner_name: str | None = None) -> dict | None:
    """Parse a PACS PropertyAccess search-results page into {address, value, prop_id}.

    ``address`` is the grid's Property Address (the SITUS). The grid has no mailing
    column, so ``mailing`` is never returned from here; ``prop_id`` (the portal's
    own integer key, taken from the row's detail link) is what a caller uses to
    fetch the Property.aspx page where the labelled "Mailing Address:" lives.
    With ``owner_name`` the single row must also name that owner (see
    ``owner_cell_matches``); without a header naming the owner column, any cell
    may carry the name.

    Over-inference guard (Codex point C). An owner-name search can match MANY
    properties; the old parser flattened ALL result rows' cells and trusted the
    first parcel/address it saw — silently picking row 1 of an ambiguous match.
    An owner-name match is WEAK evidence, so:
      1. Require EXACTLY ONE plausible result row in resultsTable; on 0 or >1,
         return None (we can't know which property is the filing party's).
      2. NEVER return parcel_id from this path. parcel_id is identity/billing/
         dedup input (``compute_property_key`` is parcel-primary, and the FROZEN
         ``legacy_strong_signature`` keys billing dedup) — a name-derived parcel
         could corrupt cross-list overlap. The PACS columns are
         ``checkbox, account, parcel, ...`` (account AND parcel are both long
         numbers), so the old "first 10+ digit cell" even risked storing the
         ACCOUNT as the parcel. Address/mailing still hydrate (the feature's
         purpose: unlock skip-trace on probate estate filings).

    Pure function (no HTTP) so the guard is unit-testable. Returns None on no
    usable single-row address.
    """
    table_start = html_text.find("resultsTable")
    if table_start == -1:
        return None
    table_end = html_text.find("</table>", table_start)
    chunk = (html_text[table_start:table_end]
             if table_end > table_start
             else html_text[table_start:table_start + 5000])

    def _row_cells(row_html: str) -> list[str]:
        tds = re.findall(r"<td[^>]*>(.*?)</td>", row_html, re.DOTALL | re.IGNORECASE)
        cleaned = [re.sub(r"<[^>]+>", " ", td).strip().replace("&nbsp;", "").strip()
                   for td in tds]
        return [c for c in cleaned if c]

    # Count only PLAUSIBLE result rows, not "any <tr> with a <td>" (Codex P2): a
    # real PACS result row has ~10 columns INCLUDING long account/parcel numbers.
    # Filtering on (>=5 cells AND a 6+ digit number) before the uniqueness check
    # means a stray pager/footer row, or a header rendered with <td> instead of
    # <th>, can't turn a single genuine match into a false miss. Case-insensitive
    # so an uppercase-tag portal isn't mis-read as zero rows.
    candidate_rows = []
    for row in re.findall(r"<tr[^>]*>(.*?)</tr>", chunk, re.DOTALL | re.IGNORECASE):
        cells = _row_cells(row)
        if len(cells) >= 5 and any(re.search(r"\d{6,}", c) for c in cells):
            candidate_rows.append((cells, row))
    if len(candidate_rows) != 1:
        return None
    cells, row_html = candidate_rows[0]
    if owner_name is not None and not any(owner_cell_matches(c, owner_name) for c in cells):
        # Column positions drift (empty cells are dropped above), so any cell may
        # carry the name; an exact normalized owner string cannot collide with an
        # address, legal or value cell.
        return None

    result: dict[str, str] = {}
    for cell in cells:
        cell_clean = cell.replace("\r\n", "\n").replace("\r", "\n")
        # The situs: number + street, possibly with city/state on the next line.
        # Only the first line is the street the lead is keyed on; the rest is the
        # situs locality, NOT a mailing address (see the module docstring).
        if re.search(r"\d+\s+[A-Z].*WA\s+\d{5}", cell_clean, re.I | re.DOTALL):
            lines = [ln.strip() for ln in cell_clean.split("\n") if ln.strip()]
            result["address"] = lines[0]
        elif cell.startswith("$") and "value" not in result:
            result["value"] = cell
    m = re.search(r"prop_id=(\d{1,12})", row_html, re.IGNORECASE)
    if m:
        result["prop_id"] = m.group(1)

    # parcel_id intentionally NOT extracted from owner-name search (see above).
    return result if result.get("address") else None


def mailing_from_detail(session: requests.Session, pacs_url: str, prop_id: str,
                        timeout: int = 20, year: str | None = None) -> str | None:
    """The labelled owner mailing address from one Property.aspx page, or None.

    None covers every non-answer (HTTP failure, no label, an empty cell, co-owner
    cells that disagree, an unparseable cell): on the owner-NAME path a missing
    mailing address is simply not filled, and nothing downstream distinguishes the
    reasons. The parcel-keyed path (pacs_parcel.py) does, and uses the parser directly.
    """
    try:
        r = session.get(pacs_detail_url(pacs_url, prop_id, year), timeout=timeout,
                        allow_redirects=False)
    except requests.RequestException as exc:
        _logger.warning("PACS detail fetch failed: %s", type(exc).__name__)
        return None
    if r.status_code != 200:
        return None
    page = parse_pacs_detail_html(r.text)
    if page["prop_ids"] != [str(prop_id)]:
        # The page must be the record the grid row pointed at (Codex P1): a
        # redirect, a session page or a layout change is never somebody's address.
        return None
    blocks = page["mailing"]
    if not blocks or any(not lines for lines in blocks):
        return None  # no owner block, or a co-owner with no address: not an answer
    composed = {compose_pacs_mailing(lines) for lines in blocks}
    if None in composed:
        return None  # an owner block we cannot read is not a block we may ignore
    return composed.pop() if len(composed) == 1 else None


def post_search(session: requests.Session, url: str, data: dict, timeout: float) -> requests.Response:
    """The search postback. PACS answers it with a 302 to SearchResults.aspx on the same
    portal; that ONE hop is followed by hand, and only when it stays on the portal's
    own origin (Codex P1, SSRF): a Location anywhere else is refused, never fetched.

    Shared by the owner-name path below and pacs_parcel. The name path used to post
    with allow_redirects=False and read the 302 itself as "no match", so on a portal
    that answers this way every lookup failed silently (Island probate job 6b1f3445,
    2026-10-03: 0/71 found, and the run logged "addresses added").
    """
    from src.utils.safe_http import same_origin

    resp = session.post(url, data=data, timeout=timeout, allow_redirects=False)
    if resp.status_code not in (302, 303):
        # 302/303 is what PACS sends (a GET of the results page). A 307/308 would ask
        # for the POST to be replayed; it is returned unfollowed (a 3xx is not 200,
        # so the caller counts it as failed) rather than silently turned into a GET.
        return resp
    target = urljoin(url, resp.headers.get("Location", ""))
    if not same_origin(target, url):
        _logger.warning("pacs: refused an off-origin redirect from the search")
        resp.status_code = 400  # a client error: not retried, counted as failed
        return resp
    return session.get(target, timeout=timeout, allow_redirects=False)


_SEARCH_TYPE_SELECT_RE = re.compile(
    r'<select[^>]*\bname="propertySearchOptions\$searchType"[^>]*>(.*?)</select>', re.S | re.I)


def search_type_field(form_html: str, wanted: str) -> dict[str, str] | None:
    """The `searchType` field a postback must carry for a `wanted` search
    ("account-number" for a parcel, "owner" for a name), read from the form itself.

    Most portals only read the search field the form's mode dropdown selects, and our
    postback never sent the mode: Clallam, Grant, Jefferson, Chelan and Island answered
    every parcel search with the empty form and "You must enter search criteria."
    (verified live 2026-10-31; Benton has no owner mode, so its default happened to
    fit). Grant's default mode is `owner`, so a browser-style "submit the selected
    option" would still search the wrong field: the mode is chosen explicitly.

    {} when the form has no mode dropdown (that portal reads the field we fill); None
    when it has one that does not offer `wanted`, because posting would run a
    different kind of search and read its answer as ours.
    """
    m = _SEARCH_TYPE_SELECT_RE.search(form_html)
    if m is None:
        return {}
    offered = re.findall(r'<option[^>]*\bvalue="([^"]*)"', m.group(1), re.I)
    return {"propertySearchOptions$searchType": wanted} if wanted in offered else None


# What one owner-name lookup came to. FAILED means the portal never gave an answer
# (an error, a non-200, a page that is neither results nor "None found"); NO_MATCH
# means it answered and no single row named this owner with an address. Only those
# two may be told apart on the results page: "the county site did not answer" and
# "there is no property under this name" are different things to a customer.
LOOKUP_FOUND = "found"
LOOKUP_NO_MATCH = "no_match"
LOOKUP_FAILED = "failed"
# Not asked this run: the pass ran out of time, or stopped because the portal was down.
LOOKUP_SKIPPED = "skipped"
# Where enrichment records that outcome on each row it looked up (results.enrichment_data).
PACS_NAME_LOOKUP_KEY = "pacs_name_lookup"


def lookup_pacs_by_name(pacs_url: str, owner_name: str) -> tuple[str, dict | None]:
    """Search a PACS PropertyAccess portal by owner name.

    Returns ``(outcome, result)``. ``result`` is set only for ``LOOKUP_FOUND``: a
    dict with any of address, mailing, value (NEVER parcel_id — an owner-name match
    is weak evidence; see ``parse_pacs_result_html``).

    Blocks on HTTP; call from a thread pool when batching.
    """
    if not pacs_url or not owner_name:
        return LOOKUP_FAILED, None

    # N1: pacs_url is DB config (CountyConnector.assessor_url). An operator
    # could point it at an internal host, or a PACS host could 302 internally.
    # Validate with resolve=True (DNS-rebinding aware) BEFORE any outbound
    # request, and refuse plaintext (PACS portals are HTTPS). raise -> caught
    # by the except below and logged as a failed lookup.
    if urlparse(pacs_url).scheme != "https":
        _logger.warning("PACS lookup refused non-HTTPS assessor_url")
        return LOOKUP_FAILED, None

    # Island PACS responses run 10-18s on estate-name searches — bumped
    # timeouts + one retry on read timeout recovers ~2x the records
    # that the original 10/12s budget was dropping.
    _GET_TIMEOUT = 20
    _POST_TIMEOUT = 25

    def _do_request():
        # N1 + audit #5 5b-ii: a pinned session resolves the host once, refuses it
        # if any answer is a blocked address, and connects to the address it
        # checked, so a DNS answer that changes after validate_scraping_target
        # (rebinding) cannot reach an internal host. It also ignores ambient
        # HTTP(S)_PROXY. allow_redirects=False on both hops so a poisoned 302
        # can't bounce to an internal/metadata host; PACS posts back to the same
        # URL, so there is no legitimate redirect.
        sess = pinned_session()
        sess.headers.update(_HEADERS)
        r0 = sess.get(pacs_url, timeout=_GET_TIMEOUT, allow_redirects=False)
        if r0.status_code != 200:
            return None, None, None
        vs = re.search(r'__VIEWSTATE.*?value="([^"]+)"', r0.text)
        ev = re.search(r'__EVENTVALIDATION.*?value="([^"]+)"', r0.text)
        vsg = re.search(r'__VIEWSTATEGENERATOR.*?value="([^"]+)"', r0.text)
        if not vs:
            return None, None, None
        mode = search_type_field(r0.text, "owner")
        if mode is None:
            return None, None, None   # the form cannot run a name search: not an answer
        year = ownership_year(pacs_url, r0.text)  # raises -> LOOKUP_FAILED below
        data = {
            "__VIEWSTATE": vs.group(1),
            "__EVENTVALIDATION": ev.group(1) if ev else "",
            "__VIEWSTATEGENERATOR": vsg.group(1) if vsg else "",
            **mode,
            **({_TAXYEAR_FIELD: year} if year else {}),
            "propertySearchOptions$ownerName": owner_name,
            "propertySearchOptions$search": "Search",
        }
        return sess, post_search(sess, pacs_url, data, _POST_TIMEOUT), year

    try:
        validate_scraping_target(pacs_url, require_allowlisted=False, resolve=True)
        sess, r, year = None, None, None
        for attempt in range(2):  # one retry on read timeout
            try:
                sess, r, year = _do_request()
                break
            except requests.exceptions.ReadTimeout:
                if attempt == 1:
                    raise
        if r is None or r.status_code != 200:
            return LOOKUP_FAILED, None
        if "None found" in r.text:
            return LOOKUP_NO_MATCH, None
        if "resultsTable" not in r.text:
            # A 200 that is neither a results grid nor "None found" (an error or
            # session page) is not an answer about this owner.
            return LOOKUP_FAILED, None

        result = parse_pacs_result_html(r.text, owner_name)
        if result is None:
            return LOOKUP_NO_MATCH, None
        prop_id = result.pop("prop_id", None)
        if prop_id:
            # The grid never carries the owner's mailing address; the detail page
            # does, under its own label. One more same-origin GET per unique hit.
            mailing = mailing_from_detail(sess, pacs_url, prop_id, timeout=_GET_TIMEOUT, year=year)
            if mailing:
                result["mailing"] = mailing
        return LOOKUP_FOUND, result
    except Exception as exc:
        # PII: owner_name is a third party who never signed up, and the log file has
        # no rotation or retention, so it is never logged. Neither is the exception
        # text: a lower layer may echo request data into it (Codex). The class is
        # the diagnostic handle; the per-row outcome is the record.
        _logger.warning("PACS name lookup failed: %s", type(exc).__name__)
        return LOOKUP_FAILED, None


# The owner-name pass, paced like the parcel-keyed adapter (pacs_parcel: one request
# at a time, ~3 s apart). It used to fire 5 unpaced workers at a county portal.
# ponytail: fixed pace and budget; make them per-county if one portal needs other.
NAME_PACE_S = 3.0
# Portals that refuse that pace. Island answered ~19 paced names on 2026-10-04 and then
# refused 3 in a row (job 85c8762e); it answered again minutes later.
NAME_PACE_BY_HOST = {"assessor.islandcountywa.gov": 10.0}
NAME_JITTER_S = 1.0
# Wall-clock budget for one job's pass (the scrape job has 60 min in all). Names not
# reached are LOOKUP_SKIPPED: never asked, so neither a miss nor a failure.
NAME_BUDGET_S = 15 * 60
# Consecutive failures that mean the portal is down (Island answers every request
# with its maintenance page while offline): stop asking, skip the rest.
NAME_BREAKER = 3


def batch_lookup_pacs_by_name(
    pacs_url: str,
    owner_names: list[str],
    source_key: str | None = None,
) -> list[tuple[str, dict | None]]:
    """Owner-name lookups, ONE AT A TIME and paced. Returns one ``(outcome, result)``
    per input name, in order (see ``lookup_pacs_by_name``). Names past the budget or
    the breaker are ``LOOKUP_SKIPPED``.

    ``source_key`` (``pacs_<county>``, the parcel adapter's key) takes the fleet-wide
    SourceAdmission lease, so concurrent runs and the parcel adapter never hit one
    portal at once: the pace is per worker, the lease is per portal (Codex P1). Not
    admitted, or the lease lost mid-pass: the rest are skipped.
    """
    skipped: tuple[str, dict | None] = (LOOKUP_SKIPPED, None)
    results: list[tuple[str, dict | None]] = [skipped] * len(owner_names)
    if not pacs_url:
        return results
    if source_key:
        from src.scrapers.enrichment.source_admission import SourceAdmission

        with SourceAdmission(source_key) as admission:
            if not admission.admitted:
                return results
            return _paced_pass(pacs_url, owner_names, results, admission.still_held)
    return _paced_pass(pacs_url, owner_names, results, lambda: True)


def _paced_pass(pacs_url, owner_names, results, still_held):
    import random
    import time

    pace = NAME_PACE_BY_HOST.get((urlparse(pacs_url).hostname or "").lower(), NAME_PACE_S)
    deadline = time.monotonic() + NAME_BUDGET_S
    failures_in_a_row = 0
    for i, name in enumerate(owner_names):
        if time.monotonic() >= deadline or failures_in_a_row >= NAME_BREAKER or not still_held():
            break
        if i:
            time.sleep(pace + random.uniform(0, NAME_JITTER_S))  # noqa: S311
            if time.monotonic() >= deadline or not still_held():  # the pace can cross either (Codex)
                break
        try:
            results[i] = lookup_pacs_by_name(pacs_url, name)
        except Exception:
            results[i] = (LOOKUP_FAILED, None)
        failures_in_a_row = failures_in_a_row + 1 if results[i][0] == LOOKUP_FAILED else 0
    return results
