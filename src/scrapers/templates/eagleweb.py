"""EagleWeb template scraper for Tyler Technologies recorder portals.

Covers 16+ WA counties that use the same EagleWeb interface.
Standardized navigation + extraction.

EagleWeb sites share:
- Disclaimer page with "I Acknowledge" button
- Document search form with Start/End date, Grantor/Grantee, Parcel #
- "Search All Types" checkbox (uncheck to filter by document type)
- Standardized results table with consistent column structure
- Pagination via "Next" link

Counties using EagleWeb in WA:
Benton, Clallam, Grant, Grays Harbor, Island, Jefferson, Kitsap,
Lewis, Lincoln, Mason, Okanogan, Pacific, Spokane, Stevens, Thurston, Whitman
"""

import asyncio
import re
from datetime import datetime, timedelta

from src.api.middleware.security import add_scrape_domain
from src.config import settings
from src.scrapers.base_scraper import (
    BridgeScraper,
    ScrapedRecord,
    normalize_party_text,
)
from src.scrapers.divorce import is_divorce_doc, orient_divorce_party
from src.scrapers.doc_types import eagleweb_county_keywords
from src.scrapers.preforeclosure import (
    is_cancellation_or_admin,
    orient_pre_foreclosure_party,
)
from src.scrapers.probate import orient_probate_party
from src.scrapers.reliability import (
    ScraperBlockedError,
    ScraperExecutionError,
    TransientScrapeError,
    detect_block,
)
from src.utils.logger import setup_logger
from src.utils.safe_http import safe_get

_logger = setup_logger("scraper.template.eagleweb")

# Document type keywords in EagleWeb checkbox labels
_DOC_TYPE_MAP = {
    "probate": ["PROBATE", "LETTERS TESTAMENTARY", "LETTERS OF ADMINISTRATION",
                "PERSONAL REPRESENTATIVE", "PERSONAL REP",
                "DEATH CERTIFICATE", "CERTIFICATE OF DEATH",
                "AFFIDAVIT OF HEIRSHIP", "TRANSFER ON DEATH",
                # Abbreviated codes (e.g. Clallam: DEATH, LETTR, EXEC, TOD, SUCC)
                "DEATH", "LETTR", "EXEC", "TOD", "SUCC"],
    "pre_foreclosure": ["LIS PENDENS", "NOTICE OF TRUSTEE SALE", "TRUSTEE SALE",
                        "TRUSTEE'S SALE", "NOTICE OF DEFAULT", "FORECLOSURE",
                        # Abbreviated codes (e.g. Clallam: LISP, NTS, NTSCL).
                        # NTSCL must be listed explicitly: matching is now
                        # word-boundary, so "NTS" no longer substring-matches
                        # "NTSCL" (Codex review).
                        "LISP", "NTS", "NTSCL"],
    "tax_delinquent": ["TAX LIEN", "CERTIFICATE OF DELINQUENCY",
                       "TAX DELINQUENT", "CERTIFICATE OF SALE"],
    "divorce": ["DIVORCE", "DISSOLUTION", "DECREE OF DISSOLUTION",
                # Abbreviated codes
                "DISS", "DISOL"],
    # Recorded death certificates only (King's death_certificate uses the same
    # recorder category). Clallam labels them "Death", Benton "Cert Of Death".
    "death_certificate": ["DEATH CERTIFICATE", "CERTIFICATE OF DEATH", "DEATH", "CERT OF DEATH"],
}

# Doc type phrases that LOOK like a match but document the opposite.
# Checked AFTER _DOC_TYPE_MAP — any match here drops the record.
_DOC_TYPE_EXCLUDE = {
    # "LACK OF PROBATE" = affidavit stating there is NO probate.
    # "TRUSTEE" = successor-trustee / deed-of-trust instruments (e.g. "Appointment
    # Of Successor Trustee", "Resign/appt/sub Succ Trustee") — trust/foreclosure
    # docs, NOT probate. Live verification (2026-06-18) confirmed these were
    # polluting probate results on island + pacific. No genuine probate instrument
    # carries "TRUSTEE"; pre_foreclosure's "TRUSTEE SALE" is unaffected because the
    # exclude list is per-record-type.
    "probate": ["LACK OF PROBATE", "TRUSTEE",
                # Clallam's EXEC code is "Writ of Exec" (judgment collection), not an
                # executor filing; a writ of execution is never probate anywhere.
                "WRIT OF EXEC",
                # A living owner cancelling a TOD deed is neither a death nor a TOD signal.
                "REVOCATION OF TRANSFER ON DEATH"],
}

# death_certificate keeps a row only when its WHOLE label is one of these (Codex: the
# bare DEATH keyword also hits "Affidavit of Death" and Transfer-on-Death deeds).
_DEATH_CERT_LABELS = frozenset({"DEATH", "DEATH CERTIFICATE", "CERTIFICATE OF DEATH", "CERT OF DEATH"})


def _doc_label(desc: str) -> str:
    """The document-type label of a results Description cell, without its instrument
    number, upper-cased with hyphens and runs of whitespace collapsed to one space."""
    label = re.split(r"\b\d{4}-\d{5,}\b|\b\d{5,}\b", desc, maxsplit=1)[0]
    return " ".join(label.replace("-", " ").upper().split())

# Clallam files a Discontinuance of Trustee's Sale under its NTS type. The only
# marker is "DISCONTINUANCE <original instrument>" in the party cell (verified live
# 2026-11-12: 2026-1486992 discontinues 2026-1484470). Instrument numbers keep the year.
_DISCONTINUANCE_RE = re.compile(r"\bDISCONTINU\w*\s+(\d{4}-\d{5,})", re.IGNORECASE)
_INSTRUMENT_RE = re.compile(r"\b(\d{4}-\d{5,})\b")
_NTS_LABELS = ["TRUSTEE SALE", "TRUSTEE'S SALE"]
_DISCONTINUANCE_LOOKUP_COUNTIES = frozenset({"clallam"})

# Counties whose results link the detail page (and so its parcel) from the summary cell.
_SUMMARY_DETAIL_LINK_COUNTIES = frozenset({"clallam", "grant", "island"})


# Counties whose recorded-document images carry the parcel the index truncates
# (live 2026-11-12: 25 of 29 Benton foreclosure filings in 90 days had none).
_RECORDED_DOCUMENT_PARCEL_COUNTIES = frozenset({"benton"})
_RECORDED_DOCUMENT_CAP = 150
_RECORDED_DOCUMENT_MAX_BYTES = 15_000_000
_RECORDED_DOCUMENT_TIMEOUT_MS = 60_000
_RECORDED_DOCUMENT_MAX_PAGES = 20   # a recorded NTS runs 4-6 pages
_RECORDED_DOCUMENT_MIN_TEXT = 200   # characters; below this the PDF is a scan without text
# Record types whose parcel is read off the recording's cover sheet (a recorded death
# certificate: live 2026-11-15, 6 of 11 Benton certificates had no full parcel in the index).
_COVER_SHEET_PARCEL_TYPES = frozenset({"probate", "death_certificate"})
# Wall-clock budget for one run's cover-sheet reads (the job's own limit is 30 minutes).
_COVER_SHEET_BUDGET_S = 15 * 60

# Grant's index prints the parcel as "09-9325-947", "11-9671-00" or "12-9796" (live
# 2026-12-29). A truncated one ("09-13...") is never read.
_GRANT_PARCEL_RE = re.compile(r"[Pp]arcel[:\s]+(\d{2}-\d{4}(?:-\d{2,3})?)(?![\d-]|\.\.\.)")
_GRANT_PARCEL_LEN = 9
# Island's two spellings: "R19999-123-4560" and "S9999-00-00001-0".
_ISLAND_PARCEL = r"[RS](?:\d{5}-\d{3}-\d{4}|\d{4}-\d{2}-\d{5}-\d)(?![\d-])"
_ISLAND_PARCEL_RE = re.compile(rf"(?<![A-Z\d-]){_ISLAND_PARCEL}")
# Island's index never prints the parcel: only the detail page does, or, for a trustee
# sale notice, the recorded document (free on the portal, text PDF; live 2026-12-29).
# Grant's index leaves it out of some filings whose detail page prints it.
def _index_parcels(text: str) -> list[str]:
    """The different parcels an index row names: complete numbers, and the shown digits of a
    truncated one ("1028...") that is not the start of a complete one."""
    named = re.findall(r"Parcel:\s*(\d{4,})(\.\.\.)?", text, re.I)
    full = list(dict.fromkeys(n for n, cut in named if not cut))
    return full + list(dict.fromkeys(
        n for n, cut in named if cut and not any(f.startswith(n) for f in full)))


_DETAIL_PAGE_PARCEL_RE = {
    "island": re.compile(rf"[Pp]arcel[:\s]*({_ISLAND_PARCEL})"),
    "grant": _GRANT_PARCEL_RE,
}


def _set_grant_parcel(record: ScrapedRecord, printed: str) -> None:
    """A full number becomes the parcel. A short one waits on a plain attribute (like
    _document_href) until _complete_short_grant_parcels settles it."""
    digits = printed.replace("-", "")
    if len(digits) == _GRANT_PARCEL_LEN:
        record.parcel_id = digits
    else:
        record._short_parcel = digits


def _recorded_document_url(portal_host: str | None, attach_href: str | None) -> str | None:
    """The download URL of a recording's image, from its index attachment link, or None.

    Only on the portal's own host, and only names of safe characters: the parts go
    into a URL on that host. Benton names most attachments "2026_021430", but some
    "Deed" (2026-021430, live 2026-11-17); those were rejected, so the document went
    unread. Only the first attachment (".A0") is the recording: a ".A1" may be a
    supplemental PDF whose parcel is not the recording's (Codex P2).
    """
    from urllib.parse import parse_qs, urlparse

    try:
        href = urlparse(attach_href or "")
        host = href.hostname  # a malformed authority raises here (Codex P2)
    except ValueError:
        return None
    q = parse_qs(href.query)
    name, doc_id, parent = (q.get(k, [""])[0] for k in ("docName", "id", "parent"))
    if not portal_host or host != portal_host or not (
            re.fullmatch(r"[A-Za-z0-9_]{1,40}", name) and re.fullmatch(r"DOC\w{1,40}\.A0", doc_id)
            and re.fullmatch(r"DOC\w{1,40}", parent)):
        return None
    return f"https://{portal_host}/recorder/eagleweb/downloads/{name}.pdf?id={doc_id}&parent={parent}"


def _pdf_page_count(data: bytes) -> int:
    from io import BytesIO

    from pypdf import PdfReader

    return len(PdfReader(BytesIO(data)).pages)


# The public (guest) login control, as an <input> or a <button>. Thurston's upgrade in
# December 2026 turned it into <button>Public Log In</button>.
_PUBLIC_LOGIN = (
    "input[type='submit'][value*='Public Login' i], button:has-text('Public Login'), "
    "input[type='submit'][value*='Public Log In' i], button:has-text('Public Log In')"
)
# The start-date field, under every id a portal gives it (ids are case-sensitive).
_DATE_START = "#RecDateIDStart, #RecordingDateIDStart, #recordingDateIDStart, #StartDate"
# A portal indexes recordings a few days behind and refuses a search ending later:
# "Recording Date cannot end after 12/24/2026" (Lewis and Pacific, live 2026-12-26).
_CEILING_RE = re.compile(r"Date cannot end after\s+(\d{1,2}/\d{1,2}/\d{4})", re.I)


# "0 items found", never the tail of "100 items found".
_ZERO_ITEMS_RE = re.compile(r"(?<![\d,])0 items found", re.I)
# A window with no filing at all (a weekend): the portal echoes the search it ran and prints
# "No results found" (Whitman, Grant, Island, Jefferson, live 2026-12-29). The echo is
# required, so the words alone on some other page never count as an answer.
_NO_RESULTS_RE = re.compile(r"You searched for:.{0,600}?\bNo results found\b", re.I | re.S)


def _search_ceiling(page_text: str) -> datetime | None:
    """The last date the portal lets a search end on, from its own refusal, or None."""
    m = _CEILING_RE.search(page_text or "")
    return datetime.strptime(m.group(1), "%m/%d/%Y") if m else None


def _date_chunks(date_from: str, date_to: str, chunk_days: int) -> list[tuple[str, str]]:
    """Inclusive MM/DD/YYYY search windows covering date_from..date_to.

    A same-day window yields one chunk (it used to yield none, so the portal was never
    searched). Boundaries overlap by one day, as they always have; the per-scrape hash
    dedupe absorbs the repeated boundary rows."""
    start = datetime.strptime(date_from, "%m/%d/%Y")
    end = datetime.strptime(date_to, "%m/%d/%Y")
    if start > end:
        raise ValueError(f"inverted date window {date_from} > {date_to}")
    chunks = []
    while True:
        chunk_end = min(start + timedelta(days=chunk_days), end)
        chunks.append((start.strftime("%m/%d/%Y"), chunk_end.strftime("%m/%d/%Y")))
        if chunk_end >= end:
            return chunks
        start = chunk_end


def _looks_like_instrument_year(digits: str, year: int | None = None) -> bool:
    """True when a 10+ digit run starts with a recent recording year (an instrument
    number like 2026023467), so it must not be taken as a parcel. 2024 is the floor
    the filter has always rejected; the top rolls with the calendar."""
    from datetime import date
    year = year or date.today().year
    return digits[:4] in {str(y) for y in range(min(2024, year - 2), year + 2)}


def _doc_type_matches(doc_upper: str, keywords: list[str]) -> bool:
    """True if any keyword matches ``doc_upper``.

    Multi-word phrases and longer terms use substring match. Short single-token
    abbreviation codes (<=5 chars, no space — e.g. DEATH, EXEC, TOD, SUCC, NTS)
    use WORD-BOUNDARY match so a code like ``SUCC`` cannot substring-bleed into
    ``SUCCESSOR`` (a deed-of-trust doc, not probate) — a live-confirmed
    false-positive source on EagleWeb counties.
    """
    for kw in keywords:
        if " " in kw or len(kw) > 5:
            if kw in doc_upper:
                return True
        elif re.search(rf"\b{re.escape(kw)}\b", doc_upper):
            return True
    return False


class EagleWebScraper(BridgeScraper):
    """Template scraper for all Tyler EagleWeb recorder sites.

    Uses standardized selectors for the shared
    EagleWeb interface used by 16+ WA counties.
    """

    @classmethod
    def collection_scope(cls, record_type: str):
        """SHOW descriptor derived from this template's own _DOC_TYPE_MAP."""
        from src.scrapers.doc_scope import from_keyword_map

        return from_keyword_map(_DOC_TYPE_MAP, record_type)

    def __init__(
        self,
        base_url: str,
        county: str,
        state: str,
        record_types: list[str] | None = None,
        record_type: str | None = None,
        require_parcel_id: bool | None = None,
        doc_types: list[str] | None = None,
    ):
        super().__init__()
        self.base_url = base_url
        self.county = county
        self.state = state
        self.record_types = record_types or []
        self.active_record_type = record_type or (self.record_types[0] if self.record_types else None)
        # Phase B: narrow the client-side keyword filter to an explicit pre-foreclosure
        # selection. EagleWeb fetches broadly and keeps rows whose doc-type text matches
        # this keyword set, so overriding it with the selected canonical types' keywords
        # restricts output to those types (a SUBSET of legacy — the registry tokens are
        # an exact partition of _DOC_TYPE_MAP). FAIL-CLOSED: unmappable/empty explicit
        # selection raises; None = legacy/full.
        self._doc_type_keyword_override: list[str] | None = None
        if doc_types is not None and self.active_record_type == "pre_foreclosure":
            from src.scrapers.doc_types import canonical_tokens_or_raise
            self._doc_type_keyword_override = canonical_tokens_or_raise(
                county, state, list(dict.fromkeys(doc_types))
            )
        # The full keyword set: the template's, plus the spellings only this county uses.
        self._county_keywords = (
            eagleweb_county_keywords(county) if self.active_record_type == "pre_foreclosure" else [])
        # Parcel-ID requirement policy:
        #   - Probate records are estate/name filings (Cert of Death, Letters
        #     Testamentary, Personal Rep Deed, Transfer-on-Death, etc.) that
        #     often carry no parcel in the recording index. Dropping them
        #     deletes most of the signal — name-only leads are still
        #     actionable via skip trace. Default OFF for probate.
        #   - Property-linked types (pre_foreclosure, tax_delinquent) have
        #     a parcel in every record; a missing parcel there means the
        #     extraction regex failed, so dropping is correct. Default ON.
        #   - Explicit caller override (True/False) always wins.
        if require_parcel_id is None:
            require_parcel_id = self.active_record_type not in ("probate", "divorce", "death_certificate")
        self.require_parcel_id = require_parcel_id
        self.scrape_warnings = []            # reset by every scrape()

        from urllib.parse import urlparse
        domain = urlparse(base_url).hostname
        if domain:
            add_scrape_domain(domain)

    # Per-search page cap; reaching it with a Next link left fails the job.
    _MAX_PAGES = 50

    async def scrape(self, date_from: str, date_to: str) -> list[ScrapedRecord]:
        """Scrape records from an EagleWeb site using date chunking.

        EagleWeb's POST page takes too long to redirect for large date ranges.
        Split the range into 7-day chunks — each chunk searches, extracts,
        then navigates back to the search form for the next chunk.

        Args:
            date_from: Start date in MM/DD/YYYY format.
            date_to: End date in MM/DD/YYYY format.

        Returns:
            List of ScrapedRecord instances.
        """
        self.covered_to = None
        self.scrape_warnings: list[str] = []
        chunk_days = 7  # 7-day chunks keep result sets small
        chunks = _date_chunks(date_from, date_to, chunk_days)

        _logger.info(
            "EagleWeb scraper — %s/%s — %s to %s (%d-day chunks)",
            self.county, self.state, date_from, date_to, chunk_days,
        )

        await self.navigate(self.base_url)
        await self._wait_for_landing()

        # Step 0: some EagleWeb sites (Spokane) sit behind a Cloudflare managed JS
        # challenge. It auto-clears for a normal browser in ~15-20s; we just have
        # to wait for the real page instead of acting on the interstitial.
        await self._wait_through_cloudflare()

        # Step 1: Accept disclaimer (only once)
        await self._accept_disclaimer()
        # The challenge can also come after the login click (Spokane, live 2026-12-26).
        await self._wait_through_cloudflare()
        await self._raise_if_blocked()

        all_records: list[ScrapedRecord] = []
        seen_hashes: set[str] = set()
        for chunk_index, (cf, ct) in enumerate(chunks):
            if self.covered_to and datetime.strptime(cf, "%m/%d/%Y") > datetime.strptime(
                    self.covered_to, "%m/%d/%Y"):
                break  # nothing published this late yet: covered_to says so

            _logger.info("Chunk: %s to %s", cf, ct)

            # Navigate back to search form for each chunk
            if chunk_index:
                # Try "New Search" link first (stays in session)
                navigated = False
                try:
                    new_search = self.page.locator(
                        "a:has-text('New Search'), a:has-text('DOCUMENT SEARCH'), "
                        "a:has-text('Modify Search'), a[href*='docSearch.jsp']"
                    )
                    if await new_search.count() > 0:
                        await new_search.first.click()
                        await self.page.wait_for_timeout(2_000)
                        navigated = True
                except Exception:
                    pass

                if not navigated:
                    # Build docSearch.jsp URL from current URL
                    current = self.page.url
                    if "/eagleweb/" in current:
                        base = current.split("/eagleweb/")[0]
                        search_url = f"{base}/eagleweb/docSearch.jsp"
                    else:
                        search_url = self.base_url
                    await self.page.goto(search_url, wait_until="domcontentloaded", timeout=15_000)
                    await self.page.wait_for_timeout(2_000)
                    # Accept disclaimer if shown
                    await self._accept_disclaimer()

                # Wait for search form to be ready
                try:
                    await self.page.wait_for_selector(
                        _DATE_START,
                        timeout=10_000,
                    )
                except Exception:
                    _logger.warning("Date input not found after navigation back")

            # Fill dates for this chunk — use the caller-requested record type
            # so the filter below only keeps documents matching THAT type.
            active_type = self.active_record_type or "all"
            await self._configure_search(active_type, cf, ct)

            # Submit and extract
            await self._submit_search()
            chunk_records = await self._extract_all_pages()

            new_count = self.dedupe_extend(chunk_records, seen_hashes, all_records)
            _logger.info("Chunk %s-%s: %d new records (total: %d)", cf, ct, new_count, len(all_records))

            await self.polite_delay()

        if self.covered_to:
            self.scrape_warnings.append(
                f"{self.county.title()} County has published recordings only through "
                f"{self.covered_to} so far. Later filings will come in a later run."
            )

        if self.county.lower() == "grant":
            await self._complete_short_grant_parcels(all_records)
        if (self.active_record_type == "pre_foreclosure"
                and self.county.lower() in _RECORDED_DOCUMENT_PARCEL_COUNTIES | {"island"}):
            await self._fill_parcels_from_recorded_documents(all_records)
        elif (self.county.lower() in _RECORDED_DOCUMENT_PARCEL_COUNTIES
              and self.active_record_type in _COVER_SHEET_PARCEL_TYPES):
            await self._fill_parcels_from_cover_sheets(all_records)

        # Drop records without parcel_id if required — these are upstream
        # data gaps (e.g., Thurston death certificates with empty Parcel
        # field), not scraper bugs, and they cannot be GIS-enriched.
        if self.require_parcel_id:
            before = len(all_records)
            all_records = [r for r in all_records if r.parcel_id]
            dropped = before - len(all_records)
            if dropped:
                _logger.info(
                    "Dropped %d/%d records with no parcel_id (upstream data gap)",
                    dropped, before,
                )

        # After the parcel filter, so only deliverable notices are looked up.
        # The per-notice lookup is verified on Clallam only (live 2026-11-12); Benton
        # also numbers instruments YYYY-NNNNNN but its lookup page is unverified.
        if self.active_record_type == "pre_foreclosure" and self.county.lower() in _DISCONTINUANCE_LOOKUP_COUNTIES:
            all_records = await self._drop_discontinued(all_records)

        # Records are returned raw; the run_scrape_job worker's enrichment pass
        # (src/workers/tasks_helpers/enrich.py) adds the addresses.
        _logger.info("EagleWeb complete — %d records (enrichment runs after save)", len(all_records))
        return all_records

    async def _complete_short_grant_parcels(self, records: list[ScrapedRecord]) -> None:
        """Complete a parcel Grant printed short ("12-9796") from the statewide layer,
        only when that base names exactly ONE parcel: 97 of 105 did, live 2026-12-29.

        An unreachable layer fails the run (retried later) instead of leaving the parcel
        out: a lead whose parcel came and went between runs would be billed twice."""
        from src.scrapers.enrichment.county_gis import unique_grant_parcels

        todo = [r for r in records if getattr(r, "_short_parcel", None)]
        if not todo:
            return
        try:
            full = await asyncio.to_thread(unique_grant_parcels, sorted({r._short_parcel for r in todo}))
        except Exception as exc:
            raise TransientScrapeError(
                self.county, "EagleWeb", f"parcel completion failed ({type(exc).__name__})",
                record_type=self.active_record_type) from exc
        for record in todo:
            record.parcel_id = full.get(record._short_parcel)
        unmatched = sum(1 for r in todo if not r.parcel_id)
        if unmatched:
            self.scrape_warnings.append(
                f"{unmatched} Grant County filing(s) print a short parcel number that does not "
                "point to exactly one property, so no property was matched to them."
            )

    async def _fill_parcels_from_recorded_documents(self, records: list[ScrapedRecord]) -> None:
        """Read the parcel (and street address) of parcel-less rows off the recorded
        document itself.

        Benton's index truncates the legal description ("Parcel: 11..."), so most of
        its foreclosure filings would otherwise be dropped. The recorder serves each
        recorded image as a PDF on its public site; it is fetched in the page (same
        session, same origin as the portal) and read with the recorded-NTS parser.
        A document naming several properties is quarantined, never pinned to one.
        Island's notices name the county's own parcel number; same rule.
        """
        from urllib.parse import urlparse

        from src.scrapers.sources.nts_benton_recorder import parse_recorded_nts
        from src.scrapers.sources.nts_pdf import extract_pdf_text

        portal_host = urlparse(self.base_url).hostname
        todo = [r for r in records if not r.parcel_id and getattr(r, "_document_href", None)]
        if len(todo) > _RECORDED_DOCUMENT_CAP:
            raise RuntimeError(
                f"{self.county}: {len(todo)} parcel-less filings exceed the {_RECORDED_DOCUMENT_CAP}"
                " recorded-document reads per run; narrow the date window"
            )
        island = self.county.lower() == "island"
        counts = {"filled": 0, "multi_property": 0, "too_long": 0, "no_parcel": 0, "failed": 0}
        for i, record in enumerate(todo):
            url = _recorded_document_url(portal_host, record._document_href)
            if url is None:
                counts["failed"] += 1
                continue
            if i:
                await self.polite_delay()
            try:
                data = await self._fetch_document(url)
                if _pdf_page_count(data) > _RECORDED_DOCUMENT_MAX_PAGES:
                    # Unread pages could name another property: never pin one parcel.
                    counts["too_long"] += 1
                    continue
                text = extract_pdf_text(data, max_pages=_RECORDED_DOCUMENT_MAX_PAGES)
                if len(text.strip()) < _RECORDED_DOCUMENT_MIN_TEXT:
                    if island:  # a scan was fetched and holds no parcel to read; not an outage
                        counts["no_parcel"] += 1
                        continue
                    raise ValueError("no text layer")  # an image-only scan is a failed read
                if island:
                    named = sorted(set(_ISLAND_PARCEL_RE.findall(text)))
                    parsed = {"parcels": named, "multi_property": len(named) > 1, "property_address": None}
                else:
                    parsed = parse_recorded_nts(text)
            except Exception as exc:  # a failed read is counted, and an all-failed pass raises
                _logger.warning("%s: recorded document %d of %d unreadable (%s)",
                                self.county, i + 1, len(todo), type(exc).__name__)
                counts["failed"] += 1
                continue
            named = getattr(record, "_index_parcels", [])
            if len(named) > 1 and not (len(parsed["parcels"]) == 1
                                       and any(parsed["parcels"][0].startswith(p) for p in named)):
                parsed = {**parsed, "multi_property": True}   # the index names several others
            if parsed["multi_property"]:
                record.enrichment_data["recorded_document_multi_property"] = True
                counts["multi_property"] += 1
            elif parsed["parcels"]:
                record.parcel_id = parsed["parcels"][0]
                if parsed["property_address"] and not record.property_address:
                    record.property_address = parsed["property_address"]
                record.enrichment_data["parcel_source"] = "recorded_document"
                counts["filled"] += 1
            else:
                counts["no_parcel"] += 1
        _logger.info("%s: parcels from recorded documents %s", self.county, counts)
        if len(todo) > counts["filled"]:
            self.scrape_warnings.append(
                f"{len(todo) - counts['filled']} {self.county.title()} County foreclosure filing(s) were left out: "
                "the recorded document does not name exactly one parcel, or could not be read."
            )
        if todo and counts["failed"] == len(todo):
            raise RuntimeError(f"{self.county}: no recorded document could be read; results incomplete")

    async def _fill_parcels_from_cover_sheets(self, records: list[ScrapedRecord]) -> None:
        """Set the parcel of each parcel-less row from its recording's cover sheet.

        Outcome per row in enrichment_data["recording_apn_lookup"], the vocabulary the
        AcclaimWeb counties use (src/scrapers/sources/recording_cover_sheet.py): only a
        "none" row (the recording names no parcel) may be looked up by owner name later
        (enrich.name_lookup_eligible).

        Failures are split (Codex P2):
        - the document itself cannot be used (no link, not a PDF, too long, no text
          layer): the row is saved "unreadable", which blocks the name lookup. A re-run
          would meet the same document, so failing the run would only repeat.
        - the fetch failed in transit (twice): TransientScrapeError before anything is
          saved, so the job re-runs instead of saving a row a re-run could not repair.
        - more parcel-less rows than the cap: a permanent ScraperExecutionError asking
          for a shorter window (retrying the same window cannot help).
        """
        import time
        from urllib.parse import urlparse

        from src.scrapers.reliability import ScraperExecutionError, TransientScrapeError
        from src.scrapers.sources.recording_cover_sheet import CoverSheetParcel

        portal_host = urlparse(self.base_url).hostname
        todo = [r for r in records if not r.parcel_id]
        if len(todo) > _RECORDED_DOCUMENT_CAP:
            raise ScraperExecutionError(
                self.county, "EagleWeb",
                f"{len(todo)} recordings need a cover-sheet read, over the {_RECORDED_DOCUMENT_CAP} "
                "per run; run a shorter date range", record_type=self.active_record_type)
        deadline = time.monotonic() + _COVER_SHEET_BUDGET_S
        for i, record in enumerate(todo):
            url = _recorded_document_url(portal_host, getattr(record, "_document_href", None))
            named = getattr(record, "_index_parcels", [])
            if len(named) > 1:
                got = CoverSheetParcel("ambiguous", candidates=[p for p in named if len(p) == 15],
                                       evidence=f"the index names {len(named)} parcels")
            elif url is None:
                got = CoverSheetParcel("unreadable", evidence="no document link in the index row")
            else:
                if time.monotonic() > deadline:
                    raise TransientScrapeError(self.county, "EagleWeb",
                                               f"cover-sheet reads ran past {_COVER_SHEET_BUDGET_S}s",
                                               record_type=self.active_record_type)
                own = _INSTRUMENT_RE.search(record.doc_type or "")
                got = await self._read_cover_sheet(
                    url, url.rsplit("/", 1)[-1].split(".pdf")[0],
                    getattr(record, "_index_parcel_prefix", None), delay_first=bool(i),
                    instrument=own.group(1) if own else None)
            record.enrichment_data["recording_apn_lookup"] = got.outcome
            record.enrichment_data["recording_apn_evidence"] = got.evidence
            if got.outcome == "found":
                record.parcel_id = got.parcel
                record.enrichment_data["parcel_source"] = "recorded_document"
            elif got.candidates:
                record.enrichment_data["apn_candidates"] = got.candidates
        await self._resolve_index_prefixes(todo)
        outcomes = [r.enrichment_data["recording_apn_lookup"] for r in todo]
        _logger.info("%s: cover-sheet parcels %s", self.county,
                     {o: outcomes.count(o) for o in sorted(set(outcomes))})

    async def _resolve_index_prefixes(self, records: list[ScrapedRecord]) -> None:
        """An unreadable cover sheet whose index shows 10+ digits of the parcel: the single
        parcel on the assessor's roll starting with them, kept as a REVIEW candidate.

        Never attached on its own: a unique prefix on today's roll does not prove the
        recording's parcel (a renumbered parcel or an index typo could name another), and
        no name check can settle it (Codex). The row reads "ambiguous" with the candidate
        and its evidence. Any lookup failure leaves the row as it was."""
        from src.scrapers.enrichment import pacs_parcel

        unread = [r for r in records if r.enrichment_data.get("recording_apn_lookup") == "unreadable"]
        reviewed: list[tuple[ScrapedRecord, str]] = []

        def candidate(record: ScrapedRecord, geo: str, how: str) -> None:
            record.enrichment_data["recording_apn_lookup"] = "ambiguous"
            record.enrichment_data["apn_candidates"] = [geo]
            record.enrichment_data["recording_apn_evidence"] = (
                f"{how} -> only parcel {geo} on the assessor roll (needs review)")
            reviewed.append((record, geo))

        rows = [r for r in unread if len(getattr(r, "_index_parcel_prefix", None) or "") >= 10]
        if rows:
            found = await asyncio.to_thread(pacs_parcel.resolve_prefixes, self.county,
                                            [r._index_parcel_prefix for r in rows])
            for r in rows:
                if geo := found.get(r._index_parcel_prefix):
                    candidate(r, geo, f"handwritten parcel; index prefix {r._index_parcel_prefix}")

        # Benton: a shorter prefix, but a platted lot the assessor lists as exactly one parcel.
        lots = {}
        if self.county.lower() == "benton":
            for r in unread:
                lot = (pacs_parcel.platted_lot(getattr(r, "_index_text", "") or "")
                       if "apn_candidates" not in r.enrichment_data else None)
                if lot:
                    lots[id(r)] = (r, lot)
        if lots:
            on_plat = await asyncio.to_thread(pacs_parcel.resolve_platted_lots, self.county,
                                              [lot for _, lot in lots.values()])
            for r, lot in lots.values():
                geo = on_plat.get(lot)
                shown = re.search(r"Parcel:\s*(\d{1,14})\.\.\.", r._index_text, re.I)
                prefix = shown.group(1) if shown else ""
                if geo and geo.startswith(prefix):
                    candidate(r, geo, f"index legal lot {lot.lot} block {lot.block}; "
                                      f"index prefix {prefix or 'none'}")
        if reviewed:
            await self._apply_review_decisions(reviewed)

    async def _apply_review_decisions(self, reviewed: list[tuple[ScrapedRecord, str]]) -> None:
        """An operator's decision on a recording (src/workers/parcel_review.py), applied before
        the run saves the row, so claim, enrichment and billing stay the normal pipeline.

        An approval counts only when THIS run found the same single candidate; the row then is
        what a readable cover sheet gives. A rejection drops the candidate. Unreadable
        decisions leave the candidate for review: nothing is ever attached on a doubt."""
        from src.db.session import system_sync_session
        from src.workers.parcel_review import decisions, instrument_of

        def load() -> dict:
            with system_sync_session() as db:
                return decisions(db, self.state, self.county,
                                 [instrument_of(r.doc_type) for r, _ in reviewed])

        try:
            decided = await asyncio.to_thread(load)
        except Exception as exc:  # noqa: BLE001 -- still a review candidate, never attached
            _logger.warning("%s: parcel review decisions not read: %s", self.county, type(exc).__name__)
            return
        for record, geo in reviewed:
            decision, parcel = decided.get(instrument_of(record.doc_type), (None, None))
            ed = record.enrichment_data
            if decision == "approved" and parcel == geo:
                record.parcel_id = geo
                ed["recording_apn_lookup"], ed["parcel_source"] = "found", "operator_review"
                ed.pop("apn_candidates", None)
            elif decision == "rejected":
                ed["recording_apn_lookup"] = "unreadable"
                ed["recording_apn_evidence"] = "operator review: the index's parcel was rejected"
                ed.pop("apn_candidates", None)

    async def _read_cover_sheet(self, url: str, name: str, prefix: str | None, *, delay_first: bool,
                                instrument: str | None = None):
        """One recording's cover-sheet outcome. A transit failure twice raises
        TransientScrapeError; a document that is not usable is "unreadable"."""
        from src.scrapers.reliability import TransientScrapeError
        from src.scrapers.sources.nts_pdf import extract_pdf_text as extract
        from src.scrapers.sources.recording_cover_sheet import (
            CoverSheetParcel,
            has_parcel_field,
            read_cover_sheet_parcel,
        )

        data = None
        why = ""
        for attempt in (1, 2):
            if delay_first or attempt == 2:
                await self.polite_delay()
            try:
                data = await self._fetch_document(url)
                break
            except ValueError as exc:  # "not a PDF": the document, not the transport
                return CoverSheetParcel("unreadable", evidence=f"document unusable ({exc})")
            except Exception as exc:  # noqa: BLE001 -- transport; retried once, then raised
                if "too large" in str(exc):
                    return CoverSheetParcel("unreadable", evidence="document unusable (too large)")
                why = type(exc).__name__
        if data is None:
            raise TransientScrapeError(self.county, "EagleWeb", f"recorded document {name} not fetched ({why})",
                                       record_type=self.active_record_type)
        try:
            if _pdf_page_count(data) > _RECORDED_DOCUMENT_MAX_PAGES:
                return CoverSheetParcel("unreadable", evidence="document unusable (too many pages)")
            text = extract(data, max_pages=1)  # RCW 65.04.045: the cover sheet is page one
            if not has_parcel_field(text):
                # Some filers put their own sheet first: look one page further (Codex P2).
                text = extract(data, max_pages=2)
        except Exception as exc:  # noqa: BLE001 -- a corrupt PDF is the document, not the fetch
            return CoverSheetParcel("unreadable", evidence=f"document unusable ({type(exc).__name__})")
        if len(text.strip()) < _RECORDED_DOCUMENT_MIN_TEXT:
            return CoverSheetParcel("unreadable", evidence="document unusable (no text layer)")
        return read_cover_sheet_parcel(text, prefix, instrument)

    async def _fetch_document(self, url: str) -> bytes:
        """One recorded-document PDF, fetched inside the portal page (its session)."""
        import base64

        b64 = await self.page.evaluate(
            """async ([u, cap, ms]) => {
                // Same origin only (no redirects), never more than cap bytes, and a
                // deadline over the headers AND the body (a stalled read aborts).
                const ctl = new AbortController();
                const timer = setTimeout(() => ctl.abort(), ms);
                try {
                const r = await fetch(u, {credentials: 'include', redirect: 'error', signal: ctl.signal});
                if (!r.ok) throw new Error('HTTP ' + r.status);
                const declared = parseInt(r.headers.get('content-length') || '0', 10);
                if (declared > cap) throw new Error('document too large');
                const reader = r.body.getReader();
                const chunks = []; let total = 0;
                for (;;) {
                    const {done, value} = await reader.read();
                    if (done) break;
                    total += value.length;
                    if (total > cap) { await reader.cancel(); throw new Error('document too large'); }
                    chunks.push(value);
                }
                let s = '';
                for (const c of chunks) for (let i = 0; i < c.length; i += 0x8000)
                    s += String.fromCharCode.apply(null, c.subarray(i, i + 0x8000));
                return btoa(s);
                } finally { clearTimeout(timer); }
            }""",
            [url, _RECORDED_DOCUMENT_MAX_BYTES, _RECORDED_DOCUMENT_TIMEOUT_MS],
        )
        data = base64.b64decode(b64)
        if not data.startswith(b"%PDF"):
            raise ValueError("not a PDF")
        return data

    async def _drop_discontinued(self, records: list[ScrapedRecord]) -> list[ScrapedRecord]:
        """Drop trustee-sale notices the recorder shows as discontinued, at any date.

        A recorder search by an NTS's own instrument number also lists every
        discontinuance that cites it, so one lookup per notice also catches
        cancellations recorded after the scrape window. Only notices with a
        year-dashed instrument (Clallam's ``2026-1484470``) are checked.
        """
        kept: list[ScrapedRecord] = []
        for record in records:
            label = (record.doc_type or "").upper()
            match = _INSTRUMENT_RE.search(label)
            if match and any(lbl in label for lbl in _NTS_LABELS):
                if await self._instrument_discontinued(match.group(1)):
                    _logger.info("Dropped NTS %s: the recorder lists a discontinuance of it", match.group(1))
                    continue
                await self.polite_delay()
            kept.append(record)
        return kept

    async def _instrument_discontinued(self, instrument: str) -> bool:
        """True when a recorder search for ``instrument`` lists a discontinuance citing it.

        Fails loud (RuntimeError) when the lookup cannot be read: an unverified
        notice must not be delivered as active foreclosure."""
        search_url = f"{self.base_url.split('/web/')[0]}/eagleweb/docSearch.jsp"
        last_error: Exception | None = None
        for attempt in range(1, settings.MAX_RETRIES + 1):
            try:
                await self.page.goto(search_url, wait_until="domcontentloaded",
                                     timeout=settings.DEFAULT_TIMEOUT * 1000)
                await self.page.evaluate("""(n) => {
                    for (const id of ['RecDateIDStart', 'RecDateIDEnd']) {
                        const el = document.getElementById(id); if (el) el.value = '';
                    }
                    document.getElementById('DocNumID').value = n;
                }""", instrument)
                async with self.page.expect_navigation(
                    url="**/docSearchResults*", timeout=settings.DEFAULT_TIMEOUT * 2000,
                    wait_until="domcontentloaded",
                ):
                    await self.page.evaluate("document.forms.docSearch.submit()")
                # Read the whole result set: a discontinuance listed past the first
                # page must not pass as "not discontinued".
                await self._use_largest_page_size()
                body = await self.page.inner_text("body")
                await self._extract_page(1)
                total = 1 if re.search(r"\bOne item found", body, re.IGNORECASE) else None
                m = re.search(r"([\d,]+)\s+items?\s+found", body, re.IGNORECASE)
                if m:
                    total = int(m.group(1).replace(",", ""))
                if total is None or self._page_rows_seen != total:
                    raise RuntimeError(
                        f"lookup for {instrument} showed {self._page_rows_seen} of {total} rows")
                # Positive control: the notice's own result row (instrument then its
                # recording date) must be listed; the "You searched for" echo is not.
                if not re.search(rf"{re.escape(instrument)}\s+\d{{1,2}}/\d{{1,2}}/\d{{4}}", body):
                    raise RuntimeError(f"lookup for {instrument} did not return the notice itself")
                return bool(re.search(rf"\bDISCONTINU\w*\s+{re.escape(instrument)}\b", body, re.IGNORECASE))
            except Exception as exc:
                last_error = exc
                _logger.warning("Discontinuance lookup %s attempt %d/%d failed: %s",
                                instrument, attempt, settings.MAX_RETRIES, str(exc)[:120])
        raise RuntimeError(
            f"{self.county}: could not verify NTS {instrument} against discontinuances: {last_error}"
        )

    async def _wait_for_landing(self) -> None:
        """Wait for the portal's own page. Pacific's "/" only forwards to it (a
        <meta refresh>), and acting before it arrives finds no disclaimer, so the
        scraper never logs in. Every EagleWeb page carries a form."""
        try:
            await self.page.locator("form").first.wait_for(state="attached", timeout=15_000)
        except Exception as exc:  # noqa: BLE001 -- the steps below report a page that is not the app
            _logger.warning("No form on the landing page: %s", type(exc).__name__)

    async def _raise_if_blocked(self) -> None:
        """Stop at once on a bot-check page: no search can run behind it."""
        marker = detect_block(await self.page.inner_text("body"))
        if marker:
            raise ScraperBlockedError(self.county, "EagleWeb", f"portal shows a {marker} check",
                                      record_type=self.active_record_type)

    async def _wait_through_cloudflare(self, timeout_s: int = 35) -> None:
        """Wait for a Cloudflare managed JS challenge to auto-clear after navigate.

        Spokane's EagleWeb sits behind a Cloudflare "Performing security
        verification" interstitial. It is a managed JS challenge (NOT a CAPTCHA):
        a normal browser passes it on its own in ~15-20s, so the scraper just has
        to wait for the real page instead of acting on the interstitial. This is
        not evasion — no solver, proxy, or spoofing beyond the browser already in
        use. Detection is state-based (Codex): the challenge is "cleared" only
        when a positive EagleWeb marker appears, never merely when the CF text is
        gone. If the challenge escalates to interactive verification (Turnstile),
        we stop waiting and let the downstream fail-loud path report it honestly
        (expected on some datacenter IPs). No-op (returns fast) when the first
        page is already the app — other EagleWeb counties have no CF wall.
        """
        saw_challenge = False
        for _ in range(max(1, timeout_s // 2)):
            try:
                title = (await self.page.title()).lower()
                body = (
                    await self.page.evaluate(
                        "() => document.body ? document.body.innerText.slice(0, 400) : ''"
                    )
                ).lower()
            except Exception:
                await self.page.wait_for_timeout(2_000)
                continue

            # Escalated to an interactive challenge — cannot auto-clear; bail so
            # the caller's fail-loud path surfaces it with the CF page body.
            try:
                interactive = await self.page.locator(
                    "iframe[src*='challenges.cloudflare.com'], "
                    "iframe[title*='challenge' i], input[type='checkbox'][name*='cf' i]"
                ).count()
            except Exception:
                interactive = 0
            if interactive:
                _logger.warning(
                    "Cloudflare interactive challenge present — cannot auto-clear"
                )
                return

            on_challenge = (
                "just a moment" in title
                or "security verification" in body
                or "verifying you are" in body
                or "verify you are human" in body
            )
            if on_challenge:
                saw_challenge = True
                await self.page.wait_for_timeout(2_000)
                continue

            # Not on the CF interstitial. If we never saw one, this is a normal
            # (non-CF) EagleWeb page — proceed immediately. If we did, confirm a
            # positive app marker before declaring the challenge cleared.
            if not saw_challenge:
                return
            try:
                cleared = await self.page.locator(
                    "input[type='submit'][value*='Acknowledge' i], "
                    "input[type='submit'][value*='Login' i], "
                    "button:has-text('Login'), a[href*='docSearch'], " + _DATE_START
                ).count()
            except Exception:
                cleared = 0
            if cleared or "auditor" in title or "public record" in title:
                _logger.info("Cloudflare challenge cleared — real page loaded")
                return
            await self.page.wait_for_timeout(2_000)

        if saw_challenge:
            _logger.warning(
                "Cloudflare challenge did not clear within %ss (likely blocked "
                "from this IP)", timeout_s,
            )

    async def _accept_disclaimer(self) -> None:
        """Click 'I Acknowledge' disclaimer if present.

        Uses Playwright's native .click() (not JS el.click()) so form
        submission + navigation fires correctly on every EagleWeb variant.
        """
        try:
            # Step 1: Try disclaimer buttons (various EagleWeb labels)
            # Priority order: Acknowledge > Accept > Agree > Enter
            disclaimer_btn = self.page.locator(
                "input[type='submit'][value*='Acknowledge' i], "
                "button:has-text('Acknowledge'), "
                "input[type='submit'][value*='Accept' i], "
                "button:has-text('Accept'), "
                "a:has-text('Accept'), "
                "input[type='submit'][value*='Agree' i], "
                "button:has-text('Agree'), "
                "input[type='submit'][value='Enter'], "
                "input[type='submit'][value='ENTER']"
            )
            if await disclaimer_btn.count() > 0:
                btn_text = await disclaimer_btn.first.get_attribute("value") or ""
                _logger.info("Disclaimer button found: '%s'", btn_text)
                try:
                    async with self.page.expect_navigation(timeout=15_000):
                        await disclaimer_btn.first.click()
                    _logger.info("Disclaimer accepted via navigation, now at: %s", self.page.url)
                except Exception:
                    # Navigation event may not fire on all sites
                    await self.page.wait_for_timeout(3_000)
                    _logger.info("Disclaimer clicked (no nav event), now at: %s", self.page.url)

                # Step 2: Some EagleWeb sites need a second click (Login → Public Login)
                public_btn = self.page.locator(_PUBLIC_LOGIN)
                if await public_btn.count() > 0:
                    _logger.info("Found 'Public Login' button, clicking step 2")
                    try:
                        async with self.page.expect_navigation(timeout=15_000):
                            await public_btn.first.click()
                        _logger.info("Public login accepted, now at: %s", self.page.url)
                    except Exception:
                        await self.page.wait_for_timeout(3_000)
                return

            # Step 2 fallback: Try "Public Login" directly (Spokane-style)
            public_btn = self.page.locator(_PUBLIC_LOGIN)
            if await public_btn.count() > 0:
                _logger.info("Found 'Public Login' button (no disclaimer)")
                try:
                    async with self.page.expect_navigation(timeout=15_000):
                        await public_btn.first.click()
                    _logger.info("Public login clicked, now at: %s", self.page.url)
                except Exception:
                    await self.page.wait_for_timeout(3_000)
                return

            # Step 3: Try generic Login button
            login_btn = self.page.locator(
                "input[type='submit'][value='Login'], "
                "input[type='submit'][value='Log In'], "
                "button:has-text('Login')"
            )
            if await login_btn.count() > 0:
                _logger.info("Found generic 'Login' button")
                try:
                    async with self.page.expect_navigation(timeout=15_000):
                        await login_btn.first.click()
                    _logger.info("Login clicked, now at: %s", self.page.url)
                except Exception:
                    await self.page.wait_for_timeout(3_000)

                # After generic Login, check for Public Login (Spokane-style 2-step)
                await self.page.wait_for_timeout(1_000)
                public_btn2 = self.page.locator(_PUBLIC_LOGIN)
                if await public_btn2.count() > 0:
                    _logger.info("Found 'Public Login' after generic Login, clicking...")
                    try:
                        async with self.page.expect_navigation(timeout=15_000):
                            await public_btn2.first.click()
                        _logger.info("Public login accepted, now at: %s", self.page.url)
                    except Exception:
                        await self.page.wait_for_timeout(3_000)
                return

            _logger.info("No disclaimer found, continuing")
        except Exception as exc:
            _logger.info("No disclaimer found: %s", str(exc)[:80])

    async def _configure_search(self, record_type: str, date_from: str, date_to: str) -> None:
        """Configure EagleWeb search form.

        Strategy: Keep "Search All Types" checked and filter by doc type
        during extraction. This is more reliable than trying to check/uncheck
        individual type checkboxes (which vary per county).
        """
        # Leave "Search All Types" checked — filter by type during extraction
        _logger.info("Searching all types, will filter '%s' during extraction", record_type)

        # Consumed by _submit_search; an unmatched layout raises below.
        self._eagleweb_date_field_ids = None
        self._eagleweb_search_window = (date_from, date_to)

        # Fill dates using pressSequentially (simulates real keystrokes).
        # This is critical — fill() doesn't trigger EagleWeb's internal JS
        # event handlers, but pressSequentially does.
        try:
            # Wait for the search form to load (date inputs may take a moment)
            try:
                await self.page.wait_for_selector(
                    _DATE_START,
                    timeout=10_000,
                )
            except Exception:
                pass  # reported below, once the known ids are looked for

            for start_id, end_id in [
                ("RecDateIDStart", "RecDateIDEnd"),
                # Lewis uses #RecordingDateIDStart (capital R/D). CSS #id and
                # getElementById are case-sensitive, so the lowercase variant
                # below never matched it — Lewis fell to the fragile fallback.
                ("RecordingDateIDStart", "RecordingDateIDEnd"),
                ("recordingDateIDStart", "recordingDateIDEnd"),
                ("StartDate", "EndDate"),
            ]:
                start_el = self.page.locator(f"#{start_id}")
                end_el = self.page.locator(f"#{end_id}")
                if await start_el.count() > 0 and await end_el.count() > 0:
                    # Type the dates into the live input value. This alone is NOT
                    # enough: clicking the Search button blurs the date field, and
                    # some EagleWeb date widgets (Lewis's "text calendar", and the
                    # plain inputs on clallam/thurston) reset .value to their min
                    # default on blur — so the form then posts the full
                    # 1848->today range (slow, intermittently bounces) or an empty
                    # window. _submit_search instead
                    # sets the raw values and submits in ONE JS transaction (no
                    # blur), which is the reliable path (verified Lewis/thurston/
                    # clallam). The typing here is harmless belt-and-suspenders.
                    await start_el.click()
                    await start_el.fill("")  # clear first
                    await start_el.press_sequentially(date_from, delay=30)
                    await end_el.click()
                    await end_el.fill("")  # clear first
                    await end_el.press_sequentially(date_to, delay=30)
                    self._eagleweb_date_field_ids = (start_id, end_id)
                    _logger.info(
                        "Date range entered: %s to %s (#%s)", date_from, date_to, start_id
                    )
                    break
        except Exception as exc:
            _logger.warning("Could not type the date range: %s", str(exc)[:60])
        if self._eagleweb_date_field_ids is None:
            # Never search without our dates: the form's own default range would come back
            # as if it were the window asked for (Codex).
            await self._raise_if_blocked()
            raise TransientScrapeError(
                self.county, "EagleWeb", "the search form's date fields never appeared",
                record_type=self.active_record_type, date_from=date_from, date_to=date_to)

    async def _select_doc_types(self, record_type: str) -> None:
        """Select document type checkboxes matching the record type via JavaScript."""
        keywords = _DOC_TYPE_MAP.get(record_type, [])
        if not keywords:
            return

        # Use JavaScript to find and check matching checkboxes
        # EagleWeb checkboxes have labels as sibling text nodes
        keywords_json = str(keywords)
        selected = await self.page.evaluate(f"""
            (() => {{
                const keywords = {keywords_json};
                const checkboxes = document.querySelectorAll('input[type="checkbox"]');
                let count = 0;
                for (const cb of checkboxes) {{
                    if (cb.id === 'allTypes' || cb.name === 'allTypes') continue;
                    const parent = cb.parentElement;
                    if (!parent) continue;
                    const text = parent.textContent.trim().toUpperCase();
                    for (const kw of keywords) {{
                        if (text.includes(kw)) {{
                            if (!cb.checked) {{
                                cb.checked = true;
                                cb.dispatchEvent(new Event('change', {{bubbles: true}}));
                                cb.dispatchEvent(new Event('click', {{bubbles: true}}));
                                count++;
                            }}
                            break;
                        }}
                    }}
                }}
                return count;
            }})()
        """)
        _logger.info("Selected %d doc type checkboxes for %s", selected, record_type)

    async def _post_search_window(self, start_id: str, end_id: str, date_from: str,
                                  date_to: str) -> datetime | None:
        """Set both dates raw and submit in one step (see _submit_search). None once the
        results page is up; the portal's own last searchable date when it refused the
        window for ending later. Raises a Playwright error when it reached neither."""
        async with self.page.expect_navigation(
            url=re.compile(r"/docSearch(?:Results|POST)"), timeout=60_000, wait_until="domcontentloaded"
        ):
            await self.page.evaluate(
                """(d) => {
                    const s = document.getElementById(d.s);
                    const e = document.getElementById(d.e);
                    s.value = d.a;
                    e.value = d.b;
                    const form = s.form || document.querySelector('form');
                    HTMLFormElement.prototype.submit.call(form);
                }""",
                {"s": start_id, "e": end_id, "a": date_from, "b": date_to},
            )
        if "docSearchResults" in self.page.url:
            return None
        # A refused search answers on docSearchPOST.jsp itself, with the reason in the page.
        ceiling = _search_ceiling(await self.page.inner_text("body"))
        if ceiling is None:
            try:
                await self.page.wait_for_url("**/docSearchResults*", timeout=60_000,
                                             wait_until="domcontentloaded")
            except Exception:
                await self._raise_if_blocked()
                raise
        return ceiling

    async def _submit_search(self) -> None:
        """Run the search for the window _configure_search recorded, or raise.

        Clicking Search blurs the date field, and these widgets reset .value to their
        minimum on blur, so a click posts the full 1848->today range. The raw values are
        set and the form submitted in ONE JS step instead, so nothing fires in between.
        There is no click fallback: in production it never once reached results
        (2026-12-26), and what it posted was not the window asked for.
        """
        start_id, end_id = self._eagleweb_date_field_ids
        df, dt = self._eagleweb_search_window
        ceiling = await self._post_search_window(start_id, end_id, df, dt)
        if ceiling is not None:
            published = ceiling.strftime("%m/%d/%Y")
            if datetime.strptime(df, "%m/%d/%Y") > ceiling:
                raise TransientScrapeError(
                    self.county, "EagleWeb",
                    f"the county has published recordings only through {published}",
                    record_type=self.active_record_type, date_from=df, date_to=dt)
            _logger.info("Portal publishes through %s: searching %s to %s", published, df, published)
            if await self._post_search_window(start_id, end_id, df, published) is not None:
                raise ScraperExecutionError(
                    self.county, "EagleWeb", "portal refused a search ending on its own last date",
                    record_type=self.active_record_type, date_from=df, date_to=published)
            self.covered_to = published
        _logger.info("Raw-set+submit reached results: %s", self.page.url)
        await self.page.wait_for_timeout(2_000)

    async def _extract_all_pages(self) -> list[ScrapedRecord]:
        """Extract records from all result pages, then fetch missing parcel IDs."""
        import re

        all_records: list[ScrapedRecord] = []
        seen_hashes: set[str] = set()
        page_num = 0
        max_pages = self._MAX_PAGES
        rows_seen_total = 0
        items_found: int | None = None
        seen_signatures: set[str] = set()

        await self._use_largest_page_size()

        while True:
            page_num += 1

            records = await self._extract_page(page_num)
            # Paging follows the portal's rows, never the filtered output: the search
            # is all-types, so a page with no matching doc types is normal mid-result.
            rows_seen = self._page_rows_seen
            if rows_seen is None:
                raise RuntimeError(f"{self.county}: EagleWeb page {page_num} could not be read; results incomplete")
            if rows_seen and self._page_signature in seen_signatures:
                raise RuntimeError(f"{self.county}: EagleWeb page {page_num} repeated an earlier page; pagination stuck")
            seen_signatures.add(self._page_signature)
            rows_seen_total += rows_seen
            if page_num == 1:
                m = re.search(r"([\d,]+)\s+items?\s+found", await self.page.inner_text("body"), re.IGNORECASE)
                items_found = int(m.group(1).replace(",", "")) if m else None

            new_count = 0
            new_records: list[ScrapedRecord] = []
            for record in records:
                h = self.make_hash(record.to_dict())
                if h not in seen_hashes:
                    seen_hashes.add(h)
                    record.raw_html_hash = h
                    all_records.append(record)
                    new_records.append(record)
                    new_count += 1

            _logger.info("Page %d — %d rows, %d new matching records (total: %d)",
                         page_num, rows_seen, new_count, len(all_records))

            if rows_seen == 0:
                break

            # Fetch parcel IDs from detail pages via HTTP (fast, concurrent)
            missing_parcel_total = sum(1 for r in new_records if not r.parcel_id)
            needs_parcel = [r for r in new_records if not r.parcel_id and r.enrichment_data.get("detail_href")
                            and not getattr(r, "_short_parcel", None)]
            no_href_count = missing_parcel_total - len(needs_parcel)
            if no_href_count:
                _logger.info("  %d records missing parcel but no detail_href (cannot HTTP fetch)", no_href_count)
            if needs_parcel:
                _logger.info("  Fetching parcel IDs for %d records via HTTP...", len(needs_parcel))
                await self._fetch_parcel_ids_from_details(needs_parcel)

            if items_found is not None and rows_seen_total >= items_found:
                break  # every row the portal reported has been read
            if page_num >= max_pages:
                if not await self._next_page_link():
                    break  # the result set ends exactly on the cap page
                raise RuntimeError(
                    f"{self.county}: EagleWeb hit the {max_pages}-page cap with more results; results incomplete"
                )
            if not await self._go_next_page():
                break

            await self.polite_delay()

        if items_found is not None and rows_seen_total != items_found:
            raise RuntimeError(
                f"{self.county}: EagleWeb read {rows_seen_total} rows but the portal reported {items_found}; results incomplete"
            )

        parcels_found = sum(1 for r in all_records if r.parcel_id)
        _logger.info("Parcel IDs found: %d/%d (%.0f%%)", parcels_found, len(all_records),
                     (parcels_found / len(all_records) * 100) if all_records else 0)
        return all_records

    async def _use_largest_page_size(self) -> None:
        """Switch the results to the largest "Results Per Page" the portal offers.

        Some sites default to 5 rows a page (Clallam), which turns a week into 40+
        page loads. The portal's own pageSize() handler just reloads page 1 of the same
        search with ``pageSize=N``; we load that URL. No selector = nothing to do."""
        from urllib.parse import parse_qs, urljoin, urlparse

        sizes = await self.page.evaluate(r"""
            (() => {
                for (const sel of document.querySelectorAll('select')) {
                    // Named since late 2026 on Clallam, with no onchange (live 2026-12-29).
                    if (sel.name !== 'pageSize'
                        && !(sel.getAttribute('onchange') || '').includes('pageSize')) continue;
                    const vals = Array.from(sel.options).map(o => parseInt(o.value, 10)).filter(n => n > 0);
                    return {max: Math.max(...vals), current: parseInt(sel.value, 10)};
                }
                return null;
            })()
        """)
        if not sizes or not sizes["max"] or sizes["max"] <= (sizes["current"] or 0):
            return
        search_id = parse_qs(urlparse(self.page.url).query).get("searchId", ["0"])[0]
        url = urljoin(self.page.url, f"docSearchResults.jsp?searchId={search_id}&page=1"
                                     f"&pageSize={sizes['max']}&sort=&sort2=&dir=")
        await self.page.goto(url, wait_until="domcontentloaded", timeout=30_000)
        _logger.info("Results per page %s -> %s", sizes["current"], sizes["max"])

    async def _extract_page(self, page_num: int = 1) -> list[ScrapedRecord]:
        """Extract records from the current EagleWeb results page via JavaScript.

        Uses browser-side JS extraction instead of BeautifulSoup for reliability.
        EagleWeb results: Description (doc type + AFN) | Summary (date + Grantor + Grantee)
        Also captures detail page links for parcel ID extraction.
        """
        records: list[ScrapedRecord] = []
        # Paging evidence for _extract_all_pages: None = page unreadable, else rows shown.
        self._page_rows_seen: int | None = None
        self._page_signature: str | None = None

        try:
            # Extract directly via JavaScript — more reliable than BeautifulSoup
            # Also capture detail page links (href containing docDetail) for parcel lookups
            page_data = await self.page.evaluate(r"""
                (() => {
                    const tables = document.querySelectorAll('table');
                    let bestTable = null, bestRows = 0;
                    for (const t of tables) {
                        const ths = Array.from(t.querySelectorAll('th')).map(h => h.textContent.trim().toUpperCase());
                        if (ths.includes('DESCRIPTION') || ths.includes('SUMMARY')) {
                            const rows = t.querySelectorAll('tr').length;
                            if (rows > bestRows) { bestRows = rows; bestTable = t; }
                        }
                    }
                    if (!bestTable) return {results: [], shown: 0, signature: ''};
                    // Every result row the portal shows, whatever its type or date
                    // format (paging evidence; the filters below drop some rows).
                    // Counted on the table that OWNS the Description/Summary header:
                    // bestTable can be the page's outer layout table (Clallam).
                    const ownHeaders = t => Array.from(t.querySelectorAll(
                        ':scope > thead > tr > th, :scope > tbody > tr > th, :scope > tr > th'
                    )).map(h => h.textContent.trim().toUpperCase());
                    const resultsTable = Array.from(tables).find(t => {
                        const h = ownHeaders(t);
                        return h.includes('DESCRIPTION') || h.includes('SUMMARY');
                    }) || bestTable;
                    const shownRows = Array.from(resultsTable.querySelectorAll(
                        ':scope > tbody > tr, :scope > tr'
                    )).filter(r => r.querySelectorAll(':scope > td').length >= 2);

                    // Build header-to-index map for flexible column extraction
                    const ths = Array.from(bestTable.querySelectorAll('th'));
                    const headerMap = {};
                    ths.forEach((th, idx) => {
                        const t = th.textContent.trim().toUpperCase();
                        if (t.includes('PARCEL')) headerMap.parcel = idx;
                        if (t.includes('LEGAL')) headerMap.legal = idx;
                        if (t.includes('REMARK')) headerMap.remarks = idx;
                    });

                    const results = [];
                    const rows = bestTable.querySelectorAll('tr');
                    for (let i = 1; i < rows.length; i++) {
                        const cells = rows[i].querySelectorAll('td');
                        if (cells.length < 2) continue;
                        const desc = cells[0].textContent.trim();
                        const summary = cells[1].textContent.trim();
                        // Party names (Grantor/Grantee) live inside this summary
                        // cell and can stack multiple co-owners separated by
                        // structural markup (<br>, nameSeperator). textContent
                        // collapses those to a space, concatenating distinct
                        // owners. Capture innerHTML too so the Python side can
                        // run normalize_party_text() (separators -> " / ") before
                        // the Grantor/Grantee regex. summary stays flat for the
                        // date / parcel / legal-description parsing.
                        const summaryHtml = cells[1].innerHTML.trim();
                        if (!desc || desc.length < 3) continue;
                        // Skip rows that are scripts or navigation (no date pattern)
                        if (desc.includes('function ') || desc.includes('var ')) continue;
                        // Valid rows have a date in summary (MM/DD/YYYY)
                        if (!/\d{1,2}\/\d{1,2}\/\d{4}/.test(summary)) continue;
                        // Capture detail link from first cell (instrument number is a link)
                        const link = cells[0].querySelector('a[href*="docDetail"], a[href*="Detail"], a[href*="viewDoc"]');
                        const detailHref = link ? link.href : '';
                        // Clallam and Island link it from the summary cell (live 2026-12-29).
                        const rowLink = cells[1].querySelector('a[href*="viewDoc"]');
                        const summaryDetailHref = rowLink ? rowLink.href : '';
                        // The recorded document's image link (Benton prints it in a
                        // later cell); used to read a parcel the index truncates.
                        const att = rows[i].querySelector('a[href*="viewAttachment"]');
                        const attachHref = att ? att.href : '';
                        // Extract parcel from its column if available
                        let parcel = '';
                        if (headerMap.parcel !== undefined && cells[headerMap.parcel]) {
                            parcel = cells[headerMap.parcel].textContent.trim();
                        }
                        results.push({desc, summary, summaryHtml, detailHref, summaryDetailHref, parcel, attachHref});
                    }
                    return {results, shown: shownRows.length,
                            signature: shownRows.length ? shownRows[0].textContent.trim() : ''};
                })()
            """)
            raw = page_data["results"]

            if not raw and page_data["shown"]:
                # Rows were shown, none in a parseable shape (e.g. marriage affidavits).
                self._page_rows_seen = page_data["shown"]
                self._page_signature = page_data["signature"]
                return []
            if not raw:
                page_text = await self.page.inner_text("body")
                if ("No documents found" in page_text or _ZERO_ITEMS_RE.search(page_text)
                        or _NO_RESULTS_RE.search(page_text)):
                    _logger.info("No results found on this page")
                    self._page_rows_seen = 0
                    return []
                # No results table AND no genuine empty-marker. On page 1 this
                # means the search page never rendered (block / captcha / error,
                # e.g. Spokane behind Cloudflare) — fail loud instead of scoring
                # a false-empty 0. On later pages an absent table is just the end
                # of pagination, so return [] there.
                if page_num == 1:
                    await self._raise_if_blocked()
                    raise RuntimeError(
                        f"{self.county}: EagleWeb results table missing and no "
                        f"empty-marker present — page never loaded / blocked. "
                        f"Body {len(page_text or '')} chars"  # P0-04: never the page text
                    )
                # Paging stops on the portal's total or its last Next link, so a
                # page we navigated to must render; a missing table is a failed read.
                _logger.warning("Could not find results table via JS (page %d)", page_num)
                return []  # _page_rows_seen stays None -> caller raises

            self._page_rows_seen = page_data["shown"]
            self._page_signature = page_data["signature"]
            import re
            parcel_source_counts = {"table": 0, "summary_labeled": 0, "summary_digit": 0, "none_yet": 0}
            for item in raw:
                desc = item.get("desc", "")
                summary = item.get("summary", "")
                # Separator-preserving copy of the summary cell: structural
                # markup (<br>, nameSeperator) that stacks multiple co-owners in
                # the Grantor/Grantee portion becomes " / " instead of being
                # collapsed to a space. Falls back to the flat summary if no HTML
                # was captured. Date / parcel / legal parsing still uses `summary`.
                party_summary = normalize_party_text(item.get("summaryHtml", "")) or summary
                detail_href = item.get("detailHref", "")
                # Only where checked: a parcel the index never gave changes a lead's identity.
                if not detail_href and self.county.lower() in _SUMMARY_DETAIL_LINK_COUNTIES:
                    detail_href = item.get("summaryDetailHref", "")
                table_parcel = item.get("parcel", "").strip()

                record = ScrapedRecord()

                # Use parcel from results table if available (avoids detail page clicks)
                if table_parcel and re.match(r"\d{4,}[\.\d]*", table_parcel):
                    record.parcel_id = table_parcel
                    parcel_source_counts["table"] += 1

                # Parse AFN from description and store in enrichment_data
                # shortcut: a year-dashed instrument (Clallam 2026-1486473) loses its year
                # here; keeping it changes raw_html_hash, the within-job retry key (Codex),
                # so fix it with a legacy-hash copy before changing this.
                afn_match = re.search(r"\b(\d{5,})\b", desc)
                if afn_match:
                    record.enrichment_data["instrument_number"] = afn_match.group(1)
                    if detail_href:
                        record.enrichment_data["detail_href"] = detail_href
                # A plain attribute, not a field: to_dict() (every hash, every saved
                # row) never sees it, so it cannot move identity or reach a Result.
                record._document_href = item.get("attachHref") or None
                # The index's truncated parcel ("Parcel: 1079810..."), from the raw
                # summary: legal_description is only set for some rows and is cut to
                # 200 characters, so the cover-sheet check cannot rely on it (Codex P1).
                _prefix = re.search(r"Parcel:\s*(\d{4,})\.\.\.", f"{summary} {desc}", re.I)
                record._index_parcel_prefix = _prefix.group(1) if _prefix else None
                record._index_text = f"{summary} {desc}"

                record._index_parcels = (_index_parcels(f"{summary} {desc}")
                                         if self.county.lower() == "benton" else [])

                # Parse date
                date_match = re.search(r"(\d{1,2}/\d{1,2}/\d{4})", summary)
                if date_match:
                    record.date_recorded = date_match.group(1)

                # Legal description keywords that appear AFTER party names in the
                # summary cell. Without these as stop markers, the Grantor regex
                # captures "FORD, MICHAEL M ESTSubdivision HIDDEN EST Lot 5..."
                # because probate records often have no Grantee: label.
                # Stop markers shared by both party captures. "Grantee:" is a stop
                # only for the GRANTOR capture; the grantee capture swaps it for
                # "Grantor:" (its own opposite-field boundary). Build both from one
                # body so editing the markers can't desync the two regexes — the
                # old `_LEGAL_STOP[4:]` string slice was a footgun.
                _STOP_BODY = r"Legal[:\s]|Subdivision|Section\s*:|Section\s+\d|Lot\s+\d|Block\s+\d|Parcel[:\s]|Plat\s|Tract\s|$"
                _LEGAL_STOP = r"(?:Grantee:|" + _STOP_BODY + r")"

                # Parse Grantor (from the separator-preserving party_summary so
                # stacked co-owners keep their " / " boundary). Re-run
                # normalize_party_text on the CAPTURED field so the field-boundary
                # delimiter that may trail the value (e.g. a "<br>" between the
                # Grantor and Grantee fields became " / ") is trimmed — without
                # this the value could end in a stray " /" (Codex review).
                grantor_match = re.search(r"Grantor:\s*(.+?)" + _LEGAL_STOP, party_summary, re.DOTALL)
                if grantor_match:
                    record.party_name = normalize_party_text(grantor_match.group(1)).rstrip(",")

                # Parse Grantee
                grantee_match = re.search(r"Grantee:\s*(.+?)(?:Grantor:|" + _STOP_BODY + r")", party_summary, re.DOTALL)
                if grantee_match:
                    grantee = normalize_party_text(grantee_match.group(1)).rstrip(",").rstrip(".")
                    # Strip the recorder's "Workflow Status: ..." processing
                    # boilerplate that some in-progress records append to the
                    # grantee cell (e.g. '... / Workflow Status: "This document is
                    # being processed..."'). Surgical — only this trailing clause;
                    # real party names are left intact.
                    grantee = re.sub(
                        r"\s*/?\s*Workflow\s+Status:.*$", "", grantee,
                        flags=re.IGNORECASE | re.DOTALL,
                    ).rstrip(" ,/").strip()
                    if grantee:
                        record.heirs = grantee

                # Death-certificate party orientation is applied per-record-type in
                # the active_rt == "probate" branch below (via the shared
                # orient_probate_party helper), NOT here — the helper also collapses
                # "ESTATE OF" captions, so it must run only on probate-typed rows
                # after the doc-type filter, never on pre_foreclosure/tax/divorce.

                # Parcel ID — check both summary and description (if not already from table)
                combined = f"{summary} {desc}"
                grant = _GRANT_PARCEL_RE.search(combined) if self.county.lower() == "grant" else None
                if grant:
                    _set_grant_parcel(record, grant.group(1))
                    parcel_source_counts["summary_labeled"] += 1
                elif len(record._index_parcels) > 1:
                    # The recording covers several parcels: the first complete number is not
                    # "the" property (a lis pendens on six parcels was pinned to one, 2026-10).
                    parcel_source_counts["none_yet"] += 1
                elif not record.parcel_id:
                    # Try "Parcel: XXXXX" or "Parcel:XXXXX" pattern first
                    parcel_labeled = re.search(r"[Pp]arcel[:\s]+(\d{4,}\.\d{3,}|\d{5,})", combined)
                    if parcel_labeled:
                        # Reject if Kitsap-style truncation marker follows
                        # the digits (e.g. "Parcel: 43200000080..." — Kitsap
                        # hides the last digits in the results table for
                        # records still in workflow processing).
                        next_chars = combined[parcel_labeled.end():parcel_labeled.end() + 3]
                        if next_chars.startswith("..."):
                            parcel_source_counts["none_yet"] += 1
                        else:
                            record.parcel_id = parcel_labeled.group(1)
                            parcel_source_counts["summary_labeled"] += 1
                    else:
                        # Whitman-style dash-segmented parcel (digit or letter prefix):
                        #   2-0000-44-14-25-3390  (digit-prefixed, 6 segments)
                        #   L-0985-00-00-27-0000  (letter-prefixed, 6 segments)
                        #   8-0800-00-00-0013     (5 segments)
                        # The first-pass digit regex above requires 5+ consecutive
                        # digits, which whitman parcels never have since they max
                        # out at 4 digits per segment.
                        #
                        # Whitman's legal-description field often contains a
                        # TRUNCATED copy of the parcel followed by "..." before
                        # the full parcel appears later in the summary. Walk all
                        # matches and skip any immediately followed by "...".
                        dash_pattern = re.compile(
                            r"[Pp]arcel[:\s]+([A-Z]-\d+(?:-\d+){2,}|\d-\d+(?:-\d+){2,})"
                        )
                        for m in dash_pattern.finditer(combined):
                            tail = combined[m.end():m.end() + 3]
                            if tail.startswith("..."):
                                continue  # truncated — keep scanning
                            record.parcel_id = m.group(1)
                            parcel_source_counts["summary_labeled"] += 1
                            break

                        if not record.parcel_id:
                            # Fallback: any standalone 10+ digit number (not an instrument/year prefix)
                            # Skip this fallback entirely if "Related:" appears in the
                            # text — Kitsap (and others) list related document numbers
                            # there which look like parcels but aren't.
                            if "Related:" in combined or "related:" in combined:
                                parcel_source_counts["none_yet"] += 1
                            else:
                                parcel_match = re.search(r"\b(\d{10,})\b", combined)
                                if parcel_match:
                                    pid = parcel_match.group(1)
                                    # Skip instrument numbers (start with 2024/2025/2026)
                                    if not _looks_like_instrument_year(pid):
                                        record.parcel_id = pid
                                        parcel_source_counts["summary_digit"] += 1
                                    else:
                                        parcel_source_counts["none_yet"] += 1
                                else:
                                    parcel_source_counts["none_yet"] += 1

                # Also store the legal description text — stop before
                # Grantor/Grantee labels and doc type names that follow.
                legal_text = re.search(
                    r"(?:Subdivision|Section[\s:]+\d|Lot|Block|Plat|Tract)\s*.+?(?=\s*(?:Grant(?:or|ee):|Notice\s|Affidavit|Deed|Warranty|Quit\s*Claim|$))",
                    combined, re.IGNORECASE,
                )
                if legal_text and not record.legal_description:
                    record.legal_description = legal_text.group(0).strip()[:200]

                if record.party_name or record.date_recorded:
                    # Filter by the caller-requested record type ONLY. Previously
                    # this loop OR-combined keywords across self.record_types,
                    # so a user asking for "probate" on a ['probate','pre_foreclosure']
                    # connector would get both types mixed. Now active_record_type
                    # is the single-type request from tasks.py (or the first entry
                    # in record_types for legacy probe scripts).
                    active_rt = self.active_record_type
                    if active_rt and active_rt != "all":
                        doc_upper = desc.upper()
                        if active_rt == "divorce":
                            # EagleWeb is a generic keyword connector with no
                            # precise server-side divorce filter, so fail closed
                            # on an ambiguous bare "DISSOLUTION" (keeps corporate/
                            # entity dissolutions out), then keep a real person —
                            # not a court/state — in party_name.
                            if not is_divorce_doc(desc, precise_source=False):
                                continue
                            record.party_name, record.heirs = orient_divorce_party(
                                record.party_name, record.heirs, desc
                            )
                        else:
                            # Phase B: a narrowed selection overrides the full keyword
                            # set (subset of legacy); None = legacy/full.
                            if self._doc_type_keyword_override is not None:
                                kws = self._doc_type_keyword_override
                            else:
                                kws = _DOC_TYPE_MAP.get(active_rt, []) + self._county_keywords
                            if not _doc_type_matches(doc_upper, kws):
                                continue  # Skip non-matching doc types
                            if active_rt == "death_certificate" and _doc_label(desc) not in _DEATH_CERT_LABELS:
                                continue  # e.g. "Affidavit of Death", a TOD deed
                            excludes = _DOC_TYPE_EXCLUDE.get(active_rt, [])
                            if any(neg in doc_upper for neg in excludes):
                                continue  # e.g. "LACK OF PROBATE AFFIDAVIT"
                            if active_rt == "pre_foreclosure":
                                # A doc type that keyword-matched but signals the
                                # foreclosure was cancelled/cured (Discontinuance,
                                # Rescission) or is pure trustee admin (Substitution
                                # of Trustee) is NOT active distress — drop it.
                                # Clallam marks its discontinuances only in the party
                                # cell, so check the raw summary too (before orientation).
                                if is_cancellation_or_admin(desc) or _DISCONTINUANCE_RE.search(summary):
                                    continue
                                # Borrower orientation: an NTS is often indexed with
                                # the trustee company as grantor and the borrower as
                                # grantee. Put the person (homeowner) in party_name;
                                # drop bank-vs-trustee records with no homeowner.
                                oriented = orient_pre_foreclosure_party(
                                    record.party_name, record.heirs
                                )
                                if oriented is None:
                                    continue
                                record.party_name, record.heirs = oriented
                            elif active_rt in ("probate", "death_certificate"):
                                # Death-certificate party orientation via the shared
                                # single-source helper. On a Cert of Death the recorder
                                # indexes the issuing AGENCY/state as grantor with the
                                # decedent as grantee — promote the decedent. No-op when
                                # the grantor is already the decedent. `desc` carries the
                                # doc type (incl. Clallam's abbreviated "TOD") so the
                                # Transfer-On-Death guard (grantor = live owner) fires.
                                record.party_name, record.heirs = orient_probate_party(
                                    record.party_name, record.heirs, desc
                                )
                                if not record.party_name:
                                    continue  # grantor+grantee both agency/empty
                    # Phase 2a: capture the document type so it reaches Result/export.
                    if desc:
                        record.doc_type = desc.strip()[:128]
                    records.append(record)

            _logger.info(
                "Extracted %d records from page — parcel sources: table=%d summary_labeled=%d summary_digit=%d needs_detail_fetch=%d",
                len(records),
                parcel_source_counts["table"],
                parcel_source_counts["summary_labeled"],
                parcel_source_counts["summary_digit"],
                parcel_source_counts["none_yet"],
            )

        except RuntimeError:
            raise  # block/error signal — must fail the job, not return []
        except Exception as exc:
            _logger.warning("Error extracting page: %s", str(exc)[:80])
            self._page_rows_seen = None  # partial page: caller must not treat it as read

        return records

    async def _fetch_parcel_ids_from_details(self, records: list[ScrapedRecord]) -> None:
        """Fetch parcel IDs from EagleWeb detail pages via HTTP (not Playwright).

        Uses concurrent HTTP requests to fetch detail pages — 10x faster than
        clicking through the browser. Extracts parcel IDs from the HTML with regex.
        Does NOT navigate the browser, so pagination state is preserved.
        """
        import asyncio as _asyncio
        import re as _re
        from concurrent.futures import ThreadPoolExecutor

        _PARCEL_PATTERNS = [
            # Dotted format (Spokane: 44042.0202) and plain digits
            _re.compile(r'[Pp]arcel[:\s]*\s*(\d{4,}\.\d{3,}|\d{5,})'),
            # Whitman dash-segmented: 2-0000-44-14-25-3390 or L-0985-00-00-27-0000
            _re.compile(r'[Pp]arcel[:\s]*\s*([A-Z]-\d+(?:-\d+){2,}|\d-\d+(?:-\d+){2,})'),
            _re.compile(r'[Tt]ax\s*(?:[#:]|ID[:\s]|Number[:\s])\s*(\d{4,}\.\d{3,}|\d{5,})'),
            _re.compile(r'APN[:\s]+(\d{4,}\.\d{3,}|\d{5,})'),
        ]
        county_re = _DETAIL_PAGE_PARCEL_RE.get(self.county.lower())
        unread: list[str] = []  # detail pages of such a county that never answered
        _HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0"}

        # Get browser cookies for authenticated session
        cookies = await self.page.context.cookies()
        cookie_dict = {c["name"]: c["value"] for c in cookies}
        base = self.base_url  # pin detail fetches to the portal origin

        def _fetch_county_detail(href: str) -> str | None:
            """The parcel in this county's own format. A page that never answers, or is not
            a filing's page (a login or error page), is reported, not read as "no parcel"."""
            for _attempt in range(settings.MAX_RETRIES):
                try:
                    resp = safe_get(href, same_origin_as=base, require_allowlisted=True,
                                    headers=_HEADERS, cookies=cookie_dict, timeout=20)
                    if resp.status_code == 200:
                        m = county_re.search(resp.text)
                        if m:
                            return m.group(1)
                        if "Recording Date" in resp.text:  # on every filing's page (live 2026-12-29)
                            return None
                except Exception as exc:  # noqa: BLE001 -- retried, then reported below
                    _logger.info("  detail page attempt failed: %s", type(exc).__name__)
            unread.append(href)
            return None

        def _fetch_one(href: str) -> str | None:
            """Fetch a detail page via HTTP and extract parcel ID."""
            try:
                # SSRF-safe: the detail href is scraped from page DOM. safe_get
                # validates (DNS-rebinding aware) and same_origin_as=base ensures
                # the authenticated session cookies are only ever sent to the
                # portal's own origin — never a host injected into the page.
                resp = safe_get(
                    href,
                    same_origin_as=base,
                    require_allowlisted=True,
                    headers=_HEADERS,
                    cookies=cookie_dict,
                    timeout=8,
                )
                if resp.status_code != 200:
                    return None
                text = resp.text

                # Try regex patterns on HTML text
                for pat in _PARCEL_PATTERNS:
                    m = pat.search(text)
                    if m:
                        return m.group(1)

                # Try finding parcel in Legal Description section
                legal_idx = text.find("Legal")
                if legal_idx == -1:
                    legal_idx = text.find("legal")
                if legal_idx > -1:
                    section = text[legal_idx:legal_idx + 1000]
                    m = _re.search(r'\b(\d{10,})\b', section)
                    if m and not _looks_like_instrument_year(m.group(1)):
                        return m.group(1)
            except Exception:
                pass
            return None

        # Run HTTP fetches concurrently (10 at a time)
        found = 0
        items = [(r, r.enrichment_data.get("detail_href", "")) for r in records if r.enrichment_data.get("detail_href")]

        if not items:
            _logger.info("  No detail URLs to fetch")
            return

        loop = _asyncio.get_event_loop()
        with ThreadPoolExecutor(max_workers=10) as executor:
            # Batch in groups of 50 to avoid overwhelming the server
            for batch_start in range(0, len(items), 50):
                batch = items[batch_start:batch_start + 50]
                fetch = _fetch_county_detail if county_re else _fetch_one
                tasks = [loop.run_in_executor(executor, fetch, href) for _, href in batch]
                results_list = await _asyncio.gather(*tasks, return_exceptions=True)

                for (record, _), parcel in zip(batch, results_list, strict=False):
                    if isinstance(parcel, str) and parcel:
                        if self.county.lower() == "grant":
                            _set_grant_parcel(record, parcel)
                        else:
                            record.parcel_id = parcel
                        found += 1

        _logger.info("  Detail pages (HTTP): found %d parcel IDs from %d lookups", found, len(items))
        if unread:
            # Without its page a lead has no parcel, and the run would report fewer leads
            # (or none) as if that were the county's answer.
            raise TransientScrapeError(
                self.county, "EagleWeb", f"{len(unread)} of {len(items)} detail pages could not be read",
                record_type=self.active_record_type)

    async def _next_page_link(self):
        """The enabled Next page link, or None."""
        next_link = self.page.locator("a:has-text('Next'), a:has-text('next'), a:has-text('>>')")
        if await next_link.count() == 0:
            return None
        first = next_link.first
        cls = await first.get_attribute("class") or ""
        return None if "disabled" in cls.lower() else first

    async def _go_next_page(self) -> bool:
        """Click the Next page link if present. A failed or timed-out load raises:
        swallowing it would end paging early and silently."""
        link = await self._next_page_link()
        if link is None:
            return False
        # Wait for the next page to finish loading: a fixed sleep let slow pages be
        # read half-rendered (live 2026-11-12: Clallam/Island rows went missing).
        async with self.page.expect_navigation(wait_until="load", timeout=60_000):
            await link.click()
        return True
