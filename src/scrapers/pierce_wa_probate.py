"""Pierce County, WA — Probate records connector.

Source: ARMS Web (armsweb.co.pierce.wa.us)
Record type: probate

Approach:
  1. Search PROBATE records by date range
  2. Extract records from the results table
  3. Click each row to expand inline detail panel at bottom of page
  4. Read parcel ID from "Legal Descriptions" section in that panel
  5. Batch GIS enrichment for property + mailing addresses
"""

import asyncio
import re
from datetime import datetime
from typing import NoReturn

from bs4 import BeautifulSoup, Tag

from src.api.middleware.security import add_scrape_domain
from src.scrapers.base_scraper import BridgeScraper, ScrapedRecord
from src.scrapers.divorce import orient_divorce_party
from src.scrapers.enrichment.county_gis import batch_enrich_parcels_gis
from src.scrapers.preforeclosure import orient_pre_foreclosure_party
from src.scrapers.probate import orient_probate_party
from src.scrapers.reliability import TransientScrapeError
from src.utils.logger import setup_logger

_logger = setup_logger("scraper.pierce_wa_probate")

# Register approved domains for SSRF allowlist
add_scrape_domain("armsweb.co.pierce.wa.us")

# Page-level render/nav retry (Codex-reconciled). A paginated ARMS page can
# transiently fail to render its "N records found" marker or its Next-page click.
# Retry a couple times with short backoff; if it still fails while MORE pages
# remain, raise TransientScrapeError so the worker re-runs the whole job rather
# than the scraper silently stopping mid-pagination and scoring a PARTIAL scrape
# as a healthy DONE. Never returns [] / stops early on a transient fault.
_PAGE_RETRY_ATTEMPTS = 3                       # 1 initial attempt + 2 retries
_PAGE_RETRY_BACKOFF_MS: tuple[int, ...] = (5_000, 15_000)  # waits between attempts
# After a Next click, ARMS' "load" event can time out even though the POST already
# advanced the results page. We confirm the advance via the page-dropdown
# selectedIndex (polled) and NEVER click Next a second time on an already-advanced
# page — a double click would skip a full results page (silent partial scrape).
_PAGE_ADVANCE_POLLS = 5
_PAGE_ADVANCE_POLL_MS = 1_500
_PAGE_INDEX_JS = """() => {
    const sel = document.getElementById('cphNoMargin_cphNoMargin_OptionsBar1_ItemList');
    return sel ? sel.selectedIndex : -1;
}"""

# Minimum <td> count for a row to be an ARMS results row. The live grid renders 39
# cells per row; 9 is the number _map_row actually needs and is what the row filter
# has always used. It is a WIDTH test on a single row — never a COUNT of rows, which
# is what used to break small result pages.
_ARMS_MIN_ROW_CELLS = 9

# An ARMS instrument number as printed in the results grid (modern rows are 12
# digits, older ones 10+). _map_row reads the same shape off the row, so requiring
# it in the grid signature can never reject a row the parser would have accepted.
_ARMS_INSTRUMENT = re.compile(r"\b(\d{10,12})\b")
# Fallback when the row has no instrument LINK: a bare ARMS instrument is
# "20" + 10 digits. Deliberately tighter than _ARMS_INSTRUMENT so an unrelated
# 10-digit id in a chrome row is not read as an instrument.
_ARMS_INSTRUMENT_BARE = re.compile(r"\b(20\d{10})\b")

# ─── Patterns ─────────────────────────────────────────────────────────────────

_ARMS_HOME = "https://armsweb.co.pierce.wa.us/"
_ARMS_SEARCH = "https://armsweb.co.pierce.wa.us/RealEstate/SearchEntry.aspx"

_PARCEL_10 = re.compile(r"\b(\d{10})\b")
_DATE_PATTERN = re.compile(r"\b(\d{2}/\d{2}/\d{4})\b")
_LEGAL_KEYWORDS = re.compile(
    r"\b(LT|LOT|BLK|BLOCK|SEC|TWNSHP|RNG|ADDN|PLAT|DIV|SHORT PLAT)\b",
    re.IGNORECASE,
)

# ARMS appends "(+)" to a party when more parties share that role than the results
# row shows (e.g. "QUALITY LOAN SERVICE CORP(+)"). It is a UI marker, never part of
# a real name, so strip it before any person/company classification or display.
_ARMS_PLUS = re.compile(r"\s*\(\+\)\s*")


def _strip_arms_plus(value: str | None) -> str | None:
    """Remove the ARMS "(+)" more-parties marker; return None unchanged."""
    if not value:
        return value
    return _ARMS_PLUS.sub(" ", value).strip() or None


# ARMS party-role markers: "[R]" (reverse/primary party) and "[E]" (associated/
# estate party). They label a name — they are NEVER a name themselves. A cell that
# carries only a marker (e.g. an "[E]" with no associated name indexed) must NOT
# become a lead named "[E]".
_ARMS_ROLE_MARKER = re.compile(r"\[(?:R|E)\]", re.IGNORECASE)


def _clean_arms_name(value: str | None) -> str | None:
    """Return a real party name, or None when the value carries no actual name.

    Strips ONLY the ARMS role markers ("[R]", "[E]") and the "(+)" more-parties
    marker (never arbitrary bracketed text — a real name may legitimately contain
    brackets). A value that reduces to no alphabetic character (a bare marker such
    as "[E]", punctuation, or empty) is treated as no-name and returns None.
    """
    if not value:
        return None
    cleaned = _ARMS_ROLE_MARKER.sub(" ", value)
    cleaned = _ARMS_PLUS.sub(" ", cleaned)
    cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
    if not any(c.isalpha() for c in cleaned):
        return None
    return cleaned


class PierceWAARMSScraper(BridgeScraper):
    """Pierce County ARMS Web portal scraper — supports multiple record types.

    Pass record_type to constructor to select which document checkboxes to use.
    """

    # What scrape() needs to prove its result whole (see scrape_complete).
    _grid_rows: frozenset[str] | set[str] = frozenset()
    _parse_failures = 0
    _row_excluded = False  # the row just mapped was dropped on purpose (names no person)
    _detail_failures = 0

    # Maps record_type → (checkbox IDs, label)
    RECORD_TYPE_CONFIG: dict[str, dict] = {
        "probate": {
            "ids": ["226"],
            "label": "PROBATE",
        },
        "pre_foreclosure": {
            "ids": ["187", "188", "146", "324"],  # NOD, Notice of Foreclosure, Lis Pendens, Trustee Sale
            "label": "PRE-FORECLOSURE",
        },
        "divorce": {
            "ids": ["87"],  # DECREE OF DISSOLUTION
            "label": "DIVORCE",
        },
    }

    # ARMS document-type checkbox id → the exact label ARMS prints in the results
    # grid's document-type cell (verified live 2026-09-02 on SearchEntry.aspx).
    # Used to store the REAL recorded document type on pre_foreclosure rows instead
    # of collapsing four distinct filings into one "PRE-FORECLOSURE" label: only a
    # TRUSTEE SALE can ever carry an auction date / default amount (NTS cache
    # match), so the user must be able to tell a Notice of Default or Lis Pendens
    # (no sale scheduled — auction fields are legitimately blank) from a Notice of
    # Trustee Sale. Matched NON-positionally by exact cell text against this closed
    # set, so a grid column shuffle can only fall back, never mislabel.
    ARMS_DOC_TYPE_LABELS: dict[str, str] = {
        "187": "NOTICE OF DEFAULT",
        "188": "NOTICE OF FORECLOSURE",
        "146": "LIS PENDENS",
        "324": "TRUSTEE SALE",
    }

    @classmethod
    def collection_scope(cls, record_type: str):
        """SHOW descriptor — Pierce selects exact ARMS document-type checkboxes."""
        from src.scrapers.doc_scope import CollectionScope, DocTypeItem

        if record_type not in cls.RECORD_TYPE_CONFIG:
            return None
        _LABELS = {
            "probate": ["Probate"],
            "pre_foreclosure": [
                "Notice of Default", "Notice of Foreclosure",
                "Lis Pendens", "Notice of Trustee Sale",
            ],
            "divorce": ["Decree of Dissolution"],
        }
        labels = _LABELS.get(record_type)
        if labels is None:
            return None
        return CollectionScope(
            kind="document_type",
            items=tuple(DocTypeItem(label=lbl, exact=True) for lbl in labels),
            note="Selected by exact recorder document-type checkboxes.",
        )

    def __init__(self, record_type: str = "probate", doc_types: list[str] | None = None):
        super().__init__()
        self._record_type = record_type
        cfg = self.RECORD_TYPE_CONFIG.get(record_type, self.RECORD_TYPE_CONFIG["probate"])
        self.DOC_TYPE_IDS: list[str] = cfg["ids"]
        self.DOC_TYPE_LABEL: str = cfg["label"]
        # Phase 2b/B: narrow to selected canonical doc types' ARMS checkbox IDs when
        # an explicit selection was made (None = legacy full set). FAIL-CLOSED: an
        # explicit selection that can't be mapped (stale config) RAISES rather than
        # silently broadening to the full set — the user must never get types they
        # didn't pick.
        if doc_types is not None and record_type == "pre_foreclosure":
            from src.scrapers.doc_types import canonical_tokens_or_raise
            self.DOC_TYPE_IDS = canonical_tokens_or_raise("pierce", "wa", doc_types)

    async def scrape(self, date_from: str, date_to: str) -> list[ScrapedRecord]:
        _logger.info("Pierce WA %s — scraping %s to %s", self.DOC_TYPE_LABEL, date_from, date_to)

        self.report_stage("connecting")
        await self._accept_disclaimer()
        await self.navigate(_ARMS_SEARCH)
        await self._fill_search_form(date_from, date_to)
        self.report_stage("searching")

        all_records: list[ScrapedRecord] = []
        seen_hashes: set[str] = set()
        page_num = 0
        self._grid_rows, self._parse_failures, self._detail_failures = set(), 0, 0

        while True:
            page_num += 1
            _logger.info("Processing page %d", page_num)

            soup = await self.get_soup_async()
            page_records = self._extract_records(soup)

            new_count = 0
            for record in page_records:
                h = self.make_hash(record.to_dict())
                if h not in seen_hashes:
                    seen_hashes.add(h)
                    record.raw_html_hash = h
                    all_records.append(record)
                    new_count += 1

            _logger.info("Page %d — %d new records (total: %d)", page_num, new_count, len(all_records))

            # Report progress to worker (updates DB for real-time API polling)
            page_total = getattr(self, "_page_total", 0)
            if self.on_progress:
                self.on_progress(page_num, page_total, len(all_records), unit="page")

            # Don't click detail pages during pagination — it breaks page state
            # Parcel IDs will be extracted after all pages are collected

            if not await self._go_to_next_page():
                break

            await self.polite_delay()

        # ── Second pass: extract parcel IDs by clicking each row ──────────
        # Navigate back to page 1 and click through all rows
        needs_parcel = [r for r in all_records if not r.parcel_id and r.enrichment_data]
        if needs_parcel:
            _logger.info("Extracting parcel IDs for %d records via detail pages...", len(needs_parcel))
            # Report phase change so frontend shows "Looking up parcel IDs..."
            if self.on_progress:
                self.on_progress(0, len(needs_parcel), len(all_records), "parcel_lookup", unit="parcel")
            await self._return_to_first_page(page_num)
            await self._fetch_parcels_from_detail(needs_parcel)

        parcels_found = sum(1 for r in all_records if r.parcel_id)
        _logger.info("Parcel IDs found: %d/%d", parcels_found, len(all_records))

        # ── Batch GIS enrichment (50 parcels per API call) ────────────────────
        gis_stats: dict = {"statewide_unreached": 0}
        parcel_records = [r for r in all_records if r.parcel_id and len(r.parcel_id) >= 10]
        _logger.info("Batch GIS enriching %d records with parcel IDs", len(parcel_records))
        if self.on_progress:
            self.on_progress(0, len(parcel_records), len(all_records), "enriching", unit="parcel")
        if parcel_records:
            parcel_ids = [r.parcel_id for r in parcel_records]
            gis_results = batch_enrich_parcels_gis(parcel_ids, "pierce", "WA", stats=gis_stats)
            enriched_count = 0
            for record in parcel_records:
                gis_data = gis_results.get(record.parcel_id)
                if gis_data and gis_data.get("property_address"):
                    record.property_address = gis_data["property_address"]
                    record.mailing_address = gis_data.get("mailing_address") or record.mailing_address
                    if isinstance(record.enrichment_data, dict):
                        record.enrichment_data.update(gis_data)
                    else:
                        record.enrichment_data = gis_data
                    enriched_count += 1
            _logger.info("Batch GIS: %d/%d records enriched with addresses", enriched_count, len(parcel_records))

        _logger.info("Pierce WA %s — complete. %d records", self.DOC_TYPE_LABEL, len(all_records))
        # Whole = as many DIFFERENT grid rows as the portal says exist (rows we chose to drop
        # count), every row readable, every lead with its own instrument for the parcel pass
        # (which keeps one lead per instrument), and no detail page or address lookup failed.
        instruments = {(r.enrichment_data or {}).get("instrument_number") for r in all_records}
        self.scrape_complete = (
            str(getattr(self, "_record_count", "")) == str(len(self._grid_rows))
            and not self._parse_failures and not self._detail_failures
            and None not in instruments and len(instruments) == len(all_records)
            and not gis_stats.get("county_unreached")
            and not gis_stats.get("statewide_unreached"))
        if not self.scrape_complete:
            _logger.info("Pierce WA: not shareable (portal says %s; %d rows seen, %d unreadable; "
                         "%d leads, %d instruments; %d detail failures)",
                         getattr(self, "_record_count", "?"), len(self._grid_rows),
                         self._parse_failures, len(all_records), len(instruments),
                         self._detail_failures)
        return all_records

    # ─── Private helpers ──────────────────────────────────────────────────────

    async def _accept_disclaimer(self) -> None:
        """Navigate to the ARMS home page and accept the terms disclaimer."""
        page = self.page
        await self.navigate(_ARMS_HOME)

        accept_link = page.locator("a:has-text('Click here to acknowledge')")
        try:
            await accept_link.wait_for(timeout=10_000)
            await accept_link.click()
            await page.wait_for_load_state("load")
            _logger.info("Disclaimer accepted")
        except Exception:
            _logger.info("No disclaimer prompt found — may already be accepted")

    async def _fill_search_form(self, date_from: str, date_to: str) -> None:
        """Fill and submit the ARMS Web search form."""
        page = self.page
        await page.wait_for_load_state("load")
        await page.wait_for_timeout(1_000)

        # Type dates into Infragistics WebDateChooser controls
        # These controls require keyboard input — JS .value= doesn't register.
        # ARMS updated the title attribute in 2026 from "mm/dd/yyyy" to
        # "Date Filed From/To, format mm/dd/yyyy", so match by prefix.
        from_input = page.locator('input[title*="Date Filed From"]').first
        await from_input.wait_for(state="visible", timeout=15_000)
        await from_input.click(force=True)
        await page.wait_for_timeout(200)
        await page.keyboard.press("Control+a")
        await page.keyboard.type(date_from, delay=30)
        await page.keyboard.press("Tab")
        await page.wait_for_timeout(300)

        # Click the To date input explicitly (don't rely on Tab order which
        # can skip to a different field if the page re-renders).
        to_input = page.locator('input[title*="Date Filed To"]').first
        await to_input.click(force=True)
        await page.wait_for_timeout(200)
        await page.keyboard.press("Control+a")
        await page.keyboard.type(date_to, delay=30)
        await page.keyboard.press("Tab")
        await page.wait_for_timeout(300)
        _logger.info("Typed date range: %s — %s", date_from, date_to)

        # Check document type checkboxes (configurable per subclass)
        for doc_id in self.DOC_TYPE_IDS:
            cb = page.locator(f"#cphNoMargin_f_dclDocType_{doc_id}")
            await cb.scroll_into_view_if_needed(timeout=5_000)
            await cb.check(timeout=5_000)
            await page.wait_for_timeout(200)
        _logger.info("Checked %d doc types for %s", len(self.DOC_TYPE_IDS), self.DOC_TYPE_LABEL)

        # Submit and wait for results page
        await page.click("#cphNoMargin_SearchButtons1_btnSearch", timeout=10_000)
        try:
            await page.wait_for_url("**/SearchResults**", timeout=30_000)
        except Exception:
            await page.wait_for_timeout(5_000)
        await page.wait_for_load_state("domcontentloaded")
        await page.wait_for_timeout(2_000)

        # Read the "N records found" marker. "0" = genuine empty (search ran);
        # "unknown" = the marker never rendered, i.e. the page never loaded / was
        # blocked, so a missing results table must FAIL the job (see
        # _extract_records) rather than be scored as a healthy 0. If it hasn't
        # rendered yet the page may just be slow — re-wait and re-read a couple
        # times before accepting "unknown". No page.reload(): this is an ASP.NET
        # POST result; reloading triggers a form-resubmit prompt and loses state.
        _count_js = r"""() => {
            const m = document.body.innerText.match(/(\d+) records found/);
            return m ? m[1] : 'unknown';
        }"""
        record_count = await page.evaluate(_count_js)
        for attempt in range(1, _PAGE_RETRY_ATTEMPTS):
            if record_count != "unknown":
                break
            wait_ms = _PAGE_RETRY_BACKOFF_MS[min(attempt - 1, len(_PAGE_RETRY_BACKOFF_MS) - 1)]
            _logger.warning(
                "Record-count marker not rendered (attempt %d/%d) — waiting %dms, re-reading",
                attempt, _PAGE_RETRY_ATTEMPTS, wait_ms,
            )
            await page.wait_for_timeout(wait_ms)
            record_count = await page.evaluate(_count_js)
        self._record_count = record_count
        _logger.info("Search: %s records found", record_count)

        # Detect total pages from the page dropdown
        page_total = await page.evaluate("""() => {
            const sel = document.getElementById('cphNoMargin_cphNoMargin_OptionsBar1_ItemList');
            return sel ? sel.options.length : 1;
        }""")
        self._page_total = page_total
        _logger.info("Total pages: %d", page_total)

    async def _page_index(self) -> int:
        """The results dropdown's selectedIndex (0 = page 1), or -1 if it is absent."""
        try:
            return int(await self.page.evaluate(_PAGE_INDEX_JS))
        except Exception:
            return -1

    async def _return_to_first_page(self, pages_walked: int) -> None:
        """Put the results grid back on page 1 before the parcel pass.

        The parcel pass walks forward from wherever the grid is. Starting on the last
        page would skip every earlier page's parcels (and the address enrichment that
        needs them) while the run still finished as a success, so a reset we cannot
        confirm raises TransientScrapeError and the worker retries the run.
        """
        if pages_walked <= 1:
            return  # never left page 1
        last_exc: Exception | None = None
        try:
            await self.page.locator("#OptionsBar1_imgFirst").click(timeout=5_000)
        except Exception as exc:
            last_exc = exc  # ARMS can apply the postback after the click wait gave up
        for _ in range(_PAGE_ADVANCE_POLLS):
            if await self._page_index() == 0:
                await self.page.wait_for_timeout(1_000)
                return
            await self.page.wait_for_timeout(_PAGE_ADVANCE_POLL_MS)
        if await self._page_index() == 0:  # landed during the last wait
            return
        raise TransientScrapeError(
            "pierce", "arms",
            "could not return to results page 1 for the parcel pass "
            "(prevented a silent partial parcel lookup)",
            record_type=self._record_type,
            context=last_exc,
        ) from last_exc

    async def _go_to_next_page(self) -> bool:
        """Advance to the next results page.

        Returns False ONLY when this is genuinely the last page (no Next button, or
        the page dropdown says we are on the last option). A transient nav failure
        while MORE pages remain is retried and then RAISES TransientScrapeError —
        never a silent ``return False``, which would stop pagination early and score
        a PARTIAL scrape as a healthy DONE (Codex catch).

        Advance is confirmed via the page-dropdown ``selectedIndex``, NOT the
        "load" event — ARMS' load can time out even after the POST already advanced
        the page. We re-check the index before every click and treat an
        already-moved page as success, so a click whose wait raised is never
        double-issued — a second click would skip a whole results page (Codex P1).
        """
        page = self.page
        # ARMS uses input[type=image] with title="Next" for pagination
        next_btn = page.locator("#OptionsBar1_imgNext")
        if await next_btn.count() == 0:
            next_btn = page.locator("input[title='Next']").first
        if await next_btn.count() == 0:
            _logger.info("No next button — last page")
            return False

        _page_index = self._page_index

        start_idx = await _page_index()
        opts_len = await page.evaluate("""() => {
            const sel = document.getElementById('cphNoMargin_cphNoMargin_OptionsBar1_ItemList');
            return sel ? sel.options.length : 1;
        }""")
        # Positive last-page confirmation only: dropdown readable AND on the last
        # option → genuinely done, not a failure.
        if start_idx >= 0 and start_idx >= opts_len - 1:
            _logger.info("Last page reached")
            return False
        # A Next control exists but the page-index dropdown did not render
        # (start_idx == -1): we CANNOT prove this is the last page. Treat it as a
        # transient render failure (the worker retries the whole job) instead of
        # silently stopping mid-pagination and under-delivering (Codex P2). A
        # genuine single-page result renders a 1-option dropdown (index 0, caught
        # above), so this only fires on a real render glitch with more pages behind.
        if start_idx < 0:
            raise TransientScrapeError(
                "pierce", "arms",
                "next control present but page-index dropdown did not render — "
                "cannot confirm last page (prevented a silent partial scrape)",
                record_type=self._record_type,
            )

        last_exc: Exception | None = None
        for attempt in range(1, _PAGE_RETRY_ATTEMPTS + 1):
            # Never click if the page already advanced (a prior attempt's click may
            # have landed even though its wait raised) — re-clicking skips a page.
            if await _page_index() > start_idx:
                break
            try:
                await next_btn.click(timeout=5_000)
            except Exception as exc:
                last_exc = exc
                _logger.warning(
                    "Next-page click attempt %d/%d failed: %s",
                    attempt, _PAGE_RETRY_ATTEMPTS, str(exc)[:80],
                )
            # Confirm the advance via the dropdown index, not the load event.
            for _ in range(_PAGE_ADVANCE_POLLS):
                await page.wait_for_timeout(_PAGE_ADVANCE_POLL_MS)
                if await _page_index() > start_idx:
                    break
            if await _page_index() > start_idx:
                break
            if attempt < _PAGE_RETRY_ATTEMPTS:
                wait_ms = _PAGE_RETRY_BACKOFF_MS[
                    min(attempt - 1, len(_PAGE_RETRY_BACKOFF_MS) - 1)
                ]
                await page.wait_for_timeout(wait_ms)

        if await _page_index() > start_idx:
            try:
                await page.wait_for_load_state("load")
            except Exception:
                pass  # index already confirms the advance; load-settle is best-effort
            await page.wait_for_timeout(2_000)
            _logger.info("Navigated to next page")
            return True

        raise TransientScrapeError(
            "pierce", "arms",
            "next-page navigation did not advance while more result pages remain "
            "(prevented a silent partial scrape)",
            record_type=self._record_type,
            page=getattr(self, "_page_total", None),
            context=last_exc,
        ) from last_exc  # the message names only its type (P0-04); the traceback keeps it

    async def _fetch_parcels_from_detail(self, records: list[ScrapedRecord]) -> None:
        """Extract parcel IDs from the Legal Description tab on each detail page.

        For each results page:
        1. Click first instrument to enter detail view
        2. Iterate ALL instruments via the dropdown selector
        3. Click Legal Description tab → read "Parcel Id:" value
        4. Go back to results, advance to next page, repeat
        """
        page = self.page

        # Build map: instrument number → record
        inst_map: dict[str, ScrapedRecord] = {}
        for rec in records:
            inst = (rec.enrichment_data or {}).get("instrument_number")
            if inst:
                inst_map[inst] = rec

        if not inst_map:
            return

        found = 0
        option_failures = 0
        late = verified = 0  # pending filings whose page never showed them / did
        unlabelled = 0  # no parcel, and no visibly blank "Parcel Id:": perhaps not loaded
        attempted: set[str] = set()
        page_num = 0

        while True:
            page_num += 1

            # Click first instrument link on results page to enter detail view
            first_inst = await page.evaluate(r"""() => {
                const cells = document.querySelectorAll('td.fauxDetailLink');
                for (const c of cells) {
                    if (/^\d{10,12}$/.test(c.textContent.trim())) return c.textContent.trim();
                }
                return null;
            }""")

            # A page without a detail link cannot be read here; it is skipped, and the
            # coverage check after the loop fails the run if it held a pending row.
            # Any other navigation failure raises: leaving the pass early would deliver
            # the remaining rows without parcels while the run still reports DONE.
            if first_inst:
                try:
                    await page.locator(f"td.fauxDetailLink:has-text('{first_inst}')").first.click(timeout=5_000)
                    await page.wait_for_load_state("load")
                    await page.wait_for_timeout(500)
                except Exception as exc:
                    self._parcel_pass_failed(page_num, "could not open the detail view", exc)

                # Get instrument dropdown options
                inst_select = page.locator("#cphNoMargin_OptionsBar1_ItemList")
                options = await inst_select.evaluate(
                    """el => Array.from(el.options).map(o => ({v: o.value, t: o.text.trim()}))"""
                )

                options.sort(key=lambda o: o["t"] != first_inst)  # the one on screen first
                for opt in options:
                    attempted.add(opt["t"])
                    try:
                        # A selection reloads the whole page, sometimes late: only a page
                        # showing this filing's own instrument number is read. The one just
                        # opened is never selected again.
                        if opt["t"] != first_inst:
                            await inst_select.select_option(value=opt["v"], timeout=3_000)
                        parcel_id = await self._read_parcel(opt["t"])
                        if parcel_id == _NOT_LANDED:
                            parcel_id = None
                            late += opt["t"] in inst_map
                        elif opt["t"] in inst_map:
                            verified += 1
                        if parcel_id is None:
                            unlabelled += 1

                        if parcel_id and parcel_id.strip():
                            target = inst_map.get(opt["t"])
                            if target and not target.parcel_id:
                                target.parcel_id = parcel_id.strip()
                                found += 1
                                if found <= 3 or found % 10 == 0:
                                    _logger.info("  %s → parcel %s", opt["t"], target.parcel_id)
                                if self.on_progress:
                                    self.on_progress(found, len(inst_map), None, "parcel_lookup", unit="parcel")

                    except Exception:
                        option_failures += 1  # this row stays without a parcel

                # Back to results
                try:
                    await page.locator("a:has-text('Back to Results')").first.click(timeout=5_000)
                    await page.wait_for_load_state("load")
                    await page.wait_for_timeout(1_000)
                except Exception as exc:
                    self._parcel_pass_failed(page_num, "could not return to the results", exc)

            if inst_map.keys() <= attempted:
                break  # every pending row was looked up; later pages need nothing

            # Same confirmed advance as the main pass: False only on the real last page,
            # TransientScrapeError when more pages remain but the page did not move.
            if not await self._go_to_next_page():
                break

        _logger.info("  Detail pages: %d parcel IDs found across %d pages", found, page_num)
        unreached = len(inst_map.keys() - attempted)
        if unreached:
            self._parcel_pass_failed(page_num, f"{unreached} pending row(s) never reached")
        tried = len(inst_map.keys() & attempted)
        if tried and not verified:
            # Every lead would silently lose its parcel: the portal, or its page, changed.
            self._parcel_pass_failed(page_num, f"none of {tried} filings ever opened")
        self._detail_failures = option_failures + unlabelled
        if late:
            _logger.warning("  Detail pages: %d filing(s) never opened; those rows have no "
                            "parcel", late)
        if option_failures:
            _logger.warning("  Detail pages: %d instrument(s) could not be read; those rows "
                            "have no parcel", option_failures)

    async def _read_parcel(self, inst: str) -> str | None:
        """Filing ``inst``'s parcel: digits, "" when its field is blank, None when its page has
        no such field, _NOT_LANDED when the page never showed this filing."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _LANDING_POLLS * 0.2
        found, matched, clicked, after = _NOT_LANDED, False, False, 0
        while (left := deadline - loop.time()) > 0:
            try:  # one call checks the filing and reads it: a reload cannot come in between.
                # A reload the portal never answers blocks evaluate, hence the bound.
                found = await asyncio.wait_for(self.page.evaluate(_READ_PARCEL_JS, inst), left)
            except Exception:  # the page is being replaced, or never was: look again
                found = _NOT_LANDED
            if found and found != _NOT_LANDED:
                return found
            if found != _NOT_LANDED:  # this filing, with no parcel ("" or no field) yet
                matched = True
                if not clicked:  # perhaps filled in only on its tab, and late
                    clicked = True
                    if (left := deadline - loop.time()) > 0:
                        await self.page.locator(_LEGAL_TAB).first.click(timeout=left * 1000)
                    continue
                after += 1
                if after > _FIELD_POLLS:
                    return found
            await self.page.wait_for_timeout(min(200, max(0, deadline - loop.time()) * 1000))
        # Out of time: "" is only ever confirmed above, after the whole field wait.
        return None if matched else _NOT_LANDED

    def _parcel_pass_failed(self, page_num: int, what: str,
                            exc: Exception | None = None) -> NoReturn:
        raise TransientScrapeError(
            "pierce", "arms",
            f"parcel pass: {what} on results page {page_num} "
            "(prevented a silent partial parcel lookup)",
            record_type=self._record_type,
            page=page_num,
            context=exc,
        ) from exc

    @staticmethod
    def _own_rows(table: Tag) -> list[Tag]:
        """Rows this table owns directly.

        ``find_all("tr")`` is recursive, so a WRAPPER table reports every row of
        the grid nested inside it and would be tested — and could be picked —
        before the grid itself. Scoping to the nearest enclosing table keeps the
        shape test honest (Codex).
        """
        return [r for r in table.find_all("tr") if r.find_parent("table") is table]

    @classmethod
    def _is_grid_row(cls, row: Tag) -> bool:
        """A row wide enough to be an ARMS results row, numbered like one."""
        cells = row.find_all("td")
        if len(cells) < _ARMS_MIN_ROW_CELLS:
            return False
        return cells[0].get_text(strip=True).isdigit()

    @staticmethod
    def _row_instrument(cells: list[Tag], texts: list[str]) -> str | None:
        """The ARMS instrument number for a results row, or None.

        Preferred source is the clickable link (12 digits on modern rows, 10+ on
        old ones); the fallback is a bare ``20`` + 10 digits anywhere in the row.
        SINGLE SOURCE OF TRUTH: ``_is_grid_signature_row`` calls this too, so the
        signature used to PICK the grid accepts exactly the rows ``_map_row``
        can parse — no more (a chrome row carrying an unrelated 10-digit id is
        rejected, so it cannot be mistaken for the grid and silently yield []) and
        no fewer (a row the parser would have accepted can never fail the
        signature and lose the whole grid) — Codex.
        """
        for c in cells:
            for link in c.find_all("a"):
                link_text = link.get_text(strip=True)
                m = _ARMS_INSTRUMENT.match(link_text)
                if m and len(link_text) >= 10:
                    return m.group(1)
        for text in texts:
            m = _ARMS_INSTRUMENT_BARE.search(text)
            if m:
                return m.group(1)
        return None

    @classmethod
    def _is_grid_signature_row(cls, row: Tag) -> bool:
        """``_is_grid_row`` plus a recorded date AND an instrument number — the
        signature used to PICK the grid.

        Width and a leading row number alone are not enough. If a chrome/status
        table on a blocked page matched, the grid would be "found", every row
        would fail to map, and ``_extract_records`` would return ``[]`` — scoring
        a blocked page as a healthy zero, which is exactly the failure the raise
        below exists to prevent (Codex P1). The instrument number is resolved
        through ``_row_instrument``, the SAME function ``_map_row`` uses, so this
        accepts precisely the rows the parser can read.
        """
        if not cls._is_grid_row(row):
            return False
        # Skip cells[0]: that is the row number, and on a very large result set it
        # could itself be 10+ digits and satisfy the instrument test on its own.
        cells = row.find_all("td")[1:]
        texts = [c.get_text(" ", strip=True) for c in cells]
        if not _DATE_PATTERN.search(" ".join(texts)):
            return False
        return cls._row_instrument(cells, texts) is not None

    def _extract_records(self, soup: BeautifulSoup) -> list[ScrapedRecord]:
        """Extract records from the ARMS results table."""
        # The grid carries no id or class, so it is identified by ROW SHAPE — never
        # by a row COUNT. The previous `len(rows) < 5` guard rejected the grid
        # whenever a page held 1-3 records: a whole search that small, or the LAST
        # page of a multi-page search when the remainder was 1-3. The grid then
        # looked "missing", which raised below and failed the entire job even
        # though 9 of 10 pages had scraped fine (Test 11).
        data_table = None
        for t in soup.find_all("table"):
            if any(self._is_grid_signature_row(r) for r in self._own_rows(t)):
                data_table = t
                break

        if data_table is None:
            # Genuine empty day ("0 records found") legitimately has no table →
            # return []. But if the record-count marker never rendered ("unknown"),
            # the search page never loaded / was blocked — fail loud so the job
            # isn't scored as a healthy 0-record success.
            count = getattr(self, "_record_count", "unknown")
            if count == "0":
                _logger.info("No results table — '0 records found' marker present (genuine empty)")
                return []
            raise TransientScrapeError(
                "pierce", "arms",
                f"results table missing and record-count marker is {count!r} "
                "(not '0') — search page never loaded / blocked / errored",
                record_type=self._record_type,
            )

        records: list[ScrapedRecord] = []
        for row in self._own_rows(data_table):
            if not self._is_grid_row(row):
                continue  # header / spacer / nested chrome
            self._grid_rows |= {row.get_text("|", strip=True)}
            self._row_excluded = False
            record = self._map_row(row.find_all("td"))
            if record:
                records.append(record)
            elif not self._row_excluded:
                self._parse_failures += 1  # unreadable, not a row we chose to drop

        return records

    def _map_row(self, cells: list[Tag]) -> ScrapedRecord | None:
        """Parse a single table row into a ScrapedRecord."""
        all_texts = []
        for c in cells:
            text = self.clean(c.get_text(separator=" ", strip=True))
            if text:
                all_texts.append(text)

        if not all_texts:
            return None

        record = ScrapedRecord()

        inst = self._row_instrument(cells, all_texts)
        if inst:
            record.enrichment_data = {"instrument_number": inst}

        # Date — must be valid MM/DD/YYYY
        for text in all_texts:
            m = _DATE_PATTERN.search(text)
            if m:
                date_str = m.group(1)
                month, day, year = date_str.split("/")
                if 1 <= int(month) <= 12 and 1 <= int(day) <= 31 and 1980 <= int(year) <= 2030:
                    record.date_recorded = date_str
                    break

        # Name — contains [R] and/or [E] markers
        for c in cells:
            cell_text = c.get_text(separator="|", strip=True)
            if "[R]" in cell_text or "[E]" in cell_text:
                record.party_name, record.heirs = self._parse_name_cell(c)
                if self._record_type == "divorce":
                    # ARMS checkbox 87 already constrains the search to DECREE OF
                    # DISSOLUTION (precise), so no doc-type re-filter is needed.
                    # Both spouses are valid leads; only correct the case where a
                    # court/state landed in the [R] (party_name) slot. No-op when
                    # it is already a person.
                    record.party_name, record.heirs = orient_divorce_party(
                        record.party_name, record.heirs, self.DOC_TYPE_LABEL
                    )
                elif self._record_type == "pre_foreclosure":
                    # ARMS indexes a Notice of Trustee Sale with the TRUSTEE /
                    # beneficiary as the [R] party and the borrower as [E] (or the
                    # reverse) — so the raw [R] is frequently a company
                    # ("TRUSTEE CORPS", "QUALITY LOAN SERVICE CORP"), not the
                    # distressed homeowner. Strip the ARMS "(+)" more-parties marker
                    # first (it is never part of a name), then orient so the PERSON
                    # becomes party_name and the company context moves to heirs.
                    # orient returns None only when NEITHER visible role carries a
                    # natural person — observed: bank-vs-bank, trustee-vs-commercial-LLC,
                    # or a parse-junk "[E]" cell. That is the SAME drop-if-no-person
                    # contract King already applies (no homeowner = not a lead). When a
                    # person exists it is always present in [R] or [E] (never only
                    # behind "(+)"), so no real homeowner is lost — verified live.
                    party = _strip_arms_plus(record.party_name)
                    heirs = _strip_arms_plus(record.heirs)
                    oriented = orient_pre_foreclosure_party(party, heirs)
                    if oriented is None:
                        self._row_excluded = bool(party or heirs)
                        # No person on either visible role — log (never silent) so a
                        # systematic borrower-behind-"(+)" loss is observable.
                        # P0-04: which roles were present, not the names.
                        _logger.info(
                            "pre_foreclosure: no person party — [R] %s, [E] %s (dropped)",
                            "set" if party else "empty", "set" if heirs else "empty",
                        )
                        record.party_name = None  # dropped by the party-name guard below
                    else:
                        record.party_name, record.heirs = oriented
                elif self._record_type == "probate":
                    # Probate: ARMS indexes the decedent/estate as [R] (party_name)
                    # and the heir/personal-rep as [E] (heirs). Route through the
                    # shared probate orientation so a Certificate-of-Death filing
                    # agency ("STATE OF WASHINGTON, DEPT OF HEALTH") in the [R] slot
                    # is stripped and a person-like [E] promoted — the SAME rule the
                    # other probate scrapers use. Strip the "(+)" marker first. A
                    # no-op for the common case where [R] is already the decedent;
                    # (None, None) when neither role is a real person -> dropped by
                    # the party-name guard below.
                    party = _strip_arms_plus(record.party_name)
                    heirs = _strip_arms_plus(record.heirs)
                    record.party_name, record.heirs = orient_probate_party(
                        party, heirs, self.DOC_TYPE_LABEL
                    )
                    self._row_excluded = bool(party or heirs) and not record.party_name
                break

        # Legal description
        for text in all_texts:
            if _LEGAL_KEYWORDS.search(text) and text != record.party_name:
                record.legal_description = text
                break

        # Don't extract parcel IDs from inline legal description text —
        # 10-digit numbers there are often Remarks or subdivision codes,
        # not real parcel IDs. Real parcel IDs come from the detail page
        # "Parcel Id:" field (fetched in _fetch_parcels_from_detail).

        # Require valid date + party name
        if not record.date_recorded or not record.party_name:
            self._row_excluded = self._row_excluded and _is_calendar_date(record.date_recorded)
            return None

        # Skip garbage
        if len(record.party_name) > 200:
            return None
        junk = ["Page 1", "Sort By", "New Search", "Criteria:", "records found",
                "Select All", "#ImageItem", "SelectInstrument", "#Boo"]
        if any(kw in record.party_name for kw in junk):
            return None

        # The search was filtered to this connector's document-type checkboxes, so
        # the configured label is always a CORRECT doc type. For pre_foreclosure
        # (four distinct filings behind one label) prefer the exact ARMS document
        # type the grid prints for the row, matched non-positionally against the
        # closed set of labels for the checked boxes; anything else keeps the
        # category label (never a guess from an unrecognised cell).
        record.doc_type = self._grid_doc_type(cells) or self.DOC_TYPE_LABEL

        return record

    def _grid_doc_type(self, cells: list[Tag]) -> str | None:
        """The row's exact ARMS document-type label, or None.

        pre_foreclosure only: returns the first cell whose cleaned text is exactly
        one of ARMS_DOC_TYPE_LABELS for the checkbox ids this run searched
        (self.DOC_TYPE_IDS — honours an explicit doc_types narrowing). A row can
        only ever be one of the searched types, so an exact hit is authoritative;
        a partial/unknown cell never matches.
        """
        if self._record_type != "pre_foreclosure":
            return None
        wanted = {
            self.ARMS_DOC_TYPE_LABELS[i] for i in self.DOC_TYPE_IDS if i in self.ARMS_DOC_TYPE_LABELS
        }
        if not wanted:
            return None
        for c in cells:
            text = (self.clean(c.get_text(separator=" ", strip=True)) or "").upper()
            if text in wanted:
                return text
        return None

    @staticmethod
    def _parse_name_cell(cell: Tag) -> tuple[str | None, str | None]:
        """Parse the Name/Associated Name cell into (party_name, heirs)."""
        text_parts = []
        for child in cell.children:
            if isinstance(child, Tag):
                text_parts.append(child.get_text(strip=True))
            elif isinstance(child, str):
                stripped = child.strip()
                if stripped:
                    text_parts.append(stripped)

        full_text = " ".join(text_parts)
        party_name = None
        heirs = None

        # ``.*?`` (not ``.+?``) so an EMPTY [R] slot ("[R] [E] JONES") captures ""
        # rather than greedily swallowing the following "[E] JONES" — otherwise the
        # associated [E] party would be promoted into party_name (Codex).
        r_match = re.search(r"\[R\]\s*(.*?)(?=\s*\[E\]|$)", full_text)
        if r_match:
            party_name = r_match.group(1).strip()

        e_match = re.search(r"\[E\]\s*(.+?)$", full_text)
        if e_match:
            heirs = e_match.group(1).strip()

        if not party_name and not heirs:
            party_name = full_text.strip() or None

        # Reject bare role markers / no-name residue ("[E]" alone must not become a
        # lead). _clean_arms_name returns None when only markers/punctuation remain.
        return _clean_arms_name(party_name), _clean_arms_name(heirs)


# ─── Record-type-pinned subclasses ───────────────────────────────────────────
# These were previously bare aliases to PierceWAARMSScraper (which defaults to
# record_type="probate"), so PierceWAPreForeclosureScraper() with no args
# actually scraped probate. They are now thin subclasses that pin the correct
# default record_type so the name matches the behavior.
#
# Production is unaffected: the live Pierce connector points at the base class
# PierceWAARMSScraper (migration 010) and the worker passes record_type/doc_types
# explicitly (src/workers/tasks.py). Alembic migrations 001/010 reference these
# names as string literals (getattr / SQL), so the names must keep existing as
# importable module attributes — subclasses preserve that.
#
# Signatures mirror the base constructor (record_type, doc_types) so inspect.
# signature() in _run_scraper still sees both and forwards an explicit doc-type
# selection (Pierce's ARMS checkbox narrowing).
# ── the "Parcel Id:" field of a filing's Legal Description tab ──
# Every detail page prints its own instrument number (seen live 2026-12-11); the parcel is in
# the page's HTML on load. ARMS changed the label from <td> to <th> in 2026; the value is the
# next sibling (td or th), or the parent's next cell.
_NOT_LANDED = "~"
_LANDING_POLLS = 50  # x 200 ms
_FIELD_POLLS = 10  # x 200 ms: a page of this filing without the field yet
_LEGAL_TAB = "span:has-text('Legal Description')"
_INSTRUMENT_ID = "ctl00_cphNoMargin_f_oprTab_tmpl0_documentInfoList_ctl00_txtInstrumentNo"
_READ_PARCEL_JS = "inst => {" + f"""
    const shown = document.getElementById('{_INSTRUMENT_ID}');""" + r"""
    if (!shown || shown.textContent.trim() !== inst) return '~';
    const labels = [...document.querySelectorAll('td, th, span')]
        .filter(el => /^Parcel\s*Id:?$/i.test(el.textContent.trim()));
    const text = el => el ? el.textContent.trim() : '';
    const below = el => el.parentElement && el.parentElement.nextElementSibling;
    let blank = false;
    for (const el of labels) {
        const beside = el.nextElementSibling;
        let val = text(beside);
        if (beside && el.offsetParent !== null && !val) blank = true;  // hidden: open its tab
        if (val.length < 6 && below(el)) val = text(below(el));
        if (/^\d{6,}$/.test(val)) return val;
    }
    return blank ? '' : null;
}"""


def _is_calendar_date(text: str | None) -> bool:
    try:
        return bool(datetime.strptime(text or "", "%m/%d/%Y"))
    except ValueError:
        return False


class PierceWAProbateScraper(PierceWAARMSScraper):
    def __init__(self, record_type: str = "probate", doc_types: list[str] | None = None):
        super().__init__(record_type=record_type, doc_types=doc_types)


class PierceWAPreForeclosureScraper(PierceWAARMSScraper):
    def __init__(self, record_type: str = "pre_foreclosure", doc_types: list[str] | None = None):
        super().__init__(record_type=record_type, doc_types=doc_types)


class PierceWADivorceScraper(PierceWAARMSScraper):
    def __init__(self, record_type: str = "divorce", doc_types: list[str] | None = None):
        super().__init__(record_type=record_type, doc_types=doc_types)
