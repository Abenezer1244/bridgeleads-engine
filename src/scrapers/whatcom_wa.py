"""Whatcom County (WA) — Helion "Digital Research Room" recording portal.

Portal: https://recording.whatcomcounty.us/
Platform: Helion Digital Research Room (ASP.NET MVC)

Flow:
1. Navigate to home → click "I Agree" disclaimer
2. Navigate to /?mode=Advanced (advanced search form)
3. Fill RecordingDateStart / RecordingDateEnd
4. Click Search
5. Parse .search-result div cards directly — APN is embedded in the
   card text as "APN# Assessor Parcel # 4001234567890000" (just "APN# 4001..."
   before December 2026; 16 plain digits, matches WA statewide ORIG_PARCEL_ID
   directly, no formatter needed)
6. Filter by doc-type keyword client-side (same approach as Clark)
7. Paginate via "Next 50" link

Whatcom's result cards include GRANTOR, GRANTEE, Doc Type, date, and
APN all inline — no HTTP detail fetch needed, unlike Thurston/Spokane.
"""

import re
from datetime import datetime

from src.api.middleware.security import add_scrape_domain
from src.scrapers.base_scraper import BridgeScraper, ScrapedRecord, chunk_windows
from src.scrapers.divorce import is_divorce_doc, orient_divorce_party
from src.scrapers.preforeclosure import (
    is_cancellation_or_admin,
    orient_pre_foreclosure_party,
)
from src.scrapers.probate import orient_probate_party
from src.scrapers.reliability import TransientScrapeError, detect_block
from src.utils.celery_limits import reraise_time_limit
from src.utils.logger import setup_logger

_logger = setup_logger("scraper.whatcom_wa")

_BASE_URL = "https://recording.whatcomcounty.us/"
_ADVANCED_URL = "https://recording.whatcomcounty.us/?mode=Advanced"

# Whatcom uses the same doc-type terminology as Clark's LandmarkWeb
_DOC_TYPE_KEYWORDS = {
    "probate": [
        "DEATH CERTIFICATE", "LACK OF PROBATE", "TRANSFER ON DEATH",
        "WILL", "LETTERS TESTAMENTARY", "LETTERS OF ADMINISTRATION",
        "PERSONAL REPRESENTATIVE", "AFFIDAVIT OF HEIRSHIP",
    ],
    "pre_foreclosure": [
        "NOTICE OF TRUSTEE SALE", "TRUSTEE SALE", "LIS PENDENS", "NOTICE OF DEFAULT",
        "NOTICE OF FORECLOSURE", "FORECLOSURE",
    ],
    "tax_delinquent": [
        "TAX LIEN", "CERTIFICATE OF DELINQUENCY", "CERTIFICATE OF SALE",
        "FEDERAL TAX LIEN",
    ],
    # NOTE: the divorce path does NOT use these keywords — _extract_page delegates
    # divorce classification entirely to divorce.is_divorce_doc (which rejects
    # corporate/entity dissolutions and bare separations). This entry is retained
    # only so __init__'s self._keywords build does not KeyError for divorce.
    "divorce": ["DISSOLUTION", "DIVORCE"],
}

add_scrape_domain("recording.whatcomcounty.us")

_APN_RE = re.compile(r"APN#\s*(?:Assessor Parcel\s*#\s*)?(\d{10,})", re.IGNORECASE)
# A parcel number printed under the APN# label in ANY layout: proof the card carries one.
_APN_PRINTED_RE = re.compile(r"APN#\D{0,60}\d{10,}", re.IGNORECASE)
_UNREAD_PARCEL_WARNING = ("Some Whatcom County filings were left out: they print a parcel number in a layout "
                          "we could not read.")


class WhatcomWAScraper(BridgeScraper):
    """Whatcom County Helion recording portal scraper."""

    @classmethod
    def collection_scope(cls, record_type: str):
        """SHOW descriptor — Whatcom (Helion) filters results by keyword."""
        from src.scrapers.doc_scope import from_keyword_map

        return from_keyword_map(_DOC_TYPE_KEYWORDS, record_type)

    def __init__(self, record_type: str = "probate", doc_types: list[str] | None = None):
        super().__init__()
        self.scrape_warnings: list[str] = []
        self._record_type = record_type
        self._keywords = [
            k.upper() for k in _DOC_TYPE_KEYWORDS.get(record_type, _DOC_TYPE_KEYWORDS["probate"])
        ]
        # Phase B: narrow the client-side keyword filter to an explicit pre-foreclosure
        # selection. Whatcom is the ONLY keyword family exposing BOTH `foreclosure` and
        # `notice_of_foreclosure`, and "FORECLOSURE" substring-matches "NOTICE OF
        # FORECLOSURE" — so an explicit selection matches by EXACT canonical
        # normalization (self._selected_canonical) instead of substring keywords, to
        # avoid leaking a deselected type (Codex High). None = legacy/full;
        # unmappable/empty raises (fail-closed).
        self._selected_canonical: set[str] | None = None
        if doc_types is not None and record_type == "pre_foreclosure":
            from src.scrapers.doc_types import canonical_tokens_or_raise
            selected = list(dict.fromkeys(doc_types))
            # canonical_tokens_or_raise validates the selection (raises on
            # empty/unmappable) even though we match by canonical token below.
            canonical_tokens_or_raise("whatcom", "wa", selected)
            self._selected_canonical = set(selected)

    async def scrape(self, date_from: str, date_to: str) -> list[ScrapedRecord]:
        start = datetime.strptime(date_from, "%m/%d/%Y")
        end = datetime.strptime(date_to, "%m/%d/%Y")
        chunk_days = 30

        _logger.info(
            "Whatcom WA %s — %s to %s",
            self._record_type, date_from, date_to,
        )

        await self.navigate(_BASE_URL)
        await self._accept_disclaimer()

        all_records: list[ScrapedRecord] = []
        seen: set[str] = set()
        # Announce the size of the job before the long silent part, and count only
        # chunks that actually COMPLETED. The denominator is the ceiling of the
        # span because the loop steps by chunk_days until it reaches `end`.
        _windows = chunk_windows(start, end, chunk_days)
        _total_chunks = len(_windows)
        _chunks_done = 0
        self.report_stage("searching")
        # Say how big the job is before the long silent part, AFTER the startup
        # stage transitions rather than before them: report_stage() clears the unit
        # counters on the way in — deliberately, so a finished scrape's 5 of 5 cannot
        # follow the run into enrichment — so announcing the denominator first
        # published it and wiped it one line later, and it never reached the API at
        # all (Codex round 6). phase=None keeps the stage where it is: the browser
        # has opened and the search is in, but no chunk has been pulled, so claiming
        # "scraping" here would be a stage ahead of the work. record_count is None,
        # not 0: nothing has been searched yet, and 0 would claim the county came
        # back empty.
        if self.on_progress and _total_chunks:
            self.on_progress(0, _total_chunks, None, phase=None, unit="chunk")
        for chunk_start, chunk_end in _windows:
            cf = chunk_start.strftime("%m/%d/%Y")
            ct = chunk_end.strftime("%m/%d/%Y")

            _logger.info("Chunk: %s to %s", cf, ct)

            try:
                chunk_records = await self._search_chunk_all_pages(cf, ct)
            except RuntimeError:
                raise  # block/error signal — fail the job, don't skip to a false-0
            except Exception as exc:
                reraise_time_limit(exc)
                # Skipping the window would report "0 leads" for days never searched.
                raise TransientScrapeError(
                    "whatcom", "Helion", f"search {cf} to {ct} failed ({type(exc).__name__})",
                    record_type=self._record_type) from exc

            new_count = 0
            for rec in chunk_records:
                h = self.make_hash(rec.to_dict())
                if h not in seen:
                    seen.add(h)
                    rec.raw_html_hash = h
                    all_records.append(rec)
                    new_count += 1

            _logger.info("Chunk done: %d new (total %d)", new_count, len(all_records))
            _chunks_done += 1
            if self.on_progress:
                self.on_progress(_chunks_done, _total_chunks, len(all_records), unit="chunk")


        _logger.info("Whatcom WA %s complete — %d records", self._record_type, len(all_records))
        return all_records

    async def _accept_disclaimer(self) -> None:
        """Click the 'I Agree' button on the disclaimer page."""
        try:
            await self.page.wait_for_timeout(1500)
            btn = self.page.locator(
                "button:has-text('I Agree'), button:has-text('Agree'), "
                "input[type='submit'][value*='Agree' i]"
            )
            if await btn.count() > 0:
                try:
                    async with self.page.expect_navigation(timeout=10_000):
                        await btn.first.click()
                except Exception:
                    await self.page.wait_for_timeout(2000)
                _logger.info("Disclaimer accepted, now at: %s", self.page.url)
            else:
                _logger.info("No disclaimer button found — continuing")
        except Exception as exc:
            _logger.info("Disclaimer handling: %s", str(exc)[:80])

    async def _search_chunk_all_pages(self, date_from: str, date_to: str) -> list[ScrapedRecord]:
        """Run a date-range search and paginate through all result pages."""
        # Navigate to advanced search form for each chunk
        await self.page.goto(_ADVANCED_URL, wait_until="domcontentloaded", timeout=30_000)
        await self.page.wait_for_timeout(1500)

        # Fill dates
        start_el = self.page.locator("#Criteria_Filter_RecordingDateStart")
        end_el = self.page.locator("#Criteria_Filter_RecordingDateEnd")
        await start_el.fill(date_from)
        await end_el.fill(date_to)
        _logger.info("Dates: %s to %s", date_from, date_to)

        # Submit
        search_btn = self.page.locator(
            "button:has-text('Search'), input[type='submit'][value*='Search' i]"
        )
        try:
            async with self.page.expect_navigation(timeout=30_000):
                await search_btn.first.click()
        except Exception:
            await self.page.wait_for_timeout(5000)

        # Wait for result cards or "no results" message
        try:
            await self.page.wait_for_selector(
                ".search-result, .floating-message, #search-results-header",
                timeout=20_000,
            )
        except Exception:
            _logger.warning("Result container did not appear in time")

        # Distinguish a blocked/error page from a genuine empty result: an empty
        # day still renders #search-results-header (and/or .floating-message). If
        # NONE of the results-UI markers is present, the page never loaded — fail
        # loud instead of returning a false-empty [] scored as a healthy 0.
        ui_present = await self.page.evaluate(
            "() => !!document.querySelector('.search-result, #search-results-header, .floating-message')"
        )
        if not ui_present:
            body = await self.page.inner_text("body")
            raise RuntimeError(
                f"Whatcom: results UI never rendered — page blocked / errored. "
                f"Block marker: {detect_block(body) or 'none'}; body {len(body)} chars"  # P0-04
            )

        all_records: list[ScrapedRecord] = []
        seen_hashes: set[str] = set()
        seen_raw_hashes: set[str] = set()
        max_pages = 50

        for page_num in range(1, max_pages + 1):
            await self.page.wait_for_timeout(1500)
            page_records, raw_texts = await self._extract_page()

            new_count = 0
            for rec in page_records:
                h = self.make_hash(rec.to_dict())
                if h not in seen_hashes:
                    seen_hashes.add(h)
                    all_records.append(rec)
                    new_count += 1

            # Pagination-failure detection. Previously we broke when
            # new_count == 0, but that conflates "the next-page click
            # didn't advance" with "all 50 records on this page failed
            # the doc-type filter". For counties like Whatcom where
            # Helion returns unfiltered results and probate filings
            # are sparse, the second case happens constantly — and
            # bailing on it meant we never saw probates that lived
            # past page 2. Check whether the raw card set is actually
            # new (any new fingerprint = a real next page) instead.
            new_raw_count = 0
            for raw_text in raw_texts:
                import hashlib
                rh = hashlib.sha1(raw_text.encode("utf-8"), usedforsecurity=False).hexdigest()
                if rh not in seen_raw_hashes:
                    seen_raw_hashes.add(rh)
                    new_raw_count += 1

            _logger.info(
                "Page %d — %d new records, %d new raw cards (chunk total %d)",
                page_num, new_count, new_raw_count, len(all_records),
            )
            if new_raw_count == 0 and page_num > 1:
                _logger.info("  Pagination stalled (0 new raw cards) — stopping")
                break

            if not await self._go_next_page():
                break

        return all_records

    async def _extract_page(self) -> tuple[list[ScrapedRecord], list[str]]:
        """Extract records from the current results page.

        Returns ``(kept_records, raw_texts)``. ``raw_texts`` is the full
        set of card contents on this page — the caller uses it to
        detect pagination failure (identical cards across pages) vs a
        page whose records were all filtered out by the doc-type
        allowlist.
        """
        raw = await self.page.evaluate("""
            (() => {
                const cards = document.querySelectorAll('.search-result');
                const out = [];
                for (const card of cards) {
                    const text = (card.innerText || card.textContent || '').replace(/\\s+/g, ' ').trim();
                    if (!text) continue;
                    out.push(text);
                }
                return out;
            })()
        """)

        if not raw:
            _logger.info("No .search-result cards on this page")
            return [], []

        _logger.info("Raw cards on page: %d", len(raw))

        # Cards print parcel numbers and we can read none of them: the layout changed. Every
        # record would be dropped and the run would report a clean zero (live 2026-12-29).
        printed = sum(bool(_APN_PRINTED_RE.search(text)) for text in raw)
        if printed and not any(_APN_RE.search(text) for text in raw):
            raise RuntimeError(f"Whatcom: {printed} card(s) print a parcel number this scraper cannot read")

        records: list[ScrapedRecord] = []
        dropped_wrong_doctype = 0
        dropped_no_apn = 0
        doc_type_counter: dict[str, int] = {}

        for text in raw:
            # Doc type
            dt_match = re.search(r"Doc Type:\s*([^\n]+?)(?:\s+GRANTOR|\s+APN|\s+References:|$)", text, re.IGNORECASE)
            doc_type = dt_match.group(1).strip() if dt_match else ""
            doc_type_upper = doc_type.upper()
            doc_type_counter[doc_type] = doc_type_counter.get(doc_type, 0) + 1

            # Filter by record type keywords client-side. Single-token keywords
            # (e.g. "WILL") match on a word boundary so they can't substring-leak
            # an unrelated type like "GOODWILL", while still matching across
            # punctuation ("WILL/TESTAMENT", "(WILL)"); multiword phrases stay
            # plain substring.
            if self._record_type == "divorce":
                # Generic recorder portal (no precise server-side divorce filter)
                # — fail closed on an ambiguous bare "DISSOLUTION" via the shared
                # 3-state classifier (keeps corporate/entity dissolutions and bare
                # separations out of divorce results).
                if not is_divorce_doc(doc_type, precise_source=False):
                    dropped_wrong_doctype += 1
                    continue
            elif self._selected_canonical is not None:
                # Explicit pre-foreclosure selection: exact canonical match. Avoids the
                # FORECLOSURE-substring-leaks-into-NOTICE-OF-FORECLOSURE bug that plain
                # keyword matching would cause for this family (Codex High).
                from src.scrapers.doc_types import normalize_doc_type
                if normalize_doc_type(doc_type_upper) not in self._selected_canonical:
                    dropped_wrong_doctype += 1
                    continue
            else:
                matched = False
                for kw in self._keywords:
                    if not kw:
                        continue
                    if (kw in doc_type_upper) if " " in kw else re.search(
                        rf"\b{re.escape(kw)}\b", doc_type_upper
                    ):
                        matched = True
                        break
                if not matched:
                    dropped_wrong_doctype += 1
                    continue

            # APN# — 16 digits is the Whatcom canonical format
            apn_match = _APN_RE.search(text)
            if not apn_match:
                if _APN_PRINTED_RE.search(text) and _UNREAD_PARCEL_WARNING not in self.scrape_warnings:
                    self.scrape_warnings.append(_UNREAD_PARCEL_WARNING)
                dropped_no_apn += 1
                continue
            parcel_id = apn_match.group(1)

            # Date Recorded
            date_match = re.search(r"Date Recorded:\s*(\d{1,2}/\d{1,2}/\d{4})", text)
            date_recorded = date_match.group(1) if date_match else ""

            # Instrument number (first token, pattern YYYY-NNNNNNNN)
            instr_match = re.search(r"\b(\d{4}-\d{5,})\b", text)
            instrument = instr_match.group(1) if instr_match else ""

            # Grantor — up to the next field keyword
            grantor_match = re.search(
                r"GRANTOR:\s*(.+?)\s+(?:GRANTEE:|APN#|Doc Type:|$)",
                text, re.IGNORECASE,
            )
            grantor = grantor_match.group(1).strip().rstrip(",").rstrip(";") if grantor_match else ""

            # Grantee — up to the next field or end
            grantee_match = re.search(
                r"GRANTEE:\s*(.+?)\s+(?:GRANTOR:|APN#|Doc Type:|$)",
                text, re.IGNORECASE,
            )
            grantee = grantee_match.group(1).strip().rstrip(",").rstrip(";") if grantee_match else ""

            record = ScrapedRecord()
            record.parcel_id = parcel_id
            if self._record_type == "probate":
                # Death certs index the issuing agency (WA Dept of Health) /
                # filing state as grantor, with the DECEDENT as grantee; promote
                # the decedent and strip "Estate of" captions. No-op when the
                # grantor is already the decedent.
                record.party_name, record.heirs = orient_probate_party(
                    grantor, grantee, doc_type
                )
            elif self._record_type == "divorce":
                # Both spouses are valid leads; only correct the case where the
                # recorder indexed a court/state/agency as grantor. No-op when the
                # grantor is already a person.
                record.party_name, record.heirs = orient_divorce_party(
                    grantor, grantee, doc_type
                )
            elif self._record_type == "pre_foreclosure":
                # An NTS is indexed with the TRUSTEE/beneficiary company in the
                # grantor slot as often as the borrower, so take the PERSON side as
                # party_name (homeowner) and move the company context to heirs.
                # Direction-agnostic — orient checks both sides (matches King/Pierce).
                # Drop cancelled/cured/admin docs first (the keyword search can match
                # Reconveyance / Discontinuance / Rescission), then drop rows with no
                # person on either side (bank-vs-trustee = not a homeowner lead). Use
                # `continue` — the append guard below keeps any row with a date, so
                # leaving party_name None would NOT drop it (Codex review).
                if is_cancellation_or_admin(doc_type):
                    continue
                oriented = orient_pre_foreclosure_party(grantor, grantee)
                if oriented is None:
                    _logger.info(
                        "pre_foreclosure: no person party — doc=%r parcel=%r "
                        "grantor %s, grantee %s (dropped)",  # P0-04: no names
                        doc_type, parcel_id, "set" if grantor else "empty", "set" if grantee else "empty",
                    )
                    continue
                record.party_name, record.heirs = oriented
            else:
                record.party_name = grantor
                record.heirs = grantee
            record.doc_type = doc_type
            record.date_recorded = date_recorded
            # No real legal description on the Helion card — leave None rather than
            # standing in the instrument # (which is kept in enrichment_data below).
            record.legal_description = None
            record.enrichment_data = {
                "source": "whatcom_county_recorder",
                "instrument_number": instrument,
                "doc_type": doc_type,
                "parcel_id": parcel_id,
            }

            if record.party_name or record.date_recorded:
                records.append(record)

        _logger.info(
            "Records kept: %d / %d (dropped_wrong_doctype=%d, dropped_no_apn=%d)",
            len(records), len(raw), dropped_wrong_doctype, dropped_no_apn,
        )
        top_types = sorted(doc_type_counter.items(), key=lambda kv: -kv[1])[:5]
        if top_types:
            _logger.info(
                "  Top doc types on page: %s",
                ", ".join(f"{t}={n}" for t, n in top_types),
            )
        return records, raw

    async def _go_next_page(self) -> bool:
        """Click the 'Next 50' pagination button if enabled."""
        try:
            next_btn = self.page.locator(
                "a:has-text('Next'), button:has-text('Next'), "
                ".pagination .next a, [aria-label='Next']"
            )
            if await next_btn.count() == 0:
                return False
            first = next_btn.first
            disabled = await first.get_attribute("disabled")
            cls = await first.get_attribute("class") or ""
            if disabled or "disabled" in cls.lower():
                return False
            await first.click()
            await self.page.wait_for_timeout(2500)
            return True
        except Exception as exc:
            _logger.info("Next page click failed: %s", str(exc)[:80])
            return False
