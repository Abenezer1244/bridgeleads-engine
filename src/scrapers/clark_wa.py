"""Clark County (WA) — LandmarkWeb scraper via Document Type modal checkbox search.

Portal: https://e-docs.clark.wa.gov/LandmarkWeb/
Platform: Hyland LandmarkWeb (different UI from King County)

Flow:
1. Navigate to home page → accept disclaimer via SetDisclaimer() JS
2. Click Document Type tab
3. Open doc-type modal via ShowDocumentModal()
4. Check checkboxes for target doc types (e.g., DEATH CERTIFICATE, WILL)
5. Click "Select" button in modal to apply
6. Fill Begin/End Date
7. Click Submit
8. Extract results from the results table (PID in Legal column)

Clark's doc-type modal uses checkbox IDs like `dt-DocumentType-{value}`.
The portal does NOT record divorce/dissolution — those are court records.
"""

import re
from datetime import datetime

from src.api.middleware.security import add_scrape_domain
from src.scrapers.base_scraper import (
    BridgeScraper,
    ScrapedRecord,
    chunk_windows,
    normalize_party_text,
)
from src.scrapers.preforeclosure import (
    is_cancellation_or_admin,
    orient_pre_foreclosure_party,
)
from src.scrapers.probate import orient_probate_party
from src.scrapers.reliability import ScraperExecutionError, TransientScrapeError
from src.utils.celery_limits import reraise_time_limit
from src.utils.logger import setup_logger

_logger = setup_logger("scraper.clark_wa")

_BASE_URL = "https://e-docs.clark.wa.gov/LandmarkWeb"
# Only the recorder's explicit "PID: <digits>" label is a parcel (3,525 of 3,526 prod
# legals, 2026-11-14). The whole digit run is kept verbatim: no length window, no
# repair. A later PID can be glued to the text before it ("RGE: 3EPID: ..."), so no
# left word boundary. Unlabelled numbers (a BLK, a book page) are never a parcel: a
# valid-but-wrong one would name the wrong owner.
_PID_PATTERN = re.compile(r"PID:\s*(\d+)", re.IGNORECASE)

# Map record_type → checkbox labels to select
_DOC_TYPES = {
    "probate": ["DEATH CERTIFICATE", "LACK OF PROBATE AFFIDAVIT", "TRANSFER ON DEATH DEED", "WILL"],
    "pre_foreclosure": ["NOTICE OF TRUSTEE SALE", "LIS PENDENS", "NOTICE OF DEFAULT",
                         "NOTICE OF FORECLOSURE", "FORECLOSURE", "TRUSTEES SALE"],
    # Recorded copies filed against a property (code DEATH), not the vital-records index.
    "death_certificate": ["DEATH CERTIFICATE"],
}

# Map record_type → checkbox value IDs on the Document Type tab.
# These are the `value` attributes of `input[type="checkbox"]` elements
# with IDs like `dt-DocumentType-{value}`.
# Discovered from the live portal on 2026-04-18.
_DOC_TYPE_CHECKBOX_VALUES = {
    "probate": ["62", "316", "340", "278"],       # DEATH CERT, LACK OF PROBATE, TOD DEED, WILL
    # IDs verified against the live Clark doc-type modal (2026-06-22): 167=NOTICE OF
    # TRUSTEE SALE (code NTS), 129=LIS PENDENS (LP), 166=NOTICE OF DEFAULT (NOTDEF),
    # 157=NOTICE OF FORECLOSURE (NF), 93=FORECLOSURE (FORECL), 257=TRUSTEES SALE (TRSL).
    # The modal checkboxes ARE load-bearing: selecting them sets the search to those
    # doc-type codes and the portal filters server-side to exactly those types (verified
    # live — selecting only "DEF" returned 0 records, not "everything"). 257=TRSL was
    # previously missing; it is currently an empty category (0 records in the trailing
    # 6 months — real trustee-sale leads are coded NTS/167), so adding it recovers no
    # leads today but keeps the set complete if Clark ever files under TRSL.
    "pre_foreclosure": ["167", "129", "166", "157", "93", "257"],
    "death_certificate": ["62"],                    # DEATH CERTIFICATE
}

# Verified checkbox-id -> raw portal label (live modal, 2026-06-22). This is the
# AUTHORITATIVE "what Clark actually selects/collects" map: the portal filters
# server-side by the selected codes, so collection_scope() derives display from
# these IDs (NOT the broader client-side _DOC_TYPES allowlist, which can list
# types that are never selected).
_CHECKBOX_DOC_LABELS = {
    "62": "DEATH CERTIFICATE", "316": "LACK OF PROBATE AFFIDAVIT",
    "340": "TRANSFER ON DEATH DEED", "278": "WILL",
    "167": "NOTICE OF TRUSTEE SALE", "129": "LIS PENDENS", "166": "NOTICE OF DEFAULT",
    "157": "NOTICE OF FORECLOSURE", "93": "FORECLOSURE", "257": "TRUSTEES SALE",
}

add_scrape_domain("e-docs.clark.wa.gov")

# The results header echoes the search it answers (verified live 2026-11-14):
#   Your Document Search for Document Types "NTS,TRSL", Begin Date "11/8/2026", and
#   End Date "11/8/2026" returned the following results: Returned 0 records of 0
_SUMMARY_RE = re.compile(
    r'Document Types\s+"(?P<types>[^"]*)",\s*Begin Date\s+"(?P<begin>[^"]*)",\s*and\s+'
    r'End Date\s+"(?P<end>[^"]*)".*?Returned\s+(?P<returned>[\d,]+)\s+records\s+of\s+(?P<of>[\d,]*)',
    re.IGNORECASE | re.DOTALL,
)


def _same_day(a: str, b: str) -> bool:
    """'11/8/2026' == '11/08/2026'; unparseable never matches."""
    try:
        return datetime.strptime(a.strip(), "%m/%d/%Y") == datetime.strptime(b.strip(), "%m/%d/%Y")
    except ValueError:
        return False


_EMPTY_MARKER = "No results."


def resolve_total(summary_text: str, show_count: int | None, *, record_type: str) -> int:
    """The window's FULL match count: Show Count, else the header's numeric
    "records of N". Neither -> TransientScrapeError (never guess from rows loaded)."""
    if show_count is not None:
        return show_count
    m = _SUMMARY_RE.search(summary_text or "")
    of = m["of"].replace(",", "") if m else ""
    if not of:
        raise TransientScrapeError(
            "clark", "LandmarkWeb", "portal gave no full result count", record_type=record_type,
        )
    return int(of)


def verify_chunk(
    summary_text: str,
    *,
    expected_types: str,
    date_from: str,
    date_to: str,
    true_total: int,
    doc_ids: list[str],
    empty_text: str,
    record_type: str,
) -> None:
    """Raise unless the rows read are the WHOLE answer to THIS search.

    Pure. Checks the header names the doc types and dates we submitted (a stale
    table from an earlier search can never pass), then that the distinct document
    ids read equal the full total (``resolve_total``), BEFORE any lead filtering.
    Zero is only accepted when the portal's empty cell reads exactly "No results.".
    """
    def fail(reason: str) -> ScraperExecutionError:
        return ScraperExecutionError(
            "clark", "LandmarkWeb", reason, record_type=record_type,
            date_from=date_from, date_to=date_to,
        )

    m = _SUMMARY_RE.search(summary_text or "")
    if not m:
        raise fail("results header missing or unreadable")
    def codes(s: str) -> set[str]:  # the portal echoes the codes in its own order
        return {c.strip().upper() for c in s.split(",") if c.strip()}

    if not codes(expected_types) or codes(m["types"]) != codes(expected_types):
        raise fail(f"results answer doc types {m['types']!r}, submitted {expected_types!r}")
    if not (_same_day(m["begin"], date_from) and _same_day(m["end"], date_to)):
        raise fail(f"results answer {m['begin']}..{m['end']}, not the submitted window")
    total = true_total
    bad = [i for i in doc_ids if not str(i).isdigit()]
    if bad:
        raise fail(f"{len(bad)} result rows without a numeric document id")
    distinct = len(set(doc_ids))
    if distinct != len(doc_ids):
        raise fail(f"{len(doc_ids) - distinct} duplicate document rows across pages")
    if distinct != total:
        raise fail(f"read {distinct} documents, portal reports {total}")
    if total == 0 and " ".join((empty_text or "").split()) != _EMPTY_MARKER:
        raise fail("zero rows without the portal's explicit empty marker")


class ClarkWAScraper(BridgeScraper):
    """Clark County LandmarkWeb scraper — uses Document Type checkbox selection."""

    @classmethod
    def collection_scope(cls, record_type: str):
        """SHOW descriptor — Clark selects exact document-type modal checkboxes
        (labels verified live 2026-06-22). Derived from the CHECKBOX selection
        (what the portal actually filters to), not the broader client-side
        allowlist. Recorder holds no divorce decrees."""
        from src.scrapers.doc_scope import from_keyword_map

        if record_type == "divorce":
            return None
        ids = _DOC_TYPE_CHECKBOX_VALUES.get(record_type)
        if not ids:
            return None
        labels = [_CHECKBOX_DOC_LABELS[i] for i in ids if i in _CHECKBOX_DOC_LABELS]
        if not labels:
            return None
        return from_keyword_map(
            {record_type: labels},
            record_type,
            exact=True,
            note="Selected by exact recorder document-type checkboxes (verified live).",
        )

    def __init__(self, record_type: str = "probate", doc_types: list[str] | None = None):
        super().__init__()
        self._record_type = record_type
        if record_type not in _DOC_TYPES:
            # Never fall back to another type's filings.
            raise ValueError(f"Clark recorder has no {record_type} documents")
        self._doc_types = _DOC_TYPES[record_type]
        self._checkbox_values = _DOC_TYPE_CHECKBOX_VALUES[record_type]
        # Phase B: narrow to an explicit pre-foreclosure doc-type selection. Clark
        # filters server-side by checkbox CODE, so narrow self._checkbox_values to the
        # selected codes; ALSO narrow the client-side defense-in-depth allowlist
        # (self._doc_types) to the matching labels so both stages stay consistent
        # (Codex). FAIL-CLOSED: an unmappable/empty explicit selection raises; None =
        # legacy/full.
        if doc_types is not None and record_type == "pre_foreclosure":
            from src.scrapers.doc_types import canonical_tokens_or_raise
            codes = canonical_tokens_or_raise("clark", "wa", doc_types)
            self._checkbox_values = codes
            # Strict index (no `if c in ...` guard): if a registry code ever drifts
            # out of _CHECKBOX_DOC_LABELS, raise loudly rather than silently shrink
            # the client allowlist to nothing and drop every row (Codex, fail-closed).
            self._doc_types = [_CHECKBOX_DOC_LABELS[c] for c in codes]

    async def scrape(self, date_from: str, date_to: str) -> list[ScrapedRecord]:
        start = datetime.strptime(date_from, "%m/%d/%Y")
        end = datetime.strptime(date_to, "%m/%d/%Y")
        chunk_days = 30

        _logger.info("Clark WA %s — %s to %s (doc types: %s)",
                      self._record_type, date_from, date_to, self._doc_types)

        # Navigate and accept disclaimer
        await self.navigate(_BASE_URL)
        await self._accept_disclaimer()

        all_records: list[ScrapedRecord] = []
        seen: set[str] = set()
        # Announce the size of the job before the long silent part, and count only
        # chunks that actually COMPLETED. The denominator is the ceiling of the
        # span because the loop steps by chunk_days until it reaches `end`; a
        # chunk that throws is skipped below, and counting it as done would let
        # the bar finish while a whole date window of leads had been dropped.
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

            # No catch: a window that cannot be read completely fails the job (the
            # worker retries transient errors). Skipping it used to finish DONE with
            # that window's leads silently missing.
            records = await self._search_chunk_all_pages(cf, ct)

            for record in records:
                h = self.make_hash(record.to_dict())
                if h not in seen:
                    seen.add(h)
                    record.raw_html_hash = h
                    all_records.append(record)

            _logger.info("Chunk done: %d new (total %d)", len(records), len(all_records))

            _chunks_done += 1
            if self.on_progress:
                self.on_progress(_chunks_done, _total_chunks, len(all_records), unit="chunk")


        _logger.info("Clark WA %s complete — %d records", self._record_type, len(all_records))
        return all_records

    async def _accept_disclaimer(self) -> None:
        """Accept disclaimer via SetDisclaimer() JS."""
        try:
            await self.page.wait_for_timeout(2000)
            has_fn = await self.page.evaluate("typeof SetDisclaimer === 'function'")
            if has_fn:
                await self.page.evaluate("SetDisclaimer()")
                await self.page.wait_for_timeout(3000)
                _logger.info("Disclaimer accepted via JS")
            else:
                _logger.info("No SetDisclaimer function — continuing")
        except Exception as exc:
            reraise_time_limit(exc)
            _logger.info("Disclaimer: %s", str(exc)[:80])

    async def _search_chunk(self, date_from: str, date_to: str) -> list[ScrapedRecord]:
        """Navigate to Document Type search, select doc types via modal, fill dates, submit."""

        # Click Document Type tab
        tab = self.page.locator("#searchCriteriaDocuments-tab")
        if await tab.count() > 0:
            await tab.click()
            await self.page.wait_for_timeout(2000)
        else:
            doc_icon = self.page.locator("a:has-text('document'), img[alt*='document' i]").first
            await doc_icon.click()
            await self.page.wait_for_timeout(2000)

        # Open the document type modal via the "select" button
        await self.page.evaluate(
            "ShowDocumentModal($('#documentTypeModal-DocumentType'))"
        )
        await self.page.wait_for_timeout(1500)

        # Check the doc type checkboxes inside the modal
        for val in self._checkbox_values:
            cb = self.page.locator(f"#dt-DocumentType-{val}")
            try:
                await cb.check(timeout=5000)
            except Exception as exc:
                reraise_time_limit(exc)
                # Fallback: force via JS
                await self.page.evaluate(f"""() => {{
                    const cb = document.querySelector('#dt-DocumentType-{val}');
                    if (cb) cb.checked = true;
                }}""")

        # Click the "Select" button (btn-primary) in the modal to apply
        select_btn = self.page.locator(
            "#documentTypeModal-DocumentType a.btn-primary"
        )
        await select_btn.click()
        await self.page.wait_for_timeout(1000)

        # Verify textarea got populated
        ta_val = await self.page.evaluate(
            "document.querySelector('#documentType-DocumentType')?.value || ''"
        )
        _logger.info("Doc types selected: '%s'", ta_val[:100])

        # Fill dates
        begin = self.page.locator("#beginDate-DocumentType")
        end_el = self.page.locator("#endDate-DocumentType")
        if await begin.count() > 0:
            await begin.click()
            await begin.fill("")
            await begin.press_sequentially(date_from, delay=30)
            await end_el.click()
            await end_el.fill("")
            await end_el.press_sequentially(date_to, delay=30)
            _logger.info("Dates: %s to %s", date_from, date_to)

        self._submitted_types = ta_val

        # Clear the old answer first so a stale table can never satisfy the wait.
        await self.page.evaluate("""() => {
            const sr = document.querySelector('#searchResults');
            if (sr) sr.innerHTML = '';
            const btn = document.querySelector('#submit-DocumentType');
            if (btn) btn.click();
        }""")

        try:
            await self.page.wait_for_function(
                """() => {
                    const sr = document.querySelector('#searchResults');
                    if (!sr || !/returned the following results/i.test(sr.innerText)) return false;
                    const empty = document.querySelector('#resultsTable td.dataTables_empty');
                    return document.querySelectorAll('#resultsTable > tbody > tr[id^="doc_"]').length > 0
                        || (!!empty && empty.textContent.trim() === 'No results.');
                }""",
                timeout=60_000,
            )
        except Exception as exc:
            reraise_time_limit(exc)
            raise TransientScrapeError(
                "clark", "LandmarkWeb", "results never rendered",
                record_type=self._record_type, date_from=date_from, date_to=date_to,
            ) from exc
        return await self._read_page()

    async def _search_chunk_all_pages(self, date_from: str, date_to: str) -> list[ScrapedRecord]:
        """Read every results page of one window and prove the read is complete."""
        page = await self._search_chunk(date_from, date_to)
        true_total = resolve_total(
            page["summary"], await self._true_total(), record_type=self._record_type,
        )
        rows = list(page["rows"])
        ids = [r["docId"] for r in page["rows"]]
        # Bounded by the portal's own total: one extra step over the page count.
        max_steps = true_total // max(len(page["rows"]), 1) + 1
        for _ in range(max_steps):
            if len(set(ids)) >= true_total:
                break
            first_id = ids[-len(page["rows"])] if page["rows"] else ""
            if not await self._go_next_page(first_id):
                break  # verify_chunk below reports the shortfall
            page = await self._read_page()
            rows.extend(page["rows"])
            ids.extend(r["docId"] for r in page["rows"])

        verify_chunk(
            page["summary"], expected_types=self._submitted_types,
            date_from=date_from, date_to=date_to, true_total=true_total,
            doc_ids=ids, empty_text=page["empty"], record_type=self._record_type,
        )
        return self._records_from_rows(rows)

    async def _true_total(self) -> int | None:
        """The portal's full match count ('Show Count'); None when it never answers,
        in which case verify_chunk falls back to the header's own count."""
        try:
            await self.page.evaluate("document.querySelector('#showCountButton')?.click()")
            await self.page.wait_for_function(
                "/\\d/.test(document.querySelector('#showCountSpan')?.textContent || '')",
                timeout=20_000,
            )
        except Exception as exc:
            reraise_time_limit(exc)
            return None
        txt = await self.page.evaluate("document.querySelector('#showCountSpan').textContent")
        digits = re.sub(r"\D", "", txt or "")
        return int(digits) if digits else None

    async def _go_next_page(self, prev_first_id: str) -> bool:
        """Click Next and wait until the first row is a different document."""
        nxt = self.page.locator("#resultsTable_next")
        if await nxt.count() == 0 or "disabled" in (await nxt.get_attribute("class") or ""):
            return False
        await nxt.click()
        try:
            await self.page.wait_for_function(
                """(prev) => {
                    const r = document.querySelector('#resultsTable > tbody > tr[id^="doc_"]');
                    return r && r.id.split('_')[1] !== prev;
                }""",
                arg=prev_first_id, timeout=30_000,
            )
        except Exception as exc:
            reraise_time_limit(exc)
            raise TransientScrapeError(
                "clark", "LandmarkWeb", "next results page never loaded",
                record_type=self._record_type,
            ) from exc
        return True

    async def _read_page(self) -> dict:
        """Raw rows of the CURRENT results page, read from #resultsTable itself."""
        return await self.page.evaluate("""() => {
            const sr = document.querySelector('#searchResults');
            const rows = document.querySelectorAll('#resultsTable > tbody > tr[id^="doc_"]');
            const results = [];
            for (const row of rows) {
                const cells = row.querySelectorAll(':scope > td');

                // Scan all cells for data
                let grantor = '', grantee = '', dateStr = '', docType = '', legal = '', recNum = '';
                for (let i = 0; i < cells.length; i++) {
                    const t = cells[i].textContent.trim();
                    // Date pattern
                    if (!dateStr && /\\d{2}\\/\\d{2}\\/\\d{4}/.test(t)) dateStr = t;
                    // PID pattern
                    if (t.includes('PID') || t.includes('SUB:') || t.includes('LOT')) {
                        if (!legal || t.includes('PID')) legal = t;
                    }
                }
                // Known positions (from Clark's structure).
                // Party cells: read innerHTML so the structural
                // <div class='nameSeperator'></div> survives to Python's
                // normalize_party_text(). textContent would collapse
                // stacked co-owners in-browser before we can split them.
                if (cells[5]) grantor = cells[5].innerHTML.trim();
                if (cells[6]) grantee = cells[6].innerHTML.trim();
                if (cells[7]) dateStr = dateStr || cells[7].textContent.trim();
                if (cells[8]) docType = cells[8].textContent.trim();
                if (cells[12]) recNum = cells[12].textContent.trim();

                // Every document row counts toward reconciliation, kept or not.
                results.push({docId: row.id.split('_')[1] || '', grantor, grantee,
                              date: dateStr, docType, legal, recNum});
            }
            return {summary: sr ? sr.innerText : '', rows: results,
                    empty: document.querySelector('#resultsTable td.dataTables_empty')?.textContent || ''};
        }""")

    def _records_from_rows(self, raw: list[dict]) -> list[ScrapedRecord]:
        """Turn verified raw rows into lead records (doc-type, PID, party filters)."""
        records: list[ScrapedRecord] = []
        _logger.info("Extracted %d rows", len(raw))

        # Defense-in-depth doc-type filter. The modal-checkbox path DOES filter
        # server-side by doc-type code (verified live 2026-06-22 — the portal honors
        # the selected codes), so this client-side pass is normally redundant. It is
        # kept deliberately as a guard: the legacy free-text "Custom Selection" textarea
        # was unreliable, and this also lets is_cancellation_or_admin() drop cured/
        # cancelled variants the portal would still return for a selected code.
        allowed_types_upper = [t.upper() for t in self._doc_types]

        dropped_no_pid = 0
        dropped_wrong_doctype = 0
        doc_type_counter: dict[str, int] = {}
        for item in raw:
            item_doc_type = (item.get("docType") or "").strip().upper()
            doc_type_counter[item_doc_type] = doc_type_counter.get(item_doc_type, 0) + 1

            # Skip rows whose docType doesn't match any configured keyword.
            # Single-token keywords (e.g. "WILL") match on a word boundary so they
            # can't substring-leak an unrelated type like "GOODWILL", while still
            # matching across punctuation ("WILL/TESTAMENT", "(WILL)"); multiword
            # phrases stay plain substring.
            matched = False
            for keyword in allowed_types_upper:
                if not keyword:
                    continue
                if (keyword in item_doc_type) if " " in keyword else re.search(
                    rf"\b{re.escape(keyword)}\b", item_doc_type
                ):
                    matched = True
                    break
            if not matched:
                dropped_wrong_doctype += 1
                continue

            legal = (item.get("legal") or "").strip()
            # Every labelled parcel, in order, deduped. A deed can cover several; the
            # first stays the lead's parcel and the rest are kept as provenance.
            parcel_ids = list(dict.fromkeys(_PID_PATTERN.findall(legal)))
            if not parcel_ids:
                dropped_no_pid += 1
                continue

            record = ScrapedRecord()
            record.parcel_id = parcel_ids[0]
            # Party names: normalize stacked owners (nameSeperator div) -> " / "
            grantor = normalize_party_text(item.get("grantor"))
            grantee = normalize_party_text(item.get("grantee"))
            doc_type = (item.get("docType") or "").strip()

            # Pre-foreclosure correctness (same as the recorder templates): drop
            # cancelled/cured/trustee-admin docs, and orient the BORROWER (person)
            # into party_name — a Notice of Trustee's Sale is indexed with the
            # trustee company as grantor, so without this the trustee corp becomes
            # the lead. Only for pre_foreclosure; probate/divorce unchanged.
            if self._record_type == "pre_foreclosure":
                if is_cancellation_or_admin(doc_type):
                    continue
                oriented = orient_pre_foreclosure_party(grantor, grantee)
                if oriented is None:
                    continue
                grantor = oriented[0]
            elif self._record_type in ("probate", "death_certificate"):
                # Death certs index the issuing agency / filing state as grantor,
                # with the DECEDENT as grantee; promote the decedent and strip
                # "Estate of" captions. No-op when grantor is already the decedent
                # (Clark is mostly TOD deeds, whose grantor is a live owner).
                grantor = orient_probate_party(grantor, grantee, doc_type)[0]
                if not grantor:
                    # Guard #2: both sides were a filing agency / recorder
                    # placeholder, so there is no decedent. The append gate below
                    # keeps any row with a DATE, so a party-less probate lead
                    # would ship and still be billed (Codex).
                    continue

            record.party_name = grantor
            # ``heirs`` stays empty: the recorder's other party is a beneficiary, a filer, a
            # lender or a trustee, and nothing on the filing proves an heir (owner, 2026-12-31).
            record.doc_type = doc_type
            # Real property legal description (the same text we parsed the PID from),
            # NOT the recording number — recNum is kept in enrichment_data below.
            record.legal_description = legal or None

            date_str = (item.get("date") or "").strip()
            date_match = re.search(r"(\d{1,2}/\d{1,2}/\d{4})", date_str)
            if date_match:
                record.date_recorded = date_match.group(1)

            record.enrichment_data = {
                "source": "clark_county_recorder",
                "recording_number": item.get("recNum"),
                "parcel_id": record.parcel_id,
                "parcel_ids": parcel_ids,
                "legal_description": legal,
                "doc_type": record.doc_type,
            }

            if record.party_name or record.date_recorded:
                records.append(record)

        _logger.info(
            "Records kept: %d / %d (dropped_wrong_doctype=%d, dropped_no_pid=%d)",
            len(records), len(raw), dropped_wrong_doctype, dropped_no_pid,
        )
        # Log top 5 doc types seen so we can tune _DOC_TYPES if probate variants are missed
        top_types = sorted(doc_type_counter.items(), key=lambda kv: -kv[1])[:5]
        if top_types:
            _logger.info("  Top doc types in page: %s",
                          ", ".join(f"{t}={n}" for t, n in top_types))
        return records
