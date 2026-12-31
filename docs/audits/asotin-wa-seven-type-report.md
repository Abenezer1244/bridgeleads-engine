# Asotin County, WA: the seven record types

Date: 2026-12-30. Branch `feat/asotin-wa-completion` (backend), `feat/asotin-lis-pendens-copy` (website). Nothing here is pushed, merged or deployed.

A type is called operational only with a real, complete, positive record behind it. A healthy connector or a verified zero is not enough.

## Status

| Record type | Status | In one line |
|---|---|---|
| Tax delinquent | **Partial, with precise limitations** | Real positives in production. Until this branch ships, a run would bill older debts the site then hides. No customer run has happened. |
| Pre-foreclosure (lis pendens) | **Implemented, awaiting source validation** | The reader found 2 real leads live on 2026-11-17. No production run has delivered one. About 2 filings a year. |
| Trustee sale | **Blocked by source access** | Parser proven on two real notices. The source has posted no legal notice since 2026-12-01. |
| Probate | **Blocked by source access** | Same source as trustee sale. One real notice stored in production, held because no parcel could be tied to it. |
| Death certificate | **Blocked by legal/data restrictions** | The state's file may not be used to contact people. The county recorder's index gave 0 leads from 7 real certificates. |
| Divorce | **Blocked by legal/data restrictions** | Court data in bulk may not be used for commercial solicitation. The recorder shows no decree in 2025 or 2026. |
| Code violation | **Unsupported by available public data** | The county and both cities publish no case list. |

## The strict hold (all four live types)

`asotin_strict_v1` (`src/api/lead_qualification.py`) covers probate, pre-foreclosure, trustee sale and tax delinquent. After enrichment, and before the plan cap and billing, a row missing a usable owner, parcel, property address or mailing address is held: not listed as a lead, exported, billed, counted or skip traced. Phone and email are never required.

- Before this branch, trustee-sale and pre-foreclosure rows were held only when **both** addresses were missing.
- A held lead is not delivered late. A later run that finds it complete delivers and bills it once.
- It checks that a parcel is present, not its length: 13 of the county's 13,612 parcel numbers are not 17 digits.
- Other counties are not stamped with this policy and keep their rules.

## Tax delinquent: a billing defect found and fixed, then the cap lifted

The product hides a tax lead whose oldest unpaid year is past the 18-month cap (`src/api/tax_filters.py`). King, Snohomish and Clallam apply that rule when they read their source. The Asotin reader did not, so a run billed such a lead and every list, file and dialer then hid it.

Production, read-only, 2026-12-30, parcels owing prior-year tax by oldest unpaid year:

| Oldest year | Parcels | Complete (owner, numbered address, mailing) | Under the cap (before the exemption) |
|---|---|---|---|
| 2022 | 3 | 3 | hidden |
| 2023 | 12 | 11 | hidden |
| 2024 | 67 | 39 | hidden |
| 2025 | 29 | 28 | shown |

82 of the 111 parcels are past the cap. 53 of those are complete, so a run would have billed them and then hidden them; the reader already held the other 29. No Asotin tax job has run in production, so no customer was charged. The first fix (live 2026-12-31) dropped them before billing.

**Owner decision 2026-12-31: Asotin is exempt from the cap**, like King, Benton, Clallam and Cowlitz. Its rows are what each parcel owes now, re-read within 10 days, so the oldest unpaid year is not a sign of a stale record. On the numbers above, a run delivers about 81 complete leads instead of 28. The reader keeps the drop as a safeguard in case the exemption is removed. From 2027-01-01, parcels owing only 2026 tax also count as prior-year debt: 189 on this date, 134 of them complete.

Columbia and Ferry use the same reader. They are outside this work and unchanged; they need the same check.

## Tax delinquent: false zeros in the crawl, and the guard against them

Asotin's tax pages read as owing $0 for every parcel for a stretch that ended about 2026-12-28 16:00 UTC, and the crawl stored that as paid. The health checks show parcels with prior-year debt falling and coming back as parcels were read again:

| Check (UTC) | 12-26 | 12-27 | 12-28 | 12-30 | 12-31 early | 12-31 19:06 |
|---|---|---|---|---|---|---|
| Parcels | 89 | 72 | 9 | 53 | 111 | 151 |

So the counts in the section above were too low. The effect was missing leads; no false debt was seen. The coverage check counts a $0 answer as a good read, so it stayed healthy. The faulty page was not kept and the site reads normally again, so why it showed zero is not known.

**Guard (Asotin only).** Each pass also asks parcels already known to owe prior-year tax: one first, then one after every 25 parcels, as far as the pass's 20 minutes reach. "Owes nothing" or "not found" is stored only when a parcel showing debt was read before it and after it in the same pass. Otherwise the earlier answer stays with its old date, and the parcel is asked again first. If at least three known debtors read as zero and nothing in the pass owes, an alert is sent. An outage longer than the 10-day limit makes a run fail instead of returning a short list.

Cost: about 6 of the 140 reads in a pass go to known debtors, and up to 25 at its end wait for the next pass. A full cycle goes from about 4 days to under 5, inside the 10-day limit.

## Each type in detail

### Tax delinquent
- **Agency and source:** Asotin County Assessor/Treasurer, PACS property search, https://propertysearch.trueautomation.com/PropertyAccess/?cid=10. Parcel list from the Washington statewide parcel layer.
- **Frequency:** crawled hourly at :25 UTC. A run needs answers for 95% of parcels from the last 10 days (13,602 of 13,612 fresh on 2026-12-31 UTC).
- **Date coverage:** a snapshot of what is owed today, for debts from any year before this one.
- **Fields:** owner, parcel, property address, mailing address, amount owed, oldest unpaid year.
- **Owner and address:** all from the same county page; an address without a house number is held.
- **Gaps:** no customer run yet.
- **Files:** `src/scrapers/asotin_wa_tax_delinquent.py`, `src/workers/pacs_tax_crawler.py`, `src/scrapers/enrichment/pacs_tax.py`.

### Pre-foreclosure (lis pendens only)
- **Agency and source:** Asotin County Auditor, Digital Research Room, https://pras.asotincountywa.gov/DigitalResearchRoom/.
- **Meaning:** a lis pendens is notice of a pending lawsuit affecting the property (RCW 4.28.320). It does not prove a lender started foreclosure. The website said it did; the website branch corrects that.
- **Frequency:** searched live on each run. **Date coverage:** the window the customer picks, read 180 days at a time.
- **Fields:** recording number and date, parties, parcel numbers. **Owner and address:** the person on the filing; property address from the statewide layer, mailing address from PACS.
- **Gaps:** very low volume. A filing with no printed parcel is held. One of the two real parcels has 15 digits, and its address lookup is unproven.
- **Access:** the disclaimer page has a reCAPTCHA, which the connector passes with a paid solving service (approved by the owner 2026-11-16). No solve was made for this report. See the open decisions.
- **Files:** `src/scrapers/asotin_wa_recorder.py`, migration 169.

### Trustee sale
- **Source:** Lewiston Tribune legal notices on https://www.nwmarket.com/marketplace. **Agency:** none; trustees publish there. The county names the Tribune its legal newspaper.
- **Frequency:** crawled at 10:00 and 22:00 UTC. **Date coverage:** upcoming sales only.
- **Fields:** owner (grantor), parcel, address, sale date and time, trustee, sale number, principal owing.
- **Owner and address:** from the notice; mailing address from PACS by parcel.
- **Gaps:** connector down since about 2026-12-26. The listing answers, but its newest advert is 2026-12-01. No Asotin sale notice has ever been stored in production.
- **Files:** `src/scrapers/trustee_sale.py`, `src/scrapers/sources/nts_nwmarket.py`, `src/workers/nts_crawler.py`, migration 150.

### Probate
- **Source, frequency and outage:** the same listing and crawl (notices to creditors). **Date coverage:** by first publication date; notices are kept 180 days.
- **Fields:** decedent as the county's owner of record, parcel, both addresses, cause number, first publication date. Representatives are used for matching and never delivered.
- **Owner and address:** an exact name match in the county parcel layer plus a family or estate tie; otherwise held.
- **Gaps:** no positive production record.
- **Files:** `src/scrapers/asotin_wa_probate.py`, `src/workers/probate_ingest.py`, `src/scrapers/enrichment/asotin_parcels.py`, migration 161.

### Death certificate
- **Sources:** Department of Health (restricted, below) and the county recorder. Recorded certificates (about 2 a month) name no parcel; 7 real ones gave 0 leads. The reader exists in `asotin_wa_recorder.py` but no connector offers it (owner decision 2026-11-16).

### Divorce
- **Sources:** Superior Court (Odyssey) and the recorder's "Decree Dis" index, which was empty for 2025 and 2026. No connector exists.

### Code violation
- **Sources:** County Sheriff, Clarkston Police and Building, City of Asotin. All take complaints; none publishes cases. No connector exists.

## Source research, read 2026-12-30

No replacement adapter was built. "Search excerpt" means the page itself was not read.

| Source | URL | Access terms | Fields | Updates |
|---|---|---|---|---|
| Odyssey Portal | https://odysseyportal.courts.wa.gov/odyportal | Case information without an account; wildcards need registration through the clerk; reCAPTCHA on search. Terms text not readable. | Case number, type, status, parties, events. No property address or parcel. | Not stated |
| Courts name search | https://dw.courts.wa.gov/ | Accept a notice first. Bulk data needs a contract, and GR 31(g)(4) bars commercial solicitation of the people named. | Name, case | Within 24 hours |
| Superior Court requests | https://www.asotincountywa.gov/173/File-Document-Requests | By form, 5 to 7 business days. $0.50 a page, certified $5 then $1, complex searches up to $30 an hour. Phone 509-243-2000. | Per document | On request |
| WA Digital Archives | https://digitalarchives.wa.gov/Collections/TitleInfo/47 | Free to view; robots.txt closes record pages. | Asotin marriages 1899 to 2003; statewide divorce index 1969 to 2017 | Historical only |
| County code enforcement | https://www.asotincountywa.gov/230/Code-Enforcement | Complaints to the Sheriff, 509-243-4717. No list. | None published | None |
| Clarkston code enforcement | https://clarkston-wa.com/departments/police-department/code-enforcement/ | Complaints through dispatch, 509-758-2331. No list. | None published | None |
| City of Asotin | https://www.cityofasotin.org/ | Written complaint to the building official (search excerpt). No list. | None published | None |
| Department of Health | https://doh.wa.gov/data-and-statistical-reports/health-statistics/death | Death Names file needs a data sharing agreement and may not be used to contact individuals. Certificates are limited to family and officials (RCW 70.58A.530). | Name, residence address, dates | Yearly; 2026 quarterly, preliminary |
| Treasurer foreclosures | https://www.asotincountywa.gov/288/Foreclosures | Public page and PDF; automation not addressed. | Item, parcel, property address, legal, assessed value, minimum bid. No owner or mailing address. | On each redemption; at most one sale a year |
| wapublicnotices.com | https://www.wapublicnotices.com/ | Lists the Lewiston Tribune. Terms (search excerpt): personal, non-commercial use only, no database. Blocks AI agents, so only its home page and robots.txt were read. | Keyword, county, city, paper, date search | Not verified |
| nwmarket.com (current) | https://www.nwmarket.com/marketplace | Listing answers; the old sitemap gives 404. | Notice PDFs | Newest legal notice 2026-12-01 |

- **Records requests are not a way round this:** RCW 42.56.070(8) bars agencies from giving lists of individuals for commercial purposes.
- **Treasurer foreclosures:** 3 parcels listed, 2 redeemed. The notice prints a January 2026 sale but cites a November 2026 order, so 2027 is probably meant. Too few to be a feed.
- **wapublicnotices.com is not a drop-in replacement.** It needs written permission from the Washington Newspaper Publishers Association or the Tribune.
- **Not verified:** whether any site carries Tribune notices dated after 2026-12-01.

## Tests

`tests/test_asotin_strict_run.py` runs the real `run_scrape_job` for all four types on a real database and Redis. Only the network edges are replaced. The PACS page, probate notice and trustee-sale notice are saved real documents; the lis pendens page copies the portal's layout with invented people. With the policy switched off, all 21 of its hold tests fail.

| Requirement | Where it is proven for Asotin |
|---|---|
| Positive case, billed and counted once, rerun not billed again | `test_a_complete_lead_is_delivered_and_billed_once` (4 types) |
| Each missing field held | `test_a_lead_missing_a_required_field_after_enrichment_is_held` (4 types x 4 fields) |
| Later complete run delivers a held lead | `test_a_held_lead_is_delivered_and_billed_once_by_a_later_complete_run` |
| CSV and formula injection | `test_a_formula_in_a_scraped_name_is_inert_in_the_csv` (4 types) |
| Verified zero | `test_a_proven_empty_window_is_a_finished_run_with_nothing_billed` (4 types) |
| Source failure | `test_a_source_that_is_down_never_reads_as_zero` (4 types) |
| Batch run and combined file | `test_a_batch_delivers_the_complete_types_and_holds_the_incomplete_one` |
| Tax cap | `test_an_old_tax_debt_is_billed_once_and_the_customer_can_see_it` |
| Other counties unchanged | `test_the_policy_is_asotins_alone`, plus the King and Snohomish suites |
| Parser change: recorder | `test_a_changed_recorder_page_fails_the_run_instead_of_reading_as_zero`; `test_asotin_recorder.py::test_an_unreadable_page_fails_instead_of_counting_as_empty` |

Shared tests relied on, and why each covers the Asotin path:

| Test | Asotin path it exercises |
|---|---|
| `test_pacs_tax.py`; `test_asotin_tax_delinquent.py::test_a_failed_answer_keeps_the_last_good_row` | Parses saved Asotin PACS pages; an unreadable page never counts as an answer |
| `test_nts_nwmarket.py` | Parses two real Asotin sale PDFs and the nwmarket listing; rejects other counties |
| `test_probate_nwmarket.py`, `test_probate_ingest.py` | Reads and stores the Asotin notices |
| `test_asotin_parcels.py` | Owner matching and family ties against the Asotin parcel layer |
| `test_no_address_late_delivery.py::test_a_four_field_strict_row_is_never_delivered_late` | The background sweep never releases a held Asotin row |
| `test_qualification_quality.py::test_a_four_field_strict_row_left_unheld_is_a_breach` | Monitoring reports an Asotin row that escapes the hold |

`nts_nwmarket_asotin_155936.pdf` and `_155674.pdf` are published legal notices that were already in the repository and still carry the names printed in them.

## Website checks

Playwright with Chromium against a local copy, at 1440px and 390px: Asotin selection, results for all four types, and CSV export. No sideways scrolling and no page errors. The held trustee-sale lead shows as held and offers no export. Screenshots are kept outside this repository because one shows names from a public notice.

The held-record text also promised "it is delivered to you automatically". That is not true for Asotin, so the website branch changes it.

## Checks and deploy readiness

| Check | Result |
|---|---|
| ruff (whole backend) | Clean |
| Backend suite, CI's own selection (`-m "not integration"`), six parallel groups | 11,497 passed, 0 failed, 44 skipped. In the first pass one test (`test_notice_date.py`) lost its database connection; its whole group then passed on a rerun. The late-delivery test added afterwards passes with its file (13 of 13) |
| API contract (`scripts/export_openapi.py --check`) | Up to date |
| Website type check, lint, unit tests, production build | Pass; 0 lint errors; 311 of 311 |
| Codex | Phase 1: one Medium and one Low, both fixed. Final diff with security review: no findings, GO |

Not run: the tests marked `integration`, which need live outside services and are also left out of CI.

- **Backend branch:** no migration, no new setting, no connector switched on or off. Ready to merge once approved.
- **Website branch:** independent of the backend. Deploy it with or after the backend, so held Asotin records get the right text.
- **Commits:** `git log origin/main..feat/asotin-wa-completion` and, on the website, `git log origin/master..feat/asotin-lis-pendens-copy`.

## Open decisions for the owner

1. **Public count.** Asotin is already counted (23 counties) because two connectors are healthy. The brief said not to add it before release was approved. Keep it or remove it.
2. **Tax cap.** Decided 2026-12-31: Asotin is exempt.
3. **Legal notices.** Ask the Tribune (208-743-9411) where notices have been posted since 2026-12-01, and whether BridgeLeads may read them.
4. **The recorder's reCAPTCHA.** The connector relies on a paid solving service. Decide whether that stays acceptable for about 2 filings a year.
5. **Push, merge and deploy** both branches.
