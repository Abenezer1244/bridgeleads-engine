# Columbia County, WA: the seven record types

Date: 2026-12-31. Production numbers were read (never written) at 19:54 UTC. Status words are the six from the owner's brief.

A type is called operational only with a real, complete, positive record behind it. A healthy connector or a verified zero is not enough.

## Status

| Record type | Status | In one line |
|---|---|---|
| Tax delinquent | **Implemented, pending validation** | Live and the only type offered. 65 complete leads today; 68 billed once to one internal admin account. Pending: the read-only check after the year changes. |
| Probate | **Blocked by legal/data restrictions** | Reader built and tested, switched off. The recorder site's terms bar automated collection. |
| Pre-foreclosure | **Blocked by legal/data restrictions** | Same recorder site, same rule. Off. |
| Death certificate | **Blocked by legal/data restrictions** | Same recorder site, same rule. The state's death file may not be used to contact people. Off. |
| Trustee sale | **Blocked by source access** | Sale date and amount appear only in paid recorder images or in newspaper notices whose terms bar scraping. Not built. |
| Divorce | **Blocked by legal/data restrictions** | Bulk court data may not be used for commercial solicitation. Not built. |
| Code violation | **Not implemented** | No public case list was found for the county, Dayton or Starbuck. |

Columbia therefore delivers **one** record type. The public coverage page lists it that way (tax delinquent), among 23 Washington counties. The brief asked for owner approval before counting it; that decision is still open.

## Correction: "68 leads delivered"

Earlier notes said 68 Columbia leads were delivered. All 68 were billed (to an internal admin account), but **22 were hidden** by the 18-month recency cap, so 46 were visible. Without the fix below, all 68 would have been hidden from 2027-01-01 UTC. None had been dialed or skip traced. Two later runs found the same 68 and billed nothing.

## The two changes

### 1. The tax cap (PR 759)

The product hides a tax lead whose oldest unpaid year is past the 18-month cap (`src/api/tax_filters.py`). Columbia's reader did not apply that rule, so a run billed a lead and every list and file then hid it.

**Owner decision 2026-12-31: Columbia is exempt**, for Asotin's reason. Its rows are what each parcel owes now, re-read within 10 days, so an old unpaid year does not mean a stale record. If the exemption is ever removed, the shared reader drops such debts before billing. Nothing is re-billed: the hidden leads simply become visible.

Ferry uses the same reader, has no owner decision and is unchanged (`DROPS_CAPPED = False`).

### 2. The strict hold (`columbia_strict_v1`)

Probate, pre-foreclosure, death certificate and tax delinquent. A row missing a usable owner, parcel, property address or mailing address is held before the plan cap and billing: not listed as a lead, exported, billed, dialed or skip traced. Phone and email are never required.

- It reuses Asotin's checks. `FOUR_FIELD_COUNTIES` in `src/api/lead_qualification.py` is the one map that drives the stamp, the hold, dedup, prior-run copies, late delivery and the monitor. Asotin's policy name and rules are unchanged.
- A held lead is not delivered late. A later run that finds it complete delivers and bills it once.
- **Tax rows are filtered twice.** The tax reader already leaves out a parcel without an owner, a numbered property address or a mailing address, so such a parcel is only counted in the log and never appears under "Held back". The hold is the second line of defence.
- **Recorder rows would all be held today.** The recorder's index prints no parcel, so even with permission those three types need a way to find the parcel first.

## Architecture

1. `pacs_tax_crawler` reads each of the county's 5,280 parcels from the assessor's site and stores what it owes in `pacs_tax_status`, on a rolling basis.
2. A customer run reads that table, never the county site. It refuses to run if fewer than 95% of parcels were answered in the last 10 days, or if the parcel list is stale. An outage is an error, never a zero.
3. The strict hold, then dedup, the plan cap and billing, as for every county.

| Part | File |
|---|---|
| Tax reader | `src/scrapers/columbia_wa_tax_delinquent.py`, `src/scrapers/asotin_wa_tax_delinquent.py` (shared) |
| Crawl and county pages | `src/workers/pacs_tax_crawler.py`, `src/scrapers/enrichment/pacs.py`, `pacs_tax.py`, `pacs_parcel.py` |
| Recorder reader (off) | `src/scrapers/templates/idocmarket.py` |
| Hold | `src/api/lead_qualification.py`, `src/workers/tasks.py`, `src/workers/tasks_helpers/plan_cap.py`, `dedup.py`, `src/workers/cv_late_delivery.py`, `src/workers/qualification_quality.py` |
| Cap | `src/api/tax_filters.py` |
| Connectors | migrations 067 and 163 |
| Website | `lib/held-reasons.ts` (separate repository) |

## Each type in detail

### Tax delinquent
- **Agency:** Columbia County Assessor and Treasurer. **URL:** https://propertysearch.co.columbia.wa.us/PropertyAccess/?cid=0. Parcel list from the Washington statewide parcel layer.
- **Access terms** (home page read 2026-12-31): it says open public records are authorized by RCW 42.56. No restriction on automated or commercial use is stated. Not stated is not the same as permitted.
- **Freshness:** 5,280 of 5,280 parcels answered in the last 10 days. The county's page says its database was updated 2026-12-31.
- **Date coverage:** a snapshot of what is owed now, for debts from any year before this one. The run's date window does not apply.
- **Fields:** owner, parcel, property address, mailing address, amount owed (principal), oldest unpaid year, years owing.
- **Method:** paced crawl of the public parcel pages. No login or CAPTCHA.
- **Source count:** 190 parcels owe something. 85 owe tax from before 2026.
- **Qualified count:** 65 today. From 2027-01-01, debts for 2026 count as prior-year too: 144 on today's data.
- **Completeness of the 85:** owner 81 (95%), parcel 85 (100%), mailing address 81 (95%), numbered property address 65 (76%). All four: 65 (76%). The rest are mostly bare land with no house number.

### Probate, pre-foreclosure and death certificate
- **Agency:** Columbia County Auditor, through Tyler Technologies' iDocMarket. **URL:** https://www.idocmarket.com/COLWA1/Document/Search.
- **Access terms:** Site Terms section 2 (https://www.idocmarket.com/Terms), read by hand on 2026-11-14, bars programmatic download. The recorded quote: the user agrees to access the site "manually and not programmatically". **Not re-read on 2026-12-31:** the brief allows no request to that site from this work and no archived copy could be opened. The connector stays off either way.
- **What was seen before the terms were read** (about 20 test searches, 2026-11-14): probate 2 filings and death certificates 9 between 2026-08-16 and 2026-11-13; trustee-sale notices naming a borrower, 1.
- **Freshness and date coverage:** not measured in production; the connector has never delivered.
- **Fields:** document type, recording number and date, parties, first legal description. **No parcel and no address.**
- **Qualified count:** 0. Completeness: owner from the filing, parcel 0%, so addresses 0%.
- **Death records elsewhere:** the Department of Health file (https://doh.wa.gov/data-and-statistical-reports/health-statistics/death, read 2026-12-31) comes with an agreement not to "use the information to contact any individuals". Certified certificates go only to qualified people (RCW 70.58A.530); the county health department offers no list.

### Trustee sale
- **Agency:** none; trustees publish in the county's legal newspaper, the Dayton Chronicle (contract through 2027-06-30, search excerpt).
- **Sources and terms:**

| Source | URL | Rule | Read 2026-12-31 |
|---|---|---|---|
| iDocMarket document images | https://www.idocmarket.com/COLWA1/Document/Search | As above, and images need a paid subscription | No |
| Dayton Chronicle | https://www.daytonchronicle.com/terms | "only for your personal, non-commercial use"; scraping barred | Search excerpt. robots.txt also closes the site to AI crawlers |
| Washington Public Notices | https://www.wapublicnotices.com/Terms-of-Use.aspx | "You may not engage in any screen scraping"; set damages per notice | Search excerpt |

- **Treasurer's tax foreclosure sale** (https://www.columbiacountywa.gov/531/Foreclosure, read 2026-12-31): the 2026-12-30 sale is to be rescheduled, with a new date after 2027-01-07. It is a yearly tax sale, not a trustee sale.
- **Counts and completeness:** none collected.

### Divorce
- **Agency:** Columbia County Superior Court Clerk. **URLs:** https://www.columbiacountywa.gov/430/Access-to-Court-Records, https://odysseyportal.courts.wa.gov/ODYPORTAL.
- **Access terms:** court rule GR 31(g)(4) (https://www.courts.wa.gov/court_rules/pdf/GR/GA_GR_31_00_00.pdf, full text read 2026-12-31): "commercial solicitation of individuals named in the court records is prohibited" for records distributed in bulk. It does not settle one-by-one lookups, and that silence is not permission. The clerk's subscription ($100 to $600 a year) does not mention commercial or automated use.
- **Digital Archives** (https://digitalarchives.wa.gov/Collections/TitleInfo/2291): case files 1985 to 2026, but robots.txt closes record pages to all crawlers.
- **Counts and completeness:** none collected. Court records name people, not parcels.

### Code violation
- **Agencies:** Columbia County (https://www.columbiacountywa.gov/69/Planning-and-Building), City of Dayton (https://www.daytonwa.com/181/Code-Compliance), Town of Starbuck (no official site found).
- **Access:** complaint forms and program descriptions only. No case list, so nothing to count.
- A records request would be the likely route. RCW 42.56.070(8) bars agencies from giving out "lists of individuals requested for commercial purposes", so ask how it applies first.

**No source clearly allows our use, so no automated request was made to any of them.** How they were read: GR 31 and the clerk's agreement in full; government pages through a page reader that summarizes; the two newspaper sites only as search excerpts. Someone should open the Dayton Chronicle, Public Notices and iDocMarket terms in a browser before relying on this table.

## The change of year

- `ownership_year` reads the newest tax year from the county's own form, so it moves when the county does, and it raises an error if the form has none (`tests/test_pacs_parse.py`, `tests/test_pacs_parcel.py`).
- A parcel owing only 2026 tax is not a lead on 2026-12-31 and becomes one from the first page read in 2027 (`test_a_2026_debt_becomes_a_lead_when_the_county_page_reaches_2027`). A page still dated 2026 is not promoted early, so the count climbs over days as the crawl comes round.
- Coverage counts every settled parcel whatever it owes, so the roll-over does not lower it.
- **Production check after 2027-01-01 00:00 UTC:** pending. It cannot run before that time. It must show the newest tax year in use, 2026 debts counted as prior-year, and coverage of 95% or more.

## Tests

`tests/test_columbia_strict_run.py` runs the real `run_scrape_job` on an isolated database and Redis. Only the network edges are replaced. The assessor page is a saved real page with the owner redacted; recorder pages copy the portal's layout with invented people. **With the policy switched off, all 19 hold tests fail.**

| Requirement | Test |
|---|---|
| Complete lead billed once, rerun not billed | `test_a_complete_lead_is_delivered_and_billed_once` (4 types) |
| Each missing field held, out of the CSV, and refused by the filter the dialer and webhook senders use (the senders themselves are not run) | `test_a_lead_missing_a_required_field_is_held` (4 types x 4 fields) |
| Later complete run delivers a held lead | `test_a_held_lead_waits_for_a_later_complete_run` |
| Verified zero; source failure never a zero | `test_a_proven_empty_answer_is_a_finished_run_with_nothing_billed`, `test_a_source_that_is_down_never_reads_as_zero` (4 types each) |
| Batch with a failed child is not reported complete | `test_a_batch_with_a_failed_child_is_not_reported_complete` |
| Formula in a name is inert in the CSV | `test_a_formula_in_a_scraped_name_is_inert_in_the_csv` |
| One account never sees another's leads | `test_another_account_sees_and_is_charged_nothing` |
| Python and SQL judge every row alike | `test_python_and_sql_judge_every_row_alike` |
| Cap: billed once and visible in list, CSV, delivered file and batch file, on 2026-12-31 and 2027-01-01 | `tests/test_columbia_tax_cap.py` |
| Never released by the background sweep; monitored | `test_no_address_late_delivery.py`, `test_qualification_quality.py` |

| Check | Result |
|---|---|
| Backend, CI's selection, cap branch | 11,505 passed, 44 skipped, 0 failed |
| Backend, CI's selection, strict-hold branch | 11,550 passed, 44 skipped, 0 failed. One of the six groups ran its tests and then froze on shutdown; it was stopped and rerun in four parts, all passed |
| ruff; OpenAPI check | Clean; up to date |
| Website type check, lint, unit tests, production build | Pass; 0 errors; 312 of 312; pass |

## Website check

Playwright Chromium against a local copy (real API, worker and database; invented people). 12 screens at 320, 375, 390, 430, 768, 1024, 1440 and 1920 px, light and dark: 192 views, no sideways scroll, no page or console errors. Exercised by hand-written script: county picker, single and batch setup, progress, failure, results, already delivered, held rows and their reasons, details, search, filter panel, sort, and CSV (11 of 11 rows, 2023 debts included, formula neutralized). A batch with one failed scrape reads "Completed with errors". Screenshots are kept outside the repository.

## Codex

One review per record type, 2026-12-31, on `origin/main...feat/columbia-strict-hold`:

| Type | Codex | Finding and answer |
|---|---|---|
| Tax delinquent | NO-GO, one Medium | The shared reader leaves out incomplete parcels before they can appear as held. Existing design, stated above. Never billed. |
| Probate | GO | None |
| Pre-foreclosure | NO-GO, one Medium | The recorder reader would accept a "FORECLOSURE DEED", a finished sale. Existing and switched off. Must be fixed before the connector is ever turned on. |
| Death certificate | NO-GO, one High | The hold accepts the deceased as the owner without comparing them to the title holder. This is the product's existing rule (`src/workers/tasks_helpers/enrich.py`): the lead names the deceased because heirs are the sellers, and shows the current title holder beside it. Switched off. |
| Trustee sale | GO | None |
| Divorce | GO | None |
| Code violation | NO-GO, one Medium | A code-violation run written straight into the database would be held under the generic policy. The app refuses to create one, and held is the safe outcome. No change. |

The cap change had its own reviews: first NO-GO (Ferry, unchanged on purpose, and a weak test, since strengthened), then **GO**.

**Final adversarial review:** no Critical or High in the code. The first pass was a NO-GO for blanks in this report and one overstated test claim, the second for one inaccurate journal sentence; all corrected, and the third is **GO**. It agreed the death-certificate point is not an open High for this change.

## Commits and production steps

| Change | Branch | State on 2026-12-31 |
|---|---|---|
| Tax cap | `fix/columbia-tax-cap-exempt`, PR 759 | Merged and live 2026-12-31 (f209d23e) |
| Strict hold, tests, this report | `feat/columbia-strict-hold` | Local; needs approval |
| Held-lead wording | website `feat/columbia-held-text` | Local; needs approval |

- No migration, setting or connector change in any of them.
- Order: cap, then strict hold, then the website text. The website is safe before or after.
- After the cap deployed, all 68 leads of the admin job pass the visibility rule (checked read-only 2026-12-31).
- Rollback is one revert each. Reverting only the cap hides leads again; it never re-bills.

## Risks and open decisions

1. **Public count.** Columbia is counted among 23 counties with one type live. Keep it or remove it.
2. **Permission.** An email asking the Auditor and Tyler for written permission is drafted, not sent. Without it, three types stay off for good.
3. **Low volume.** 65 leads today, about 144 in January, then mostly repeats. A repeat is never billed.
4. **Small balances.** There is no minimum debt, so a lead can owe a few dollars. The results page can filter by amount.
5. **Same-source dependence.** If the county changes its page, runs fail loudly within 10 days instead of delivering stale rows.
