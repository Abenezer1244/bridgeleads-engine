# Snohomish County, WA: seven record types, reliability audit (2026-11-27)

Branch `feat/snohomish-wa-seven-record-types-reliability` (worktree `.claude/worktrees/new-session-eca1fd`,
off main 5dfd8a98). Nothing committed or pushed. Builds on `docs/audits/snohomish-coverage-audit-2026-09-13.md`.

## Baseline (measured 2026-11-27, read-only prod query, READ ONLY txn, counts only)

All Snohomish jobs ever: 21, all `done`, all manual/batch triggers, 4 distinct accounts. Last run 2026-10-17.
No failed, partial or stuck jobs. Connectors: 3 active + healthy, 2 inactive dead rows (probate).

| Type | Live | Source | Runs | Positive | Done+NULL count | Rows stored | Notes |
|---|---|---|---|---|---|---|---|
| pre_foreclosure | yes | Snohomish County Tribune Legals PDF (NTS) | 14 | 2 | 12 | 90 | 0 missing owner/parcel/property/mailing |
| trustee_sale | yes | nts_notices cache of the same Tribune PDFs | 4 | 1 | 3 | 50 | 0 missing owner/parcel/property/mailing |
| tax_delinquent | yes | Treasurer Current Tax List (bulk file) | 3 | 1 | 2 | 5,683 | 2,251 city-only mailings, all June 2026, all duplicate rows, none fresh since |
| probate | no | dead inactive row + `SnohomishWaProbateScraper` (recorder) | 0 | | | | |
| code_violation | no | | 0 | | | | |
| divorce | no | | 0 | | | | |
| death_certificate | no | | 0 | | | | |

Definitions: "Positive" = `status='done' AND records_found > 0`. "Rows stored" = `results` rows joined to
Snohomish jobs, all time. Missing = `coalesce(trim(field),'')=''`. City-only mailing = matches
`^[A-Za-z .'-]+,? [A-Z]{2},? [0-9]{5}(-[0-9]{4})?$`.

Last 90 days: pre_foreclosure 14 found / 7 new / 7 already / billed 44; trustee_sale 11 / 5 / 6 / billed 12;
tax_delinquent 1,679 / 7 / 1,672 / billed 164 (billed totals include the pre-column September runs).

## Historical problems from the brief: status

- A. Pre-foreclosure missing mailing: not present in stored data. 0 of 90 rows lack a mailing address, 0 equal
  the property address, 0 placeholders. Fixed by #275 / #343 / #346 (Assessor Roll taxpayer mailing).
  The 2,251 city-only mailings are June 2026 tax rows that predate those fixes; all are `is_duplicate`.
- B. Trustee sale "silent September failures": the 09-02, 09-13, 09-18 runs are `done` with NULL
  `records_found` because the column did not exist until migration 099 (2026-09-20). They billed 6, 1, 0
  leads, so they were not empty failures. #598 (2026-11-06) now refuses done-without-count.
  The crawler heartbeat is healthy as of 2026-11-27 10:45 UTC; 30 upcoming sales are cached.
- C. Missing auction date / principal: 0 of the last 120 days' cached notices lack auction date or
  principal; 3 lack a property address. Pre-foreclosure here IS the NTS, so every lead has a notice.
- D. Owner quality: party = NTS grantor (source-reported borrower), not a verified current owner. See O3.
  38 NTS parcels are stored dashed (`999999-999-999-99`); `property_identity.normalize_parcel` strips
  dashes, so overlap/dedup are unaffected (display only).
- E. Duplicates: 0 rows marked already-delivered from another account. 44 trustee_sale/pre_foreclosure
  rows were suppressed as the same Tribune notice delivered under the other type (correct, no double bill).
  0 tax-to-NTS cross-type suppressions so far, but the rule exists (O2).

## Defects found this session

- D1 `src/scrapers/sources/nts_pdf_archive.py:97` `_SLIP_DAYS = (0, 1)`: the self-heal never probes an
  issue published 2+ days late. The 2026-09-23 issue was published Friday as `Legals - 9-25-26.pdf` and was
  never cached. Impact measured: 0 notices lost (all 9 were cached from their other publication, RCW 61.24.040
  requires two). Latent: a notice whose other run is also missed would be lost. Fix: `(0, 1, 2)`.
- D2 (cleanup) `src/scrapers/king_wa_probate.py:1291` `SnohomishWaProbateScraper` + 2 inactive connector rows
  point at the recorder (login required since 2026-03-02, automated access banned). Dead code.

## Sources re-verified 2026-11-27 (research pass + bounded probes)

- County website terms: still ban "high-volume, automated, electronic processes" and data mining.
- Recorder (LandmarkWeb, snoco.org/RecordedDocuments): free account required since 2026-03-02; same bans.
- Superior Court: Odyssey documents need a paid subscription ($100-$600/yr); user agreement not read.
  GR 31(g)(4) bulk-for-solicitation ban (prior audit).
- Treasurer Current Tax List: DocumentCenter/View/152510, updated 2026-11-02. Scraper has a freshness gate.
- Tax foreclosure lists (2026, auction 2026-12-03 on Bid4Assets): click-through RCW 42.56.070(8) commercial ban.
- Assessor Roll CSV: modified 2026-11-27; license bans commercial use of lists of individuals; owner accepted
  that risk for the taxpayer mailing block only (2026-09-19).
- Code enforcement: county now has a PDS Map Portal (active cases only) and Records Portal; no public case
  layer in the anonymous gis.snoco.org service directories; unincorporated only. Everett eTRAKiT has a case
  lookup by number/address; other cities: complaint forms only or not checked.
- Death: snohd + DOH restrict certificates to eligible relationships; RCW 70.58A.540; public index ends 2017.

- D3 (Codex High, verified in code) `trustee_sale.py:75-100` trusts the crawl heartbeat, which
  `nts_crawler.py:881` renews after any readable issue, new or not. If the Tribune kept linking an old PDF the
  heartbeat stays healthy, the cache drains as auctions pass, and a run ends DONE "0 auction leads", a false
  verified zero. Same exposure in `snohomish_wa_pre_foreclosure.py` (it would deliver an old issue's notices).
  Not observed today (newest issue 2026-11-25). Fix: also treat the newest `issue_date` older than 21 days as
  stale (sources without issue dates unaffected); pre_foreclosure refuses an issue whose URL date
  (`issue_date_from_url`) is older than 21 days.

## Codex pre-implementation review (2026-11-27): reconciliation

- High, stale issue behind a healthy heartbeat: ADOPTED as D3.
- High, pre_foreclosure past/cancelled sales + "Month D, YYYY" dates: date part REJECTED with reason. 20 of 90
  rows carry an auction-date stand-in in `date_recorded`; owner decision 2026-09-15 (`src/utils/source_dates.py`
  header) keeps it as written and blank in the Date column, because `date_recorded` feeds the frozen dedup hash.
  Past-sale part: 0 observed (no lead with auction before its run); covered by D3's issue-age gate.
  Cancellation part: not observed; noted, not built.
- Medium, D1 incomplete: ADOPTED. Scope the +2 day slip to the Snohomish source only, never probe a date after today.
- Medium, tax all-capped raise: REJECTED for practice, `tax_cap_min_year` floors at last year (#276) so a real
  file always has eligible parcels. Repeated parcel/year lines double-counting `owed`: measure in the dry run.
- Low, D2 safe: ADOPTED. Delete only inactive Snohomish WA probate rows by exact class; keep migration 006
  downgrade working (it re-inserts the class path as data only, no import).
- Low, report-only qualification counts / "notice grantor" label: owner decision (O1/O3), not built.

## Phase 1 (owner OK 2026-11-27): done, committed locally, not pushed

- [x] 1a, D1: per-source `slip_days` in `nts_pdf_archive.py` (Snohomish (0,1,2), King (0,1)); never probes a
      day after today. Tests: Friday recovery, no future day, King unchanged.
- [x] 1b, D3 (final shape after Codex): `nts_crawler._crawl_pacific_publishing_pdf` neither ingests nor renews the
      heartbeat for a linked issue whose filename date is over 21 days old (`issue_age_reason`); it reports
      "0 discovered" so the barren alert pages as a discovery failure. The archive sweep still runs.
      `snohomish_wa_pre_foreclosure` refuses an old linked issue before download. Applies to King's
      Queen Anne crawl too (same function). A sale-free current issue and an undated filename still renew.
- [x] 1c, D2: `SnohomishWaProbateScraper` removed; migration 176 deletes exactly the 2 dead rows (read-only prod
      preview matched c3116f0c... and 7561bdc9..., nothing else).
- [x] 1d, D4 (found by the dry run): the tax file repeats a bill once per taxpayer; the parser summed both.
      Now an exact numeric repeat of a year's amounts is skipped; differing same-year amounts are summed as before
      and counted. Live 2026-11-02 file: 190 repeated pairs, 1 delinquent parcel affected (balance was doubled).
- [x] Dry run on live sources (no DB): Tribune 11-25 10/10 parsed; Treasurer file 326,064 rows, 0 malformed,
      1,588 delinquent parcels.
- [x] Tests: 319 passed across the NTS/trustee/tax/probate/crawler suites (baseline 76 for the NTS core); ruff clean.
      mypy is not configured in this repo (not in CI, not installed), so no type check ran.
- [x] Codex: 4 rounds, final GO (details in the review section below).

### Codex Phase 1 diff review

- R1 NO-GO: D3 measured the newest issue that produced a notice (a sale-free issue would fail a real zero);
  D4 dropped a differing same-year bill; 176 DELETE too broad. All three fixed as above.
- R2 NO-GO: the crawler ingested the stale PDF before the age check (refreshing `fetched_at`). Fixed. Mediums
  adopted: Decimal amount compare, billed/levy assertions, dated Queen Anne case, stale-with-real-blocks test.
  Rejected: UTC "today" in the archive sweep (my change only removes future probes; pre-existing).
- R3 NO-GO: the archive sweep can still refresh the no-heartbeat `fetched_at` fallback. Codex downgraded it to a
  pre-existing Low after evidence: both `nts_crawl:snohomish` and `nts_crawl:king` heartbeats exist in prod and
  no code path deletes them. GO.

## Merge prerequisites

- Re-chain migration 176 onto the real head at merge time (173-175 are taken on other branches); verify one head.
- Run the Pre-Launch security prompt (§15) before deploy; deploy and the 176 data delete need owner approval.

## Owner decisions (no code until decided)

- O1 Strict server-side qualification (code_violation policy) for NTS + tax types: billing change, needs impact
  assessment. Snohomish data today would pass (0 gaps in 90 days).
- O2 Billing dedup key is per user `parcel|address`, no record type or event: a new foreclosure on a parcel the
  user already got from the tax list would read "Already delivered". All counties; frozen by design.
- O3 Verify NTS grantor against the Assessor Roll "Owner" role: widens the licensed ingest beyond the taxpayer block.
- O4 Keep blocked: probate + divorce (GR 31, Odyssey agreement, account-gated recorder), death_certificate
  (RCW 70.58A.540), code_violation (no public case dataset with owner/status; county ToS), tax-foreclosure list
  (RCW 42.56.070(8) acknowledgement). Everett code cases: eTRAKiT lookup exists; needs terms review before any build.
- O5 Tribune publisher terms still unlocated (prior audit kept it under legal review).
- O6 A bounded live production run per type (creates jobs and may bill): only with approval.

## Not done / not checked

- Playwright UI QA: nothing UI-facing changes in Phase 1.
- Odyssey Subscription User Agreement PDF, Everett eTRAKiT terms, Mukilteo/Arlington/Monroe.
- Per-type Codex reviews for the four blocked types review blocker evidence only.
