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

## Phase 2 (owner 2026-11-28: "do all that left 1 by 1 with codex in the loop for snohomish")

Order: O1+O3 (strict qualification with an Assessor-verified owner), O2 (event-aware dedup), O5 (Tribune terms),
O6 (bounded live production runs, account confirmed first). Each on its own branch off main, never onto #685.

### O1/O3 measurements (2026-11-28, read-only, counts only)

- Structural checks on the 232 fresh (billed) Snohomish rows: 1 fails (a tax mailing that does not look like a
  street); parcels, owners, property addresses, TS numbers, auction dates, tax amounts and years all present.
- Owner check, lead party vs Assessor Roll `Owner` role (revision 2026-11-27, token containment, no names output):
  - stored NTS rows: pre_foreclosure 52/90 strong, trustee_sale 24/50 strong; every mismatch is a sale that has
    already happened, and every parcel's roll situs house number equals the lead's (no wrong parcels). So the
    mismatches are owner changes at or after the sale.
  - upcoming sales in the live cache (delivery time): 25/30 strong, 2 two-token, 1 one-token, 2 none.
  - tax (fresh 164): 148 strong vs Owner (160 strong vs Taxpayer), 6 two-token, 4 one-token, 6 none.
- Licensing: the zip's own terms cite RCW 42.56.070(8) (no commercial use of lists of individuals), the same
  clause already accepted for the taxpayer block. Reading `Owner` rows widens that; owner approved "do all".

### O1/O3 design (draft, for Codex)

- New policy `snohomish_v1`, stamped at insert (tasks.py) on Snohomish pre_foreclosure, trustee_sale and
  tax_delinquent rows. Unstamped history keeps today's rule; nothing re-billed or re-delivered.
- Enrichment: the roll index also stores `Owner` PartyNames per parcel. The Snohomish mailing step writes
  `owner_source='snohomish_assessor_roll'`, `owner_pin=<14-digit parcel>`, `owner_match` in
  {verified, partial, mismatch, absent, unavailable}. The lead's party_name stays the source party (grantor /
  taxpayer); the Assessor owner names are not added to the lead.
- Qualified = 14-digit parcel; party_name usable; owner_match = verified for this parcel; property address and
  mailing usable; event id (NTS: ts_number; tax: account_number + delinquent_amount > 0 + bill_year).
- States: unavailable -> enrichment_pending; partial/mismatch -> needs_review; absent -> not_qualified.
  Held rows are not billed (existing hold machinery, generalized from code_violation to a policy registry).
- Phases (5 files or fewer each): 2a roll owner index + owner_match enrichment; 2b policy registry in
  lead_qualification + stamp + hold; 2c API/results/export readers that assume the CV policy.

### O5 Tribune terms (researched 2026-11-28)

- snoho.com has no terms-of-use page; the only rights text found is the "Content Copyright 2026 Snohomish County
  Tribune" footer. Homepage meta robots: "noindex, follow".
- snoho.com/robots.txt: `User-agent: *` `Allow: /` with `Content-Signal: search=yes,ai-train=no,use=reference`;
  named AI-training crawlers are disallowed. BridgeLeads reads notices for lead data, not AI training.
- The PDF host (pacificpublishingcompany.media.clients.ellingtoncms.com) has no robots.txt (HTTP 404).
- The wapublicnotices.com terms ("may not ... exploit for any commercial purposes") cover that aggregator only;
  BridgeLeads never uses it (prior audit, unchanged).
- Notices are statutory publications (RCW 61.24.040); BridgeLeads extracts their facts, not the articles.
- Result: no explicit publisher restriction found. No code change. Whether to clear it is a counsel/owner call.

### Codex design review of O1/O3 (2026-11-28): reconciliation, all adopted

- High: a second policy name alone bypasses the gate (`is_subject`/SQL twin, holds, frozen reasons, readers are
  CV-only). -> policy dispatch in both twins, sibling-hold precedence, reader compatibility (phase 2c).
- High: owner verification must run per row independently of mailing (inline enrichment only visits rows missing
  an address; recovery only rows missing mailing); version the roll cache so a taxpayer-only index cannot pose as
  owner-capable. -> phase 2a.
- High: held Snohomish rows would stay frozen; release needs owner retry + policy-aware late delivery (claims,
  privacy, quota, charge atomically). -> phase 2d, or accept "delivered on a later run" after claim-transfer check.
- High: insert-only stamping misses rows from a resumed attempt. -> stamp/repair per run before delivery (2b).
- Medium: token containment is evidence, not verification. -> full normalized name match against one parsed
  Owner entry, person/entity type agreement; aliases, initials, joint ambiguity -> review.
- Rollout: shadow evidence first (no billing effect), measure yield, then policy behind a disabled switch, then a
  bounded cohort. Raw roll names never enter lead payloads (privacy erase scans subjects).

### Revised Phase 2 order

- 2a SHADOW: versioned roll index with Owner entries; per-row `owner_evidence` {source, revision, pin, match}
  (no names) written for Snohomish NTS + tax rows after enrichment; no effect on holds or billing. Measure.
- 2b policy registry + `snohomish_v1` evaluator (both twins) + per-run stamp/repair, behind a switch, default OFF.
- 2c readers (jobs, schemas, run_breakdown, results_category, qualification_quality) policy-aware.
- 2d owner retry + late release for held Snohomish rows.
- then O2, O6.

### 2a built (2026-11-28, branch `feat/snohomish-phase2-owner-evidence`, uncommitted)

- First cut (v2 mailing index with an Owner table) was REJECTED by Codex R1 and reverted; see below.
- `src/utils/owner_name_match.py`: strict matcher (full significant-token match on one parsed person or entity,
  same kind; shared surname / initials / person-vs-trust -> review).
- `src/workers/snohomish_owner_evidence.py` + hook in `tasks.py` before the hold step: per-row
  `enrichment_data.owner_evidence` {source, revision, pin, match, checked_at}, no names; best-effort, logged only.
- Expected yield with the strict matcher (prod rows + live cache, 2026-11-28 roll, counts only): upcoming sales
  25 verified / 3 review / 2 mismatch of 30; fresh tax 143 / 16 / 5 of 164; stored past-sale NTS rows lower
  (owner changes after the sale).

### Codex 2a review R1 (2026-11-28): NO-GO, 4 High, all adopted

- High, customer exposure: job results and batch leads serialize the whole `enrichment_data`. -> internal keys
  (`owner_evidence`) stripped in `ResultRow` and `BatchLeadRow` (`src/api/schemas.py` INTERNAL_ENRICHMENT_KEYS).
- High, mailing availability on rollout (versioned mailing index ignored healthy v1 files). -> mailing module left
  untouched; owner index is a separate module and file (`snohomish_owner_roll.py`) with its own manifest, backoff
  and canary (owner coverage of TAXPAYER parcels >= 0.95), so it can only ever make owner evidence unavailable.
- High, false VERIFIED: conflicting middle initials and JR/SR now block it; surname is inherited only across
  "&"/"AND", never across ",", ";" or "/"; entities must match in word order. Regression tests added.
- High, privacy: the owner index stores keyed HMACs of name tokens only (key from SECRET_KEY, fingerprint stored;
  a rotated key reads as unavailable), files 0600, superseded revisions deleted. No names stored or logged.
- Medium: one `UPDATE ... FROM jsonb_to_recordset` statement; guarded by id, job, user_id, parcel AND party;
  non-object payloads left alone; the step is its own Celery task (`record_owner_evidence_task`) under the job
  owner's RLS session, off the delivery path. Found while testing: the writer relied on RLS alone (the test role
  bypasses RLS and the other-tenant test wrote); added the mandatory `user_id` filter to read and write.

## Phase 1 deployed (2026-11-28)

- #685 merged 20:55:39 UTC as d33f394b (after resolving a BUILD_JOURNAL conflict with #684 by merging main).
- Railway api, worker, beat: SUCCESS on d33f394b. Prod alembic head 176. Snohomish connectors: the 3 live ones
  active + healthy; both dead probate rows gone. First D3 crawl in production: the next daily Tribune crawl.

### Codex 2a reviews R2-R4 (2026-11-28)

- R2 NO-GO: (High) comma-detached JR, overlapping-but-conflicting initials, entity single letters -> fixed;
  (High) raw archive/SQLite permissions + abandoned staging -> private 0700 dir, files created 0600, sweep;
  (Medium) refresh races, prune order, fingerprint on the lookup connection -> fixed; (Medium) hook before DONE ->
  queued only after finalize returns DONE, import guarded, apply_async(retry=False).
- R3 NO-GO: (High) O_EXCL stale-lock race -> fcntl.flock / msvcrt OS lock, lock file never deleted; (Medium) prune
  after failed manifest publish -> pruning gated on a published manifest; lookup retries once on the current
  manifest. Windows ACLs: dev-only gap, production is Linux.
- R4: no High. Mediums fixed: the whole lookup (fingerprint, revision, rows) is retried, partial results dropped;
  the staging sweep runs only under the build lock. Low not done: a child-process-death lock test.
- Measurement caveat (Codex): a trust written with a middle initial on one side only ("SMITH JOHN A TRUST" vs
  "SMITH JOHN TRUST") reads `review`; kept conservative, count these before reading the verified rate.
- Tests: 200 passed (2a, matcher, workers, jobs, batch leads, finalize, mailing roll); full-suite noise checked
  against clean main (same 243 ids: branch 336 passed, main 2 flaky failures).

### O2 event-aware dedup: measured, no change (2026-11-28)

- The billing claim is `delivered_records (user_id, dedup_hash)` with `dedup_hash` = parcel|address (frozen; it is
  every county's billing key). Event identity must be the SOURCE event, not the record type: in Snohomish
  pre_foreclosure and trustee_sale are the same Tribune notice.
- Read-only check of every Snohomish `prior_run` duplicate against the row holding its claim (event = NTS
  ts_number, or tax parcel): pre_foreclosure 34 same event / 0 different; trustee_sale 38 / 0; tax 142 / 0.
  The other 3,124 tax duplicates are June 2026 history with no claim row left.
- Result: no Snohomish lead has ever been suppressed by a different event. Changing the frozen billing key would
  risk double billing in every county to fix zero cases here. Recommendation: no change; re-measure with the same
  query if Snohomish NTS and tax are ever run together by one account at volume.

## 2a deployed + O6 live runs (2026-11-28, owner admin account)

- #688 merged 22:05:22 UTC as 5dfa9128; api/worker/beat SUCCESS (active worker deployment e6cb2419 on 5dfa9128).
  First owner-index build in production: 315,725 parcels, coverage 0.9971, ~24 s on the first lookup.
- O6 runs via the app's "Run now" on the admin account's existing configs (skip tracing OFF, no email/webhook/
  dialer delivery). Read-only checks, counts only:

| Run | Job | Status | Found | New / billed | Already | Missing owner/parcel/property/mailing | Owner evidence |
|---|---|---|---|---|---|---|---|
| pre_foreclosure "tert" | 1cafed01 | done, 10 s | 10 | 10 | 0 | 0/0/0/0 (+ auction date, principal all present) | 9 verified, 1 review |
| trustee_sale "gyuy" | 33407d37 | done, 12 s | 30 | 19 | 11 | 0/0/0/0 (+ auction date, principal) | 26 verified, 2 review, 2 mismatch |
| tax_delinquent "ioip" | 260ee374 | done, 125 s | 1,588 | 8 | 1,580 | 0/0/0/0 (+ tax amount) | 1,370 verified, 176 review, 42 mismatch |

- The tax run's 1,588 parcels equal the dry-run count on the live file, so D4 (no doubled bills) is live.
- A false alarm, recorded honestly: the first row check ran before the shadow task had written (it writes ~25 s
  after DONE on a cold index); a "fix" switching to system_sync_session was written on the wrong theory (both
  helpers share one engine and role) and discarded unshipped.
- Live verified rate: NTS 35/40 (88%), tax 1,370/1,588 (86%). Under a strict policy those 5 + 218 leads would
  have been held for review instead of billed.

### Next: 2b design point for Codex
2a writes evidence AFTER DONE (Codex R2 moved it off the delivery path). A strict policy must judge BEFORE the hold
step, so 2b needs the evidence inline (warm index: milliseconds; cold build ~25 s), or a deferred hold with late
release (2d). To be decided with Codex before any 2b code.

### Codex 2b design consult (2026-11-28): option A, adopted

- Inline, cache-only verification right before the qualification hold; the post-DONE task stays as backfill.
  Never download or build on the run path: a published-index-only lookup with a ~2 s budget; missing, stale,
  wrong-key, busy or over-budget -> `unavailable`.
- States: unavailable/missing evidence -> enrichment_pending; review/mismatch -> needs_review; absent, invalid
  parcel or invalid event -> not_qualified. Frozen reasons, sibling holds, held rows never charged.
- Slices (<= 4 production files each): cache prep (owner roll, worker startup warm); 2b default OFF
  (settings, lead_qualification, tasks, plan_cap); 2c readers; 2d owner retry + late release.
- Production detail: the worker runs 4 replicas, each with its own /tmp, so each container warms its own cache
  at worker_ready (one per container; its pool processes share the disk cache).

### Cache prep slice (2026-11-28, branch feat/snohomish-2b-owner-cache, committed locally, NOT pushed)

- `resolve_owners_published` (run path: published index only, no download/build/lock; ~2 s budget; SQLite busy
  wait off; deadline checked before each batch, after reading and before each retry; late, missing, too-old or
  other-key -> all `source_unavailable`); `warm()` + `warm_in_background()` (spawned process, not a thread in the
  Celery parent); `worker_ready` handler warms each container's cache.
- Codex R1 NO-GO (High budget overrun; Medium parent-thread fork risk; Medium prune race) -> all fixed + tests.
- Codex R2 (after the usage-limit reset): NO-GO, (High) an answer assembled after the deadline was still
  returned -> deadline rechecked before opening and after the lookup returns; (Medium) a build cut short left the
  cache cold for 24 h -> 15-minute retry while nothing is published; zombie warm child.
- Codex R3: deadline and cold retry verified; (Medium) the boot-time warm child could still linger -> reaped on
  Celery's heartbeat_sent in the worker parent (production start.sh does not pass --without-heartbeat).
- Codex R4: GO. Its Low (the reap test did not prove a reap) fixed.

## 2b-i: snohomish_v1 policy twins (2026-11-30, branch feat/snohomish-2b-policy, committed locally)

- `src/api/lead_qualification.py`: `POLICY_SNOHOMISH`, `policy_of`, `stamp_snohomish` (+ record type), `snohomish_pin`,
  `party_fingerprint`, `_snohomish_reasons`, states (owner_pending / mailing -> enrichment_pending; owner conflict ->
  needs_review; else not_qualified), SQL twin `_snohomish_checks_sql` dispatched by policy in `qualified_sql`.
  Qualified = 14-digit parcel, usable party, CURRENT verified evidence (owner roll, same pin, same party_fp), property
  + mailing, event (NTS: ts_number + auction_date; tax: finite amount > 0, bill year, account number).
- `src/workers/snohomish_owner_evidence.py`: shared pin rule, `party_fp`, `published_only` (run path) resolver.
- Not wired: nothing stamps snohomish_v1 yet, so production behaviour is unchanged.
- Codex R1 NO-GO (High NaN parity; Medium jsonb cast, collation, parcel rule) -> fixed; found a JSON-number pin that
  verified in SQL only -> every evidence field must be a JSON string. R2 no High (collation, stored-row parity) ->
  fixed. R3 GO; its Medium (tax account number) fixed. Accepted, fail-safe: `\u0000` json strings and out-of-range
  numbers can abort a read or the evidence merge (row stays pending/held, never billed; same as the CV twin).
- Deferred by Codex to 2b-ii: write evidence BEFORE the claim transfer (transfer filters on actionability); freeze
  reasons with auction_date / delinquent_amount / delinquent_bill_year in the hold RETURNING; scope sibling holds per
  policy; verify held rows stay out of billing, export and paid trace.
- Deferred to 2c: schemas reason vocabulary (owner_pending, owner_not_on_record), jobs _shown_reasons by row policy,
  run_breakdown vs results_category agreement, Snohomish-scoped quality monitoring; 2d: release.

## 2b-ii: switch, run-path prep and hold (2026-11-30, branch feat/snohomish-2b-policy, committed locally)
- [x] `SNOHOMISH_STRICT_QUALIFICATION` (default false; settings + .env.example). Insert stamps snohomish_v1 + record type
  for Snohomish pre_foreclosure / trustee_sale / tax_delinquent while it is on.
- [x] `prepare_run` (snohomish_owner_evidence): a run is under the policy if the switch is on OR any row is already
  stamped (all-or-nothing); stamps every row, raises on a row that cannot carry the policy, clears a legacy
  no_address hold, writes evidence from the PUBLISHED index only. Runs BEFORE the survivor re-election and the claim
  transfer, fenced on the attempt (finalize_exit under the job-row lock, held through commit). A failure on a run
  under the policy fails the attempt unbilled (7th attempt-pinned fail path); fails closed if the stamp check errors.
- [x] Hold: mark_not_qualified_rows for the run (no separate no_address hold); siblings under either policy.
- [x] Survivor election ranks qualified snohomish_v1 rows first (dedup.sort_key_for); group columns gained tax fields.
- [x] Post-DONE shadow backfill never rewrites a snohomish_v1 row and is not queued for a strict run.
- [x] shown_condition: no already-delivered exemption for snohomish_v1 copies; run breakdown counts an unqualified
  strict copy as not_qualified. Legacy no-address late delivery excludes snohomish_v1 (its release is 2d).
- [x] Owner roll catches re-raise Celery time limits.
- Tests: tests/test_snohomish_strict_run.py (15, real run_scrape_job end to end incl. CSV bytes, index failure,
  mixed retries, unstampable rows, backfill skip, copy display/count, election, legacy holds, fence order).
  Regression set 1001 passed; ruff clean.
- Codex: r1 NO-GO (4 High: post-DONE evidence overwrite, already-delivered copy exposure, mixed-attempt stamping,
  election before evidence; 4 Medium), r2 NO-GO (attempt fence raised to High; legacy no_address hold on retry),
  r3 NO-GO (Medium: terminal cleanup on the fence exit), r4 GO. Accepted Low: the job-row lock spans the published
  lookup (2 s cooperative budget); a missed heartbeat retries next tick, far below the watchdog threshold.
- Switch stays OFF in production until 2c (readers: reason vocabulary, jobs shown reasons by row policy, quality
  monitoring) and 2d (owner retry + policy-aware late release).

### 2b shipped (2026-11-30)
- PR #698 merged 15:25:56 UTC (3e6480a1); api/worker/beat deployed SUCCESS 15:25:58. Verified read-only: switch unset
  (settings False in the worker), prepare_run present in the container, owner index rebuilt 15:26 (rev 1796040465000,
  315,725 parcels, coverage 0.9971, 0700/0600), alembic 176, 0 snohomish_v1-stamped rows, worker logs clean.

## 2c: readers (2026-11-30, branch feat/snohomish-2c-readers)
- [x] API reason codes owner_pending / owner_not_on_record (schemas + schema/openapi.json regenerated).
- [x] jobs._shown_reasons: frozen hold reasons only when the hold's policy is the row's policy.
- [x] Held back list also lists an unqualified snohomish_v1 prior-run copy without a no_address hold (CASE-guarded);
  agrees with run_breakdown and shown_condition. Held/no-address/late tab counts are 0 until the run delivered.
- [x] qualification_quality: unheld_unqualified / outbound_held / released_without_charge cover Snohomish strict
  runs (outbound also catches unqualified strict copies, live); yield, reasons and unstamped stay CV-only.
- Tests: tests/test_snohomish_results_api.py (real GET /results), Snohomish cases in test_qualification_quality.py.
  Regression set 1308 passed. Codex consult adopted; review r1 NO-GO (4 Medium), r2 GO.
- Open Lows: FE deep-link redirect on a zero count mid-run; frozen-snapshot GET breakdown test; skip the count
  aggregate before done. FE (bridgeleads-web lib/held-reasons.ts) needs labels for the two codes and honest
  enrichment_pending copy before the switch flips. Switch stays OFF until 2d (owner retry + late release).

### 2c shipped (2026-11-30)
#700 merged 16:22 UTC (a3bf9d83), deployed and verified read-only. FE labels: bridgeleads-web branch
feat/snohomish-held-reasons (1c3f4a7, local): owner_pending/owner_not_on_record words, policy-aware copy, no
automatic-delivery promise for snohomish_v1, isHeldBack mirrors not_qualified_condition. Codex r3 GO.

## 2d-i: late release (2026-11-30, branch feat/snohomish-2d-late-release)
- [x] cv_late_delivery: third hold _HELD_SNOHOMISH behind SNOHOMISH_LATE_DELIVERY_ENABLED (default false, .env.example);
  qualified_sql decides it; the switch counts in the early return; the proof's policy is read from the locked row.
- [x] Claim transfer (dedup._transfer_one_claim): a row with a late_delivery proof counts as delivered, so a later
  run never takes its claim and bills it again (pre-existing gap for every late-delivery type).
- [x] Malformed json robustness (Codex): every late-delivery WHERE read is guarded by pg_input_is_valid(doc, 'jsonb')
  (a \u0000 escape makes json -> raise even on another key, and in a seq scan even on another row); such a row is
  never a candidate, so it cannot abort a tick or fill an account's slots. Claim transfer skips such a candidate and
  counts such a holder as charged (conservative). SQL NULL keeps its old behavior. Prod Postgres 17.6.
- [x] run-log phrase "held back by the lead check" (both policies).
- Tests: tests/test_snohomish_late_release.py (17), a transfer regression in test_claim_transfer.py; negative
  controls run for the claim guard, the json guards and the NULL control. Related suites 911 passed.
  Codex consult + r1-r5 NO-GO (all fixed), r6 GO.
- Next 2d-ii: owner retry for held rows (owner_pending daily; review/mismatch/absent on a new roll revision or
  daily within 30 days), resolve before locking, recheck under the row lock, never overwrite a newer answer.

## 2d-ii: owner retry (2026-11-30, branch feat/snohomish-2d-owner-retry, stacked on 2d-i)
- [x] snohomish_owner_evidence.retry_held_owner_evidence + beat retry-held-snohomish-owners (:04/:24/:44, a
  minute before each late-delivery tick), behind SNOHOMISH_LATE_DELIVERY_ENABLED.
- [x] Selection: held snohomish_v1 original, not late, still holding its claim, done run within 30 days, and
  lead_qualification.snohomish_owner_retryable_sql (only the owner keeps it held; twin test vs Python reasons);
  due when checked_at is missing, not the writer's ISO shape, older than 24h or more than 24h ahead.
- [x] Owners resolved before any write (local index, build-capable path); one single-row UPDATE per row that
  repeats every rule and compares the observed evidence, so an overlapping tick, a late delivery, a lost
  claim or a lost detail wins. Every json read guarded by pg_input_is_valid.
- Tests: tests/test_snohomish_owner_retry.py (19, real owner index, no network), twin test in
  test_snohomish_qualification.py. Related suites 771 passed. Codex r1 NO-GO (2 High, 2 Medium, 1 Low),
  r2 NO-GO (1 Medium), r3 GO.
- Before the switches flip: FE PR (bridgeleads-web feat/snohomish-held-reasons) and this backend PR merged.

## Live (2026-12-01)

- Shipped: FE #346 (00:56 UTC), BE #704 2d-i + 2d-ii (01:36 UTC), #705 late-delivery speed fix (03:41 UTC: a
  strpos key prefilter before the jsonb guard; discovery 2.75 s -> 1.2 s, full tick 7.6 s -> 2.9 s on ~272k rows).
- 03:49 UTC: owner turned on SNOHOMISH_STRICT_QUALIFICATION and SNOHOMISH_LATE_DELIVERY_ENABLED on api, worker
  and beat; verified both read true; first retry and late-delivery ticks ran clean.
- Live test runs on the admin account (skip tracing and outbound delivery off), all rows prior_run copies:
  - trustee_sale "gyuy" 6a614157: 30 found, 0 new, 26 already delivered, 4 held (2 review, 2 mismatch), 0 billed.
  - tax "ioip" c9b8551a: 1,588 found, 0 new, 1,370 already delivered, 218 held (176 review, 42 mismatch), 0 billed.
  - Results page Held back tab, reasons and "Earlier run" panel checked in the browser.
- Found on the tax run: the roll's situs "UNKNOWN UNKNOWN" counted as a usable address (246 of 1,370 verified).
  Owner: hold them. #706 (07:41 UTC): an all-UNKNOWN address counts as missing under snohomish_v1; the gate monitor
  judges Snohomish runs started from 2026-12-01 04:20 UTC only (no strict lead had been delivered as new before).
  After it, the tax run lists 1,124 already delivered / 464 held (frozen cards keep 1,370 / 218).
- Not yet seen on real data: the hold of brand-new leads, the owner retry and the late release. No new Snohomish
  notice since 2026-11-27. A one-time scheduled task (Claude app) runs "tert" after the 2026-12-03 Tribune crawl,
  only if new notices arrived, and reports.
- 2c Lows closed (chore/snohomish-2c-lows): the Results tab-count query no longer runs before a run delivered; an
  API test pins the frozen run counts against the live tabs. FE: held wording now that late release is on, and the
  empty-tab redirect mid-run.
- Still open (owner / counsel): O5 Tribune terms; O4 blocked sources (probate, divorce, death certificates, code
  violations, tax-foreclosure list; Everett / Mukilteo / Arlington / Monroe code portals need a terms review).

## One charge per auction notice (owner, 2026-12-30: "Once")

Snohomish pre_foreclosure and trustee_sale read the same Tribune notices, and since migration 180 each record type
claims a property on its own, so one notice could be charged under both. Found on admin runs only.

Plan: reuse the King filing rule (src/workers/tasks_helpers/king_filings.py), which already covers concurrent runs,
held rows, late delivery, re-runs and purged rows. No migration.
- [x] Per-county rules in king_filings: Snohomish pairs pre_foreclosure with trustee_sale, keyed by the trustee's
      sale number, or by REF-<deed recording number> plus the auction date (17 of 118 notices print no sale
      number); APN- is no key. King behaviour unchanged.
- [x] Switch SNOHOMISH_NOTICE_ONE_CHARGE (default off), in settings.py and .env.example.
- [x] A row waiting on another run goes to late delivery under the hold its policy releases.
- [x] Tests: both directions, held or failed first run not counted, other notice on the property still charged,
      concurrent runs, late delivery, switch off, King suite unchanged.
- [x] Codex review and security review.
- [x] Owner approval to push and open the PR (2026-12-30).
- [ ] Owner approval to merge, then to switch on.

Result (2026-12-30): not merged, switch off everywhere. Replayed read-only on the admin run af3b1d27: 6 of its 13
billed leads would have been hidden, the same 6 already charged as pre_foreclosure; lookup 0.12 s. No customer
account had a notice charged under both types. Codex r1 NO-GO (2 P1 on waiting rows, fixed; P2 scan cost, measured,
no change), r2 GO. A same-type later notice on a delivered property stays under the property rule, as before.
Codex r3 on the REF- key: NO-GO (High) for a notice printed first without and later with a sale number. Kept as a
known limit: measured on production, 0 Snohomish cases on the same auction date (1 of 17 changed number and date
together, which is another notice here). It fails towards today's behaviour, a second charge, never a hidden lead;
matching on property and day instead could hide a second loan's sale.
