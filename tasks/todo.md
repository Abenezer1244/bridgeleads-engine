# Dashboard lead charts redesign (2026-12-04 → 12-12; ALL PHASES LIVE, see BUILD_JOURNAL)

Goal: the three lead charts (daily trend, top counties, record types) read correctly on real data: mostly-zero days with a few spikes from new counties loading their backlog. Inspiration: Vercel status / GitHub Pulse (a bar per day), Plausible (bar behind each row), Simple Analytics (labels on spike days), GitHub Pulse (one summary sentence).

Codex consult 2026-12-04, reconciled:
- A county's first lead day can NOT identify a backfill (a first run can span midnight; routine leads land the same day; a new record type in an old county is a second backfill). Use job attribution instead: a "first productive run" = the first DONE job (ordered by created_at, id) with at least one qualifying lead, per scraper config (= county + record type). Plain `first_lead_date` was dropped.
- Excluding whole days for an "ongoing" comparison is wrong: subtract first-run leads in BOTH periods and keep every day.
- One county-by-day aggregate statement feeds trend, county totals and ranks, so they can't disagree when a job flips to done between two queries.
- Sparklines per row: deferred (90 bars in a tiny strip is unreadable; the 'other' row mixes counties).

## Phase 1: frontend only (bridgeleads-web, 3 files, ships alone)
- [x] LeadsTrendChart.tsx: LineChart -> BarChart, one bar per day; empty days stay empty; busiest-day marker kept with its text; keyboard walk of days + "Daily counts" table kept; all-zero window still shows the empty note.
- [x] TopCountiesBars.tsx, RecordTypeMix.tsx: light bar behind each row (fill = share of the largest rendered row, since 'other' can be the largest), "227 · 30%" on the right (percent of the window total). Check narrow widths, long names, text contrast over the fill.
- [x] Title (OWNER DECISION): keep "Leads down 69%" until Phase 3, or a neutral "Leads per day" now (Codex recommends neutral; it would also stop the extra 90-day fetch until Phase 3).
- [x] Rig check (desktop + 375px, light + dark), tsc + eslint + build, Codex review, PR, CI, owner merge OK, verify prod.

Phase 1 review: LIVE as bridgeleads-web #409 (f89a22e5, dpl_CWeYtkkZ). Owner chose the neutral title "Leads per day"; the 90-day comparison fetch and compareLast30/comparisonCopy were removed. Row fills and shares were done in RankedBars (_lib.tsx), not the two list files. Codex FAIL then PASS: share text moved to text-primary, chart-local --lead-bar (#004041 light / #52c4c3 dark) for 3:1 bars, Bar shape instead of the deprecated Cell. Not tested: Safari, real account data.

## Phase 2: backend (bridgeleads-engine, 3 files: analytics.py, schemas.py, tests/test_analytics.py)
- [x] One county-by-day aggregate (same base filters, tenant-scoped joins) derives trend, by_county and its ranking; top 8 ranked once by window total, ties broken by county then state; tail summed per day into 'other'.
- [x] Additive fields: TrendPoint.first_run_leads (leads that day from first productive runs); AnalyticsSummary.first_runs: [{county, state, record_type, first_day, leads}] (all such runs whose leads fall in the window, computed BEFORE the top-8 fold); CountyCount.daily is NOT added (no sparklines yet).
- [x] Pre-existing bug found by Codex (owner OK, fixed in 2b): NULL-county rows group by state, so the API can emit several 'unknown' rows. Collapse to one.
- [x] Performance: EXPLAIN (ANALYZE, BUFFERS) of the first-productive-run lookup on the largest tenant, read-only on production, before merge. Eligibility looked up only for configs that have leads in the window.
- [x] Tests (real test DB): first run spanning midnight; routine leads on a first-run day; new record type in an existing county; first run of a county folded into 'other'; tie across states at rank 8; a config's earlier DONE job with zero qualifying leads is skipped; sum(trend) == sum(by_county); cross-tenant isolation (another user's earlier job never makes a run "not first").
- [x] Self-review + security §14, Codex review, PR, CI, owner merge OK, deploy check.

Phase 2 review (2026-12-04): built, split in two PRs for the 5-file rule. 2a = migration 182 partial index jobs(user_id, scraper_config_id, created_at, id) WHERE status='done' (CONCURRENTLY, pattern of 178) + model + env.py + tests. 2b = one grouped statement (win CTE -> per-scraper LATERAL first-productive-run probe on plain `results` -> MATERIALIZED first_jobs -> group by day/scraper/first BEFORE the scraper_configs join), pure _rollup, additive schema (first_run_leads, first_runs), openapi.json, 8 new tests. Fixed the one-'unknown'-per-state bug. Synthetic EXPLAIN (local): 24-65 ms normal account; 200-scraper/70k-row account 24 ms (30d) / 177 ms (90d), also under force_generic_plan. Dead ends: inlined first_jobs CTE ran the probe per lead (36,520x, 10 s); per-lead scraper_configs join cost ~400 ms; status bound as a parameter would defeat the partial index in a generic plan (now a SQL literal). Codex: consult reconciled, review FAIL -> fixed -> PASS. OPEN GATE (Codex High): production EXPLAIN before merging 2b. The app role has RLS enforced and users is not readable to it, so the owner's account id is needed; or the owner accepts the synthetic evidence. Integration tests are excluded from CI's default run; run locally on a guarded test DB (17 analytics, 216 job/analytics tests pass).

## Phase 3: frontend (after Phase 2 is live; <=5 files: api-types.generated.ts, lib/api.ts, LeadsTrendChart.tsx, _lib.tsx, page.tsx)
- [x] One marker per first-run day; county and record type in the tooltip and in a text list for screen readers.
- [x] Summary sentence: "759 leads in 30 days; 455 came from first runs of 3 new scrapers."
- [x] Optional (OWNER DECISION): "Ongoing leads up/down X%" with first-run leads subtracted in both periods (from the same 90-day answer).
- [x] Old-response guard: missing new fields -> Phase 1 chart, no crash.
- [x] Same verification and ship steps as Phase 1.

Phase 2/3 review (2026-12-12): LIVE. BE #719 (migration 182), #720 (one statement + first runs), #723 (per-day first-run counts), #724 (ongoing comparison, periods end yesterday); FE #416 (first-run marks), #417 (per-day names), #418 (ongoing line), #419 (arrow-key announcements). Production EXPLAIN on the owner's account (read-only): 30d 21 ms, 90d 130 ms. Codex reviewed every PR; all findings fixed before merge. Not tested: real screen reader, Safari.

---

# Idempotent run start: POST /jobs idempotency key (branch feat/job-create-idempotency, off main 8d46116c)

Owner, 2026-12-04: close the dashboard's last open item — a lost POST /jobs response plus a retry must
never start a second run — with full server-side idempotency, AND make the dashboard treat
409 run_in_flight as "your run is already going" (bridgeleads-web, Phase 2).

Today: `enqueue_scrape_job` already refuses a second ACTIVE run per config (409 run_in_flight, unique
index uq_jobs_one_active_per_config, migration 104). The gap is a retry that arrives after the first
run FINISHED (or was cancelled): it starts a new run.

## Plan
### Phase 1 — backend (this repo)
- [ ] Migration 181: `jobs.idempotency_key VARCHAR(64) NULL` (metadata-only add, lock_timeout) + UNIQUE
      index `uq_jobs_user_idempotency_key (user_id, idempotency_key) WHERE idempotency_key IS NOT NULL`,
      built CONCURRENTLY in an autocommit block (pattern of 130/178).
- [ ] `JobCreate.idempotency_key: str | None` (body field, not a header: the BFF forwards only
      content-type/accept). 8-64 chars, `[A-Za-z0-9_-]`.
- [ ] `create_job`: with a key, look up the user's job with that key FIRST (before every gate):
      found + same scraper_config_id -> return it (201, same JobResponse; audit `job_create_replayed`;
      no enqueue, no quota/billing effect); found + different config -> 422 `idempotency_key_reused`.
      Not found -> existing path, job row carries the key. Concurrent same-key insert -> the unique
      index raises; rollback, re-read, return the winner (the one-active index already handles the
      same-config race as 409; the key index is checked first).
- [ ] Model column + `_integrity_error_fields` handling for the new index name.
- [ ] Tests (real Postgres): replay returns same job after it finished; replay while active; key
      reused for another config -> 422; no key -> unchanged (409 run_in_flight, new run after done);
      keys are per user (another user's same key is independent); invalid key -> 422; migration
      up/down via MigrationContext.
### Phase 2 — bridgeleads-web
- [ ] `createJob(..., { idempotencyKey })`; Quick start keeps one key per stranded attempt in
      `_quick-start.ts` (reused across retries, cleared on success).
- [ ] 409 `run_in_flight` from Quick start -> open `/live/{job_id}`, clear the stranded attempt.
- [ ] Regenerate API types if the schema drift check needs it.

## Risks
- Deploy order: backend (migration + accepting the field) BEFORE the frontend sends it; an older
  backend would 422 an unknown field? -> check JobCreate extra handling (extra="ignore" vs forbid).
- Key retention: keys live as long as job rows (no TTL); uniqueness is per user, clients send UUIDs.

---

# Dedup scoped by record type (branch feat/dedup-by-record-type, off main a3bf9d83)

Owner decision 2026-11-30: each record type is its own lead. Today delivered_records is UNIQUE(user_id, dedup_hash), so a property delivered as probate hides it from that user's later tax run. dedup_hash itself stays FROZEN (property_identity.legacy_strong_signature).

Design (Codex consult 2026-11-30, reconciled):
- delivered_records gets a NON-NULL `record_type` scope. Backfill from first_job -> scraper_configs (tenant-checked), else first_result -> job -> config; unresolved claims get the reserved scope `*` = legacy wildcard, blocking every type (keeps them from billing twice). No new `*` claim is ever written after cutover, so a NOT EXISTS legacy guard on both claim writers is race-free.
- Rollout behind DEDUP_SCOPE_BY_RECORD_TYPE (default off). Off = today's behaviour exactly, with the old UNIQUE(user_id, dedup_hash) still in place. Old constraint dropped in a LATER migration, after old workers drain; then the owner flips the switch.
- One job = one scraper config = one record type (Codex confirmed), so config.record_type is the scope.

Phases (each <= 5 files, Codex review, owner OK before the next):
- [x] P1 migration 179 (was 177; renumbered after main took 178): nullable empty column only (IF NOT EXISTS, shape check), models.py, tests. Codex NO-GO on the first draft's backfill: an old worker's claim transfer can move a typed claim to another run, so any early type can go stale. Backfill moved to the cutover.
- [x] P2 (Codex GO; 888 claim tests pass switch-off; legacy '*' never transferred) claim scope helper + DEDUP_SCOPE_BY_RECORD_TYPE (default off) + .env.example; claim writers/readers: tasks.py insert/owned/provenance stamp, dedup.py settled/transfer/take-unheld/blocker, cv_late_delivery discovery+lock. Every writer sets record_type; a transfer rewrites scope atomically with first_job/first_result. Flag-off identical to today.
- [x] P3 (Codex GO after 2 NO-GOs) enrichment across types. The same-type field copy (address, mailing, amounts, subject-gated contacts) joins only a claim of EXACTLY the run's type, so no amount crosses types and '*' never donates. New-lead contact reuse was tried and REMOVED (NO-GO: ran before the skip-trace switch, owner repair and privacy checks); the enqueue's subject-keyed cache (copy_cached_answer, keyed by account+owner, not type) already serves a new cross-type lead for free. settle_charged_unanswered: when scoped, a new lead is settled only if a claim of ANOTHER concrete type holds its property (exactly the old duplicate case), by result id.
- [x] P4 operator scripts (provenance backfill, stranded-claim release + backup record_type, orphan repair, two diags; fixed broken diag queries jobs.batch_run_id and delivered_records.job_id). Codex GO after 1 NO-GO (switch-off GROUP BY '').
- [x] P5 (this branch) read-only impact query scripts/diag_dedup_scope_impact.py: claims by the type the cutover gives them ('*' = legacy), stored-vs-resolved disagreement, prior-run copies hidden by another type (rows AND distinct properties, all time and 30 days), unknown run types. One REPEATABLE READ, READ ONLY snapshot. claim_scope.resolved_type_sql is the shared rule. Codex NO-GO on a first draft that built the composite key early (migration 178 beside the old key): with two unique keys, a race between two same-type claim inserts can raise 23505 on the non-arbiter key, so the key is built only in the window.
- [x] P6 built on feat/dedup-scope-cutover (migration 180, switch removed, fixtures typed; Codex GO to open the PR). MERGE ONLY IN THE OWNER'S WINDOW, runbook below. Was: P6 cutover branch (separate PR, merged ONLY in a maintenance window, owner approval): one migration, one transaction, refused while any job is active: LOCK delivered_records against writes; type every claim with resolved_type_sql (IS DISTINCT FROM); verify zero NULL and zero duplicate (user, property, type); SET NOT NULL; build UNIQUE(user_id, dedup_hash, record_type); drop UNIQUE(user_id, dedup_hash). Same PR: models.py key + NOT NULL, switch default ON (or the switch removed), switch-off tests retired, downgrade refused once any property holds two claims.

### Cutover runbook (P6: PR from feat/dedup-scope-cutover; owner-run; merge = deploy = migration 180)
Facts the steps rely on (start.sh): the API runs scripts/migrate.py at boot (advisory-locked); if 180 raises, the API boot exits and the transaction rolls back (DB stays at 179). Worker and beat never migrate: scripts/wait_for_schema.py holds their boot while the DB is behind (up to 900 s, then Railway restarts it) and LETS THEM START when the DB is ahead of their code, so an old worker can run against 180. A P6 worker against 179 fails every claim insert with 42P10 (loud, no misbilling).

Before the window
1. Run `python scripts/diag_dedup_scope_impact.py` (read-only) against prod; keep the output. `stamp disagrees` must be 0 (180 refuses otherwise; decide each first). `untyped` is what 180 will type. Read the volume proxy and decide go/no-go.
2. Rehearse: restore a recent prod snapshot to a scratch DB at 179 and run `alembic upgrade head` there; record table size, rows typed, total runtime and how long reads were blocked (from ADD CONSTRAINT to commit). Book a window longer than that.

The window (producers first, then consumers)
3. Stop beat (Railway: scale beat to 0) so no scheduled run, late delivery, sweep or canary is enqueued.
4. Gate job creation: scale the API to 0 so no Run now / batch can create a pending job. (start.sh runs migrations only at API boot, so with the API at 0 step 6 runs the migration itself.)
5. Drain the workers: wait until `SELECT status, count(*) FROM jobs WHERE status IS NULL OR status NOT IN ('done','failed','cancelled') GROUP BY 1` is empty AND Celery has no active/reserved/scheduled tasks (`celery -A src.workers inspect active|reserved|scheduled`) AND the Redis queues are empty (celery, scrape-priority, scrape, enrichment; mind late-ack redeliveries). Then scale the worker to 0.
6. Merge the P6 PR with every service still at 0. Then, from a checkout of the merge commit, run the migration as a one-off: `railway run -s api python scripts/migrate.py` (advisory-locked, the same code the API boot runs). It refuses while any job is unfinished or a stamp disagrees ("dedup scope cutover refused"); the database then stays at 179.
7. Verify before reopening: `SELECT version_num FROM alembic_version` = 180; `\d delivered_records` shows uq_delivered_records_user_hash_type and record_type NOT NULL, and no uq_delivered_records_user_hash; every Railway service (api, worker, beat) shows the P6 commit.
8. Reopen in order: API (its boot migration is now a no-op), then worker, then beat. Watch the first runs' logs: any 42P10 / ON CONFLICT error means an old process survived; scale it down.

Rollback
- 180 refused (DB still 179): keep the fence, fix the cause (finish/cancel the job, decide the stamp), redeploy. Do NOT reopen with P6 code on a 179 database.
- 180 committed, must undo: keep the fence; run the P6 artifact's `alembic downgrade 179` with the migration credential (it refuses once any property holds claims of two types; then fix forward instead); verify uq_delivered_records_user_hash is back; only then deploy the pre-P6 commit and reopen. A Railway code rollback alone is unsafe.
- Follow-ups after the cutover: remove the dead switch-off branches in claim_scope's callers (dedup, enrich, two scripts); King tax in qualification_quality invariants.

Billing impact: going forward, a property reached under a second record type is billed once per type. Nothing already billed changes; legacy `*` claims keep their old cross-type protection. Production counts unverified (Claude cannot read prod): P5 ships the owner's read-only count query.

# Completed-jobs count for the dashboard (branch feat/jobs-completed-count, 2026-11-30)

The dashboard's "Scrapes completed today" counts done jobs in GET /jobs, which returns
only the newest 100, so a busy day undercounts (the card says "newest 100 jobs only").
Owner decision 2026-11-30: "today" is the viewer's browser day.

Phase A (index, commit 1): migration 178 + model Index + env.py CONCURRENT_INDEXES + test.
Phase B (endpoint, commit 2): route + schemas + rate-limit zone + tests + openapi.json.

- [x] `GET /jobs/completed-count?start=&end=` -> `{"count": n}`: the caller's runs with
      status "done" and start <= finished_at < end. Bounds are ISO 8601 with an offset,
      parsed in the body (fixed 422 message, no echo, no-store; overflow -> 422), end >
      start, span <= 26h. Batch children count one by one. user_id filter + RLS.
      Declared before `/{job_id}`. OpenAPI publishes both as required date-times.
- [x] Per-user `dashboard_read` zone (120/min, fails open, 1 s stall guard). The read-only
      transaction is committed before the limiter wait, so a Redis stall holds no
      Postgres connection; after_begin re-binds RLS for the count.
- [x] Migration 178: CONCURRENTLY (user_id, status, finished_at), invalid-leftover rebuild
      as in 130; model + CONCURRENT_INDEXES updated.
- [x] Tests: tenant/status/NULL/half-open/batch-child counting, offsets (Z, -08:00, +14:00,
      fractional), every refusal 422 + no-store + no echo, stalled limiter holds no
      transaction (negative control fails 1 == 0 without the commit), migration
      up/down/replay converge, seeded EXPLAIN uses the index with finished_at in the
      Index Cond.
- [x] Codex: consult before code; review 1 NO-GO (overflow 500, no index/limit, framework
      422s), review 2 NO-GO (limiter wait held a transaction; OpenAPI optional params),
      review 3 GO with no findings.
- [ ] PR, merge, deploy (migration runs on deploy). Then the FE PR: browser sends local
      midnight and the next one; KPI gets its own loading/error state; drop "newest 100".

Review: 219 related tests run, 217 pass; the 2 failures are tests/test_rls_isolation.py
"permission denied" on results/delivered_records, and they fail identically on a clean
origin/main checkout (local DB grants), so they are not from this change. ruff clean,
export_openapi --check OK. EXPLAIN on a 60k-run account: 5.3 ms before the index.

# King follow-ups (branch fix/king-open-gaps, from main bab27e79) - 2026-11-30

Owner: "do these 1 by 1 with codex in the loop; i dont accept any gap". Local only until the owner approves a push.
Owner decisions 2026-11-30: hold King tax leads until an owner is found, then deliver + bill; dedup scoped by record type; keep 2Captcha (approved source-access method).

- [x] Gap 1: worker claim honors next_retry_at; watchdog keys a lost countdown on due time (4fe99a5c, Codex GO)
- [x] Gap 2: batch force-finalize never cuts off a child that can still finish; hard cap 360 min; cancel-before-read (ade4a120, Codex GO)
- [x] Gap 3: safe_get(deadline=) bounds the whole request (DeadlineGuard, DNS, redirect drain) (a6d57c34, Codex GO)
- [x] Gap 4: unavailable-type scheduled run is a visible failed job + notice (3deb2d59, Codex GO)
- [ ] Decision: King tax hold + late bill (billing change)
- [x] Decision: dedup_hash scoped by record type: phases 1-5 in PR #703 (switch off); cutover P6 pending
- [ ] Decision: 2Captcha kept - record in journal
- [ ] Follow-up: King tax runs in qualification_quality's held-row invariants. Needs every invariant JSON read guarded first (pg_input_is_valid CASE), or one malformed legacy row aborts the whole monitoring tick (Codex P1 on #701's merge; widening backed out).
- [ ] Phase 2b: CV failed jurisdiction in batch summary (API; FE repo)
- [ ] Playwright QA of King in the app
- [ ] Baseline report query for the owner
- [ ] Journal entry (incl. 11-30 prod failure + hotfix #696, canary RECOVERED 14:29 UTC)

# King County WA: seven-record-type reliability audit (branch feat/king-wa-seven-record-types-reliability, this worktree)

Started 2026-11-27. NOTHING pushed/deployed. Owner approval needed before each phase.

## Audit findings (code read 2026-11-27, origin/main 5dfd8a98)
Most historical defects A-G were already fixed (journal 06-15 .. 11-07):
- A tax fields: balance/oldest year #52/#56, owner via eRealProperty #80-#83/#298/#303/#512, mailing via RPAcct #88. Date blank BY DESIGN (receivable roll has no event date).
- B eRealProperty breaker: fixed repeatedly (#83/#302/#518/#529). No record of the "~153 deferred" figure.
- C CV party name: complaint label removed #299 (1,782 rows repaired). "PUBLIC" was a probate placeholder, fixed in Test 7.
- D trustee_sale NULL counts: pre-migration-099 rows; guard + alert #598, 0 NULL since.
- E prefc auction/principal: source-bound (no permitted King NTS source beyond Queen Anne News); NULL by design.
- F dedup: per-account claims (delivered_records UNIQUE(user_id, dedup_hash)).
- G batch: leases + 90-min force finalize (#24, #503/#504).

Confirmed OPEN defects (verified by reading the code):
1. king_wa_probate.py:236-240 a chunk that raises a non-RuntimeError is skipped with a warning; the job still finishes DONE with a 90-day window missing (silent partial). Affects probate, pre_foreclosure, death_certificate.
2. king_wa_probate.py:717-726 GetSearchResults asks for length=1000 and never compares recordsTotal to rows returned: a chunk over 1000 rows truncates silently.
3. scheduler_helpers/batch.py:48-55 parent finalize picks LIMIT 20 running parents with no ORDER BY and filters readiness after the limit: ready parents can starve. A finalize that keeps raising retries forever with only a log line.
4. Deferred mailing/owner/property rows: phase-1 failures rotate without charging an attempt; no age cap or backlog-age alert (mailing_recovery.py:367-373).

OWNER DECISIONS (billing/product semantics, not changed without approval):
5. Tax leads are delivered + billed with no owner name while owner_lookup_deferred (owner_recovery.py header: 22,009 of 22,855 unnamed on 10-12). The brief requires a verified owner before delivery. Fix = extend the CV hold+late-delivery gate to King tax. Changes billing.
6. dedup_hash = sha256(parcel|address), not scoped by record type (FROZEN billing signature, property_identity.py:64). A property delivered as probate hides it from that user's later tax run.

BLOCKED / SOURCE-LIMITED:
- divorce: no King source; Superior Court (KC Script) needs research on permitted automation. Connector row deleted in migration 010.
- death_certificate: is the Recorder "death cert" recorded instrument, not a vital record. Classification honest only if labelled so.
- trustee_sale: Queen Anne News only; DJC (main venue) is paid.
- Baseline metrics: production DB reads are blocked for Claude. Owner runs scripts/data_quality_report.py (read-only) or a King baseline query I prepare.

## Codex Review A (2026-11-27, codex-cli 0.166.0) and reconciliation
Codex could not read the edited todo.md (sandbox access denied) but verified the code itself.
- Agrees defect 1 is P1. Change: propagate the ORIGINAL exception (delete the except/continue), do not wrap in RuntimeError, so transient Playwright errors keep their 2 bounded whole-job retries. Adopted.
- Pagination does not prove exhaustion (supports defect 2). Truncation is deterministic, so a terminal fail-loud raise is right (a retry would truncate again and pay 2Captcha again).
- Batch: 90-min force finalize can overtake a pending child retry; that is existing design, documented, not changed in Phase 1.
- New P2s added to Phase 2: trustee_sale ships a non-empty scrape from a stale NTS cache with only a log warning (trustee_sale.py:357) and its source-gap check always returns None (:393); a failed CV jurisdiction yields a done child whose warning never reaches the batch summary (king_wa_code_violation.py:243, batch_export.py:769); King tax treats a transient Socrata outage as terminal (king_wa_tax_delinquent.py:478).

## Phase 1 (code, <=5 files) - owner approved 2026-11-27
- [x] Fix 1: chunk failure propagates with its own type (transient keeps the worker's bounded retry), no silent skip
- [x] Fix 2: a full 1000-row page without an exact count (recordsFiltered, else recordsTotal) raises; partial pages pass
- [x] Fix 3: completion sweep has no LIMIT on selection, orders least-recently-claimed first, finalizes at most 20; a failing finalize keeps its lease; batch runs stuck running > 3h alert (health.py)
- [x] Fix 3b (Codex round 2/3): recovery sweep and watchdog leave a child in retry backoff alone (next_retry_at NULL or due)
- [x] Tests: tests/test_king_landmark_completeness.py (6), tests/test_batch_finalize_order.py (6); each failed against the reverted code
- [x] Suites: 76 passed (new + batch_recovery + king_probate_rows + workers); targeted 67-file run 1049 passed + 2 db_canary timing flakes (pass 20/20 alone on main and branch); ruff clean
- [x] Codex review: rounds 1-3 NO-GO, all findings fixed; round 4 GO (no Critical/High/Medium)

### Phase 1 review
- Files: src/scrapers/king_wa_probate.py, src/workers/scheduler_helpers/batch.py, src/workers/scheduler_helpers/health.py, 2 new test files.
- Behaviour change: a King recorder run with a failed or possibly truncated window now FAILS instead of finishing DONE short. More visible failures are expected; that is the point.
- Not verified live: LandmarkWeb's recordsTotal/recordsFiltered semantics (no prod access). The full-page rule is safe either way; if counts are absent, a window with exactly 1000 rows raises and chunk_days must shrink.
- Not committed upstream: local commit only, no push.

## Phase 2 - after Phase 1 (owner approved 2026-11-28)
### Phase 2a (local commit, not pushed)
- [x] Fix 4: deferred-backlog age alert: watchdog, at most once a day (Redis NX gate before the scan, 60s statement timeout, 1h retry on failure). Counts only rows the owner/property sweeps would still pick up, by reusing their own _ELIGIBLE_ROW; mailing counts unfilled flagged rows. No behaviour change.
- [x] Codex P2: King tax Socrata outage that outlasts page retries -> TransientScrapeError (worker re-runs the job, bounded: 2 retries); 4xx stays terminal; message reports the real attempt count
- [x] Codex P2: trustee_sale stale cache with records -> customer job-log warning "Some upcoming trustee sales may be missing from these results..."
- [x] Tests: tests/test_king_phase2_reliability.py (5); each fix fails against reverted code; mutants on the gate and each spliced predicate fail
- [x] Codex: rounds 1-4 NO-GO (test touched live gate/alert routes; duplicates; over_quota; King-confirmed absent PIN), round 5 GO
- Note: tests/test_done_without_count_alert.py is order-sensitive (counts every ops_alert row of the last minute; fails right after test_workers.py, passes alone). Pre-existing, not changed.
### Per-type Codex reviews (2026-11-28, read-only, HEAD 3eb67333; raw output in session scratchpad)
Verdicts: probate NOT READY, pre_foreclosure NOT READY, death_certificate NOT READY, trustee_sale NOT READY, tax_delinquent NOT READY, code_violation NOT READY, divorce READY WITH CAVEATS (stays unavailable).
Verified against code by Claude (all pre-existing):
- [x] R1 recorder: same-day range walks 0 windows -> DONE 0 (king_wa_probate.py:206, base_scraper.py:113)
- [x] R2 recorder: category select / date fill failure only warns; submit falls back to doctype '60' / blank dates (:627-662, :734-743)
- [x] R3 recorder: DocumentTypeSearch status ignored; 429/5xx HTML -> resp.json() error -> terminal (:849-877)
- [x] R4 recorder: page with recordsFiltered > rows returned passes (Phase 1 only checks full pages) (:73-96)
- [x] R5 death_certificate: no party orientation (agency as party_name, decedent as heirs) (:991)
- [x] R6 recorder: PID scan stops at first LOT/SEC cell; later PID cell lost, row dropped (:955-965)
- [x] T1 trustee crawl: heartbeat counts an issue fresh if ANY block upserted while others errored (nts_crawler.py:705-722, :877-879)
- [x] X1 tax: an unreadable charge line is skipped while the parcel still emits a short balance (king_wa_tax_delinquent.py:292-296)
- [x] X2 tax: sync HTTP inside asyncio.wait_for; 30-min scrape timeout cannot fire (tasks.py:993) - Celery 60-min limit still applies
- [x] A1 Phase 2a alert body says "delivered" but counts held no_address rows too (health.py) - wording
- [x] D1 divorce: a saved King divorce config can still enqueue; worker fails it as unsupported (config_eligibility.py, dispatch.py)
Codex-reported, not yet verified by Claude: CV survivor election can keep the unqualified twin (dedup.py:377,820); Bellevue stale-mirror fallback; CV/Seattle/Bellevue/Burien drop malformed rows silently; trustee UTC vs Pacific expiry; parcel-only APN key collapses two sales; 40-page PDF cap; CSV labels (Principal Owing, case number as legal description, certified-mail date as Date Recorded); batch force-finalize race marking a DONE child timed out.
Rejected: "Tracerfy reachable for King types" - skip trace is the paid, opt-in customer feature (global flag + token + plan + config); not a defect. The brief's "do not trigger paid lookups" binds the agent, not the product.
Owner/legal items: King recorder solves reCAPTCHA via 2Captcha (king_wa_probate.py:328-367) - existing production design, needs a source-policy decision; cross-type dedup (decision 6) confirmed by 4 reviews.

Batch 2c-b notes: T1 heartbeat needs a fully saved issue (partial alert opt-in, PDF path only; shared with Snohomish's Pacific Publishing crawl). X1 quarantine is window-aware and an all-quarantined empty scan fails loud. X2 25-min scan deadline also bounds the body read (safe_get deadline=, opt-in). Open by decision (Codex Medium): a gzip body decoding to nothing between receives can hold read1 past the deadline; Celery 60-min hard limit bounds it.

D1 notes: one rule (registry.unavailable_record_type = the worker's pick_connector) gates Run now (422 with the sentence; run slot named first), the scheduler (skip + log) and batch fan-out (no Job; failed_children reason + code type_unavailable, counted in children_failed; plan blocks and in-flight children keep their own reasons). Eligibility reports it under the existing config_inactive code, so the API Literal and frontend are unchanged. Files: 5 src + 3 test (over the 5-file phase cap; one logical change).

### Adversarial review (2026-11-29)
- Round 1 DO NOT SHIP (7 High, 4 Medium, 1 Low; most pre-existing or needs-live-check). Fixed: JSON result is the whole window, null readback, string counts, lease stamp, undated sale = lost, tax customer warning, oldest-run alert key (af9a9ef8). Merged origin/main (7651b718, nts_crawler conflict kept both rules).
- Round 3 verdict SHIP (against main 37e1bd98). Open items and live checks: see docs/BUILD_JOURNAL.md 2026-11-29.

### Phase 2b (needs owner OK: API/FE change)
- [ ] Codex P2: a failed CV jurisdiction (partial scrape) reaches the batch summary, not only the child job log
- [ ] Items 5, 6 only on owner decision
- [ ] Per-type Codex reviews (7) + final adversarial review
- [ ] Playwright QA on local stack


# Benton County WA: audit 2 live types + investigate 5 new (branch feat/benton-wa-seven-record-types, worktree C:/Users/micha/bl-wt/benton-7)

Started 2026-11-12. NOTHING pushed/deployed. Owner approval needed before each phase.

## Baseline (measured 2026-11-12, prod read-only)
- Connector row (DB only, not in repo): record_types [probate, pre_foreclosure], EagleWeb template, health=healthy.
- Prod jobs ever: 1 (probate, 2026-10-02): 7 found, 4 new, 3 superseded dups. pre_foreclosure: 0 prod runs ever.
- Probate rows = recorded "Cert Of Death" (Auditor), not court cases. 3/7 no parcel/address/mailing (legal desc truncated "Parc...").
- doc_type stored with recording no. glued on ("Cert Of Death\n2026-023467").
- Live non-persisting pre_foreclosure run, 90 days (current code): 11 matched rows, 10 DROPPED for no parcel ("no detail_href"), 1 returned.

## Proven/code-confirmed defects (EagleWeb template, shared by 11 counties -> fix carefully)
- D1 pagination stops at first page with 0 matching rows (all-types search) -> later pages never read (eagleweb.py:718). Live repro pending.
- D2 single-day window runs 0 chunks (`while chunk_start < end`, :192) -> DONE with 0, portal never searched.
- D3 Benton detail_href not captured -> 10/11 pre-foreclosure rows dropped silently (:255).
- D4 doc_type carries recording number (newline).
- D5 silent truncation: 50-page cap, page exception -> [] , no "N items found" reconciliation.
- D6 hard-coded 2024-2026 year filter in parcel fallback (:962, :1121).
- D7 PR/EXEC deeds: party_name = living PR, classified as death.
- D8 identity: instrument number not in any key.

## Category verdicts (sources researched 2026-11-12)
| type | source | verdict |
|---|---|---|
| probate (live) | Auditor EagleWeb "Cert Of Death" + PR/TOD docs | KEEP, fix D1-D8 |
| pre_foreclosure (live) | EagleWeb LIS PENDENS / NTS / NTSCL | FIX (currently ~9% yield) |
| trustee_sale | EagleWeb NTS/NTSCL index: rec no., date, parties, parcel. Auction date + principal NOT in index (image $1/pg, some index-only) | PARTIAL - owner decision |
| tax_delinquent | Treasurer foreclosure PDF: 3 parcels, min bid, sale 11/16 + 11/19/2026 (GovEase). No public bulk delinquency list | PARTIAL (foreclosure list only, ~annual) |
| code_violation | County: complaint form only; new Tyler system 7/2026 public search unverified. Cities: no case portals found | BLOCKED pending manual portal check / PRR |
| divorce | Odyssey case summary only; GR 31(g) bulk/commercial-solicitation limits | BLOCKED (legal) |
| death_certificate | Same Auditor "Cert Of Death" docs already sold as probate; DOH copies restricted; archives index ends 2017 | OWNER DECISION: alias subset vs leave off |


## Codex consult 2026-11-12: PLAN CHANGES NEEDED (folded in)
- P1 D1 fix = runtime risk for all 11 EagleWeb counties (90d = 13 chunks x up to 50 pages vs 1800s timeout). Benchmark pages/chunk first;
  prefer portal-side doc-type filter for Benton if it is reliable, else full paging with real page-advance tracking.
- P1 keep a termination safeguard: detect repeated page, real exhaustion, extraction failure; hitting the cap = incomplete, not done.
- P1 trustee_sale contract needs auction date + notice id (finalizer rejects otherwise). EagleWeb NTS index rows stay pre_foreclosure.
  -> Benton trustee_sale BLOCKED until an auction-date source exists (e.g. Benton legal-notice publication); owner decision.
- P2 parcel/party changes can shift billing keys vs past deliveries: compare old/new keys before any replay.
- P2 collection identity should use the immutable instrument number, separate from the billing key.
- P2 D2: `<=` alone loops forever; bounded fix + tests (same-day, inverted, chunk boundary overlap).

## Phase 1 (owner approved 2026-11-12): EagleWeb paging/date-window completeness (eagleweb.py + tests + fixtures)
- [x] live repro D1: Benton week 10/23-10/30 = 763 rows / 8 pages; matches on p1,2,4,6,7; old loop stopped at p3 (2 of 5)
- [x] D3 root cause REVISED: not a scraper bug. Benton index truncates the legal ("Parcel: 118803050002...") and the
      detail page's Legal Data is empty; truncated parcels are already (correctly) rejected. Needs a parcel-resolution
      source -> Phase 1b (statewide layer prefix gives 17 candidates; not unique on its own).
- [x] fix: follow real pages (rows shown, not filtered rows); fail loud on unreadable page / any repeated page /
      cap with Next left / rows != "N items found"; switch to largest "Results Per Page" (Clallam 5 -> 100);
      same-day window searches once, inverted raises; instrument-year filter floor 2024, top rolls.
- [x] tests: tests/test_eagleweb_pagination.py (12, real Chromium, page.route replay of captured Benton/Island/Clallam
      pages). Paging tests fail on origin/main code (2 == 5, DID NOT RAISE x2).
- [x] live non-persisting 14d, 10 reachable EagleWeb counties: old 12 records -> new 32 (benton 0->2, clallam 0->5,
      kitsap 1->5, thurston 6->15); 205s -> 275s wall; spokane = pre-existing Cloudflare block.
      Two intermediate live runs caught real bugs in my first version (row count on the wrong table; rows the
      extractor skips) -- both fixed and covered.
- [x] Codex: GATE FAIL (3 x P2) -> fixed -> GATE FAIL (1 x P2 cap) -> fixed -> GATE PASS.
- [x] security: no new input paths; page-size URL built from the portal's own URL (SSRF route guard still applies);
      error text carries county + counts only (P0-04).
## Phase 2 (owner said "proceed" 2026-11-12)
- [x] 2a death_certificate (eagleweb keywords "CERT OF DEATH"/..., probate orientation, no parcel requirement) fd754af8,
      doc_scope labels 472757f9 (I committed fd754af8 before the scope tests ran; they caught 2 failures; fixed).
      Live Benton 60d: 23 certificates, 12 with parcel, 0 agency names. Probate returns the same 23 in Benton.
      Billing dedup is per user on property / name+date, not record type -> no double billing across the two types.
      Needs the connector row's record_types updated at deploy (owner).
- [x] 2b recorded-document pipeline (owner OK 2026-11-12 "Yes, build it"):
      * parser src/scrapers/sources/nts_benton_recorder.py (33b94e3d, e67b09aa, b3f315ad): 13 real notices,
        parcel/address/Section IV 13/13, sale date 9/13 (4 OCR-damaged dates left unparsed). Codex 3 rounds -> PASS.
      * pre_foreclosure parcel fill in eagleweb (ac138c95): live 90d Benton 26/29 kept (was 4; 1 before paging fix);
        22 filled, 2 multi-property held, 1 no parcel, 0 failed. Codex 2 rounds -> PASS.
      * trustee_sale (uncommitted at time of writing): crawl_nts_benton_recorder -> nts_notices (REC-<instrument>),
        BentonWATrusteeSaleScraper, benton in NTS_MATCH_COUNTIES, beat 10:20 UTC, migration 141 (connector INACTIVE),
        142 nts_notices.cancelled_at (sticky; excluded by matcher live/past/refresh, scraper, finalizer; linked results
        cleared; advisory lock NTS_CANCEL_LOCK_KEY exclusive in crawl / shared in matcher+finalizer).
        Live read-only 150d: 53 NTS read, 0 failed, 43 auction rows, 33 active upcoming.
        Codex: 5 rounds (cancellation P1s, heartbeat/count P2s, concurrency) -> PASS. 7 files in one fix (>5 rule) noted.
- [x] 2c tax_delinquent (owner: exempt the source): bca255cf + 68f5fa48. Live 3/3 owner-verified with mailing.
      Migration 140 connector INACTIVE. Codex 2 rounds -> PASS.
- [ ] blocked: code_violation (no case-level public source), divorce (GR 31 + no index source; recorder has a
      "Dissolution" doc type -- not built, needs owner/legal call).
## Phase 3: coverage/registry update only for verified types; journal
# NTS amount type marker (owner decision 2026-11-06: keep fallback amounts, mark them)

Branch `feat/nts-amount-basis` (worktree `C:/Users/micha/bl-wt/nts-basis`), stacked on fix/trustee-sale-silent-done (#598).
Basis: 'principal' (Section IV figure labelled principal) | 'sum_owing' (unlabelled first figure, e.g. matured loans) | NULL (legacy/unknown).
Labels: only 'principal' says "Principal owing"; 'sum_owing' AND unknown say "Amount stated in notice" (Codex P2: NULL must not imply principal).
Codex consult (PLAN CHANGES NEEDED, all folded in): notice_to_row + model + matcher SELECT plumbing (P1); trustee_sale frozen
snapshot carries it (P1); segments projection; CSV column appended at the END of each layout, positions unchanged (P2);
refresh fires on basis-only change and creates a missing nts object (P2); invariant only for fresh parses (P3).

## Phase A BE data (5 src files)
- [x] migration 128 nts_notices.principal_owing_basis + CHECK; model column
- [x] parser returns (amount, basis) from one function; notice_to_row carries it
- [x] crawler: basis COALESCEd like the amount; resweep also picks active notices with an amount but no basis
- [x] matcher: SELECT + nts blob amount_basis; refresh syncs basis (basis-only change, missing nts object)
- [x] tests: labelled/matured/none, row propagation, older-issue, refresh basis-only / absent nts / NULL basis
- [x] found + fixed: JSON-null enrichment_data (Result(enrichment_data=None)) || object built an ARRAY in
      _write_match and the refresh; both now guard jsonb_typeof = 'object' (test failed before the fix)
- [x] 1090 passed (nts/trustee/breakdown/finalize/segments/lead_export/batch_export/migration/privacy), ruff clean,
      128 down/up clean
- [x] Codex review 1 GATE FAIL (2 x P2): basis moves only with its amount (older issue cannot label a retained
      amount); missing amounts resweep before unknown-basis rows. Both regressions fail without the fix.
- [x] Codex re-review: GATE PASS. 618 NTS/trustee tests pass, ruff clean.
## Phase B BE surfaces (after approval)
- [x] trustee_sale nts_source + finalizer carry amount_basis (existing frozen snapshots stay unknown)
- [x] CSV column appended LAST in every layout (legacy/lean `default_amount_type`, crm_v1 "Amount Type" after the
      reference block, overlap + batch last): "Principal" only for a labelled principal, else "Amount stated in notice",
      blank without an amount. Segments project `default_amount_basis` (live test fails without it).
- [x] API: no schema change; ResultRow and batch leads already return enrichment_data (nts.amount_basis)
- [x] 5 pinned contract tests updated deliberately; 1967 passed on related suites; ruff clean
## Phase C FE (after approval)
- [x] results/batch label per basis (bridgeleads-web #315, stacked on #314): lib/amount-type, "Amount Owing" column
      with the type under each amount, per-lead label, neutral chooser + quality labels. tsc/eslint/132 unit tests.
      Codex GATE FAIL (P2 chooser label, P3 10px tag) fixed -> GATE PASS. Not browser-verified (needs auth + API).
## Merge order (owner): #598 -> #599 (migration 128) -> #314 -> #315

# Trustee-sale "silent done" + Principal Owing coverage (2026-11-06)

BE branch `fix/trustee-sale-silent-done` (worktree `C:/Users/micha/bl-wt/ts-silent`, base origin/main 26d33270).
FE branch `fix/principal-owing-copy` (worktree `C:/Users/micha/bl-wt/fe-principal`, base origin/master d2e8a52).
No push, merge, deploy or prod write without owner OK. Evidence = read-only prod queries (SET TRANSACTION READ ONLY).

## Findings (verified)
- 12 trustee_sale jobs since 2026-07-01 (pierce 5, king 2, clark 1, snohomish 4), all done.
  11 have records_found NULL, all created before migration 099 (2026-09-20) and all with stage NULL:
  the column did not exist. They persisted results (pierce 78 rows, king 9, snohomish 50). NOT a scraper failure.
- Since 2026-10-02: 0 of 64 done jobs (all types) with records_found NULL. 1 with breakdown NULL = designed
  snapshot refusal (retried/unreconciled run; API shows the live breakdown).
- Real gap: `_set_progress` swallows DB errors and the records_found write ignored its result, so a failed write
  still reached done with NULL (reproduced in test before the fix).
- trustee_sale reads the nts_notices cache (newspaper crawlers), not county portals.
- Clark: The Columbian legal listing 2026-11-06 = 24 ads, 0 trustee sales; cache holds 2 Clark notices ever.
  Source-scoped zero, NOT countywide zero. Source expansion = owner decision (source-rights review).
- pre_foreclosure: 8,323 rows / 875 with default_amount (10.5%) / 876 nts_notice_id; distinct properties
  1,048 / 154 with amount (14.7%). Non-dup rows: pierce 607 no-notice-in-source / 230 not-yet-published / 22 matched;
  king 570 / 116 / 2; snohomish 56 matched; clark 25 no-notice.
- Of 77 never-matched cached notices, 4 share an exact parcel with a pre_foreclosure lead (lower bound on misses only).
- default_amount = nts_notices.principal_owing, RCW 61.24.040 Section IV (never Section III arrears).
  864/876 linked rows equal the notice; 12 stale (2 notices + 1 NULL), all on now-inactive/past notices.
  Caveat: when Section IV has no "principal" label the parser takes the first $ (total sum owing): over-labelled.

## Phase 1 BE (commit f4099434) - done
- [x] records_found required to finish: retry once, else fail before save/reserve/bill
- [x] watchdog: aggregated ops alert for done + records_found NULL in last 7 days
- [x] matcher beat: refresh pre_foreclosure leads from their own live notice (id-keyed, never blanks, before fuzzy pass)
- [x] tests: negative control (done+NULL without guard), refresh incl. trustee_sale control, alert incl. old/zero rows
- [x] 646 passed (nts/trustee/breakdown/finalize/progress/degradations/workers), ruff clean, no BE type checker configured
## Phase 1b BE (commit 2c653fc6) - done (Codex review 1: GATE FAIL P2)
- [x] migration 127 nts_notices.issue_date; an older weekly-PDF issue only fills gaps (postponed sale no longer reverts)
- [x] real-DB test incl. HTML newest-read-wins control; negative control reproduces the revert; 126 down/up clean
- [x] 639 passed on the related suites, ruff clean (src, tests, alembic)
## Phase 1c BE (Codex review 2: GATE FAIL, 2 x P2) - done
- [x] issue_date derived inside _upsert_notice (covers scripts/backfill_nts_pdf_archive.py too)
- [x] migration 127 stamps existing PDF rows from source_url (prod read-only check: 143/143 parse, 115 HTML stay NULL)
- [x] FE: "can also carry ... it states" (7617e19); 640 passed, ruff clean; Chromium re-verified
## Phase 2 FE (commit dd1d8e9) - done
- [x] landing: Principal Owing/trustee/TS# qualified "when we find the published sale notice"; sample attributed
- [x] batch quality "Amount in default" -> "Principal owing"; tsc + eslint exit 0; Chromium desktop+mobile verified
## Owner decisions (not built)
- [ ] Section IV unlabelled amount: store an amount-kind marker + "Amount stated in notice" label, or drop it
- [ ] More legal-newspaper sources (King: Seattle DJC; Clark: other papers) after source-rights review
- [ ] Clark trustee_sale: tell users coverage is limited
- [ ] 12 historical stale amounts on past sales: leave, or one-off id-keyed sync (dry run: refresh touches 0 today)

# Batch system audit + redesign (2026-10-04)

Branch `audit/batch-system-redesign`, BE worktree `C:/Users/Windows/bl-wt/batch-audit`, base `a4d13234`.
Audit findings: `docs/audits/2026-10-04-batch-system-audit.md` (Codex consulted, concurs; P1 on new-vs-delivered).
No merge, no deploy without owner OK. Each phase <= 5 files, verified, then owner approval.

## Decisions (owner said "Start" on the recommendations, 2026-10-04)
- [x] D1 keep all rows; split new vs already delivered; badge rows; filter
- [x] D2 Skip tracing OFF = option A (no new paid lookups, own prior answers reused free, always disclosed)

## Phase 1 (BE): honest batch counts + contact provenance  [P1 fix]
- [x] `_COMBINED_CTES`: provenance columns on candidates; `has_new` per bucket in agg
- [x] `_QUALITY_SQL` (separate statement, one pass over the shared ranked CTE; `_DELIVERY_COUNTS_SQL` left as-is because its dict is persisted and asserted exactly)
- [x] `BatchLeadRow`: `already_delivered`, `skip_trace_status`, `skip_trace_attempted_at`, `contact_reused` (raw source stays internal)
- [x] filter `?delivery=new|delivered` (shared `_VIEW_FILTERS`, page and pager cannot drift; CSV binds NULL)
- [x] tests: batch A vs B, forged foreign-tenant job id, new/delivered split + reconciliation, filter + page 2, 422 on bad value, reused provenance, skip OFF = reused + 0 pending rows. County collision / leading zero / hyphen / missing parcel were ALREADY pinned in test_property_identity.py
- [x] openapi regenerated (additive only), ruff clean, no BE type checker configured
- [x] Codex review: 2 P1 + 5 P2 raised; verified: P1 NULL is_duplicate (column NOT NULL in DB) and P1 CSV widening (DictWriter fieldnames whitelist) rejected with evidence; PACS P2 was my 2-dot diff against a moved origin/main (not this branch); blank-contact P2 rejected (blank stored as NULL); accepted: quality doc clarity, 4th-query ceiling note, page-2 test
- [ ] full suite (4 batches, isolated DB `bridgeleads_batchaudit_test`)
- NOTE: phase touched 3 src + 4 test files (+ openapi, todo); tests are consequence of the SQL bind contract
- [x] full suite: ~6,280 passed / 0 failed / 2 skipped (one env-only failure fixed by BL_TEST_REDIS_SERVER); committed 6467aaaa, rebased on 15069342 (#457/#459), re-verified

## Phase 2 (BE): run summary API for one-row-per-batch
- [x] status rollup: ALREADY existed (batch_runs.status pending/running/done/partial/failed/cancelled, set at finalize; partial = completed with issues). Not rebuilt.
- [x] list + detail: children_done, children_failed, new_records (sum of DONE children's billed record_count), skip_trace off/on/mixed (configs), contacts_looked_up (execution, source='lookup'); 2 grouped queries for all batches (no N+1)
- [x] detail children: already_delivered_count (canonical results_category predicate), skip_trace_enabled
- [x] tests (tests/test_batch_run_summary.py, 10): 2-child one row, 10-child multi-county, running+failed rollup, off/on/mixed, lookup vs reused, batch A vs B, forged foreign job, same-user other-batch job, repeated child id, detail children; mutation-checked the tenant pin
- [x] Codex review: ACCEPTED P1 already_delivered must use prior_run predicate (also fixed Phase 1 SQL: has_prior + quality.not_new_not_delivered), P1 job must belong to the run's batch (config.batch_id join), P2 repeated child ids. REJECTED: failed child already_delivered=0 (same documented rule as record_count), execution-time config snapshot (none exists; contacts_looked_up is the execution truth), "no tests" (untracked file not in git diff HEAD)
- [x] 220 batch-related tests pass, ruff clean, openapi additive vs main
- quality per batch in the LIST (Healthy / Needs attention) deferred: needs the combined CTE per batch; detail has it (GET /leads quality). Add when the runs page needs it.
- ⏭️ quality with_phone counts raw non-null ciphertext; #459 shows undecodable values as blank, so the count can exceed what the table shows by the undecodable rows

## Phase 3 (FE): dashboard + navigation
- [ ] dashboard uses standalone scrapers + batches (one row per batch, `batch_id`, no name matching); section renamed "Recent runs"
- [ ] batch runs findable (filter/search by county, record type, child name)

## Phase 4 (FE): batch detail redesign
- [ ] overview first (unique properties, stacked, single-list, new vs already delivered), leads, quality checks, scrapes, activity; contact provenance chips; explicit CSV scope
- [ ] mobile cards at 320-1440, a11y pass, Playwright verification

## Phase 5: Codex review gate + security Master Review + journal

# Results run summary UX (2026-10-03)

Branches `fix/results-run-summary-ux` in BE worktree `C:/Users/Windows/bl-wt/run-summary-be` (base `76c8fa08`) and FE worktree `C:/Users/Windows/bl-wt/run-summary-fe` (base `9ee1f9b6`). No merge, no deploy.

Owner report: "Complete · 0 new / Of 71 records found: 71 No address 0 New leads" over a table saying "No records found."

## Verified so far (from code)
- The six-bucket partition already exists (`src/api/run_breakdown.py`): one SQL CASE, first match wins, so rows land in exactly one bucket. `_invalid()` rejects any snapshot whose buckets do not add up to `records_found`. A live read has `dropped_before_save=None` (no total) for retried runs or ones with no `records_found`.
- `no_address` = NOT (usable property_address OR usable mailing_address). The placeholder `(enrichment unavailable)` counts as no address. It is checked FIRST, so a no-address row is never counted as a duplicate or as over quota. It does NOT mean "parcel not found": the parcel can resolve while both addresses stay empty.
- `dropped_before_save` = living-owner Transfer-on-Death exclusions plus repeat filings merged at save time.
- The 71 rows are KEPT in `results` (lead_actionability.py). The list endpoint hides them through `actionable_condition()`, so there is no way to look at them today.
- The table's "No records found." describes the NEW-leads list, not the scrape.
- The prod trace of the 71-record run was BLOCKED (auto-mode denied production reads). Script ready: `scratchpad/diag_run71.py` (read-only, MIGRATE role, readonly session, no PII printed). Needs an owner run.

## Prod trace of the run (owner ran the read-only diag, 2026-10-03)
- Job `6b1f3445`: Island WA probate, rolling_90 (07/05 to 10/03), finished 05:50 UTC. Snapshot: found 71 = dropped 0 + no_address 71 + merged 0 + delivered 0 + over_quota 0 + new 0. It reconciles, and record/billed count is 0.
- All 71 rows: parcel_id NULL, property NULL, mailing NULL, no placeholder, no duplicates. The recording index has no parcel (EagleWeb parcel-less county). 37 probate_death_inheritance + 34 tod_living_owner_estate_planning (TOD deed / PR deed / death certificate).
- The only address path is `enrich.py:1137` (PACS search by owner name). Log: "Found 0/71 addresses via PACS" in 23 s. The code says Island searches take 10–18 s each, so 71 names / 5 workers should take minutes. The 23 s points to fast failures.
- **ROOT CAUSE (probed the public portal 2026-10-03):** the search POST now answers `302 → SearchResults.aspx`, and an unrelated GET then hit `302 → customdisplay.htm?aspxerrorpath=` (ASP.NET error page). `lookup_pacs_by_name` posts with `allow_redirects=False` and returns None on any non-200 (pacs.py:348). Every exception is also None (pacs.py:361). So "portal changed/erroring" is indistinguishable from "no match", and the run logged "Enrichment complete: addresses added".
- Verdict: **71 is correct; 0 is NOT a trustworthy answer**. It is a silent enrichment failure, not proof the records lack addresses.
- Side defect: `doc_type` stores "Transfer on Death Deed\n4606292" (the instrument number is glued on).

## Codex consult (high) — GATE FAIL, reconciled
- P1 the no_address list/count must bypass actionable_condition → planned (own branch + own count query)
- P1 the superseded population → the no_address list uses the partition's first branch exactly, with no superseded exclusion
- P1 snapshot vs live drift (backfill) and P1 tax-cap drift → the summary shows the frozen number and the tab shows the live count. A one-line note appears when they differ. The tax cap stays on the list (owner rule: "never shown").
- P2 "couldn't be matched to a property" overclaims → the copy becomes "had no property or mailing address". The per-row reason comes from parcel_id: "Not matched to a parcel" / "No address on file for this parcel".
- P3 tenant tests + keep no_address out of the download/export/contact-lookup category → adopted

## Plan (owner approved 2026-10-03: separate PACS PR first; store per-row outcome; keep tax cap; no unmatched CSV)
- [x] 0. Owner ran the diag; root cause = PACS search redirect read as "no match" (see above)
- [x] PACS PR (branch fix/pacs-owner-search-redirect, worktree bl-wt/pacs-redirect, commit 9cae2a66): post_search follows the same-origin 302; found/no_match/failed; enrichment_data.pacs_name_lookup; honest step + completion lines
- [x] BE-1 results_category: ResultsListCategory + no_address_condition (list only)
- [x] BE-2 get_results: no_address branch, own no_address_count, schema field
- [x] BE-3 tests/test_results_no_address.py (Island 71/71, list == breakdown bucket on every row kind, tax cap, search, 422 on export/download/quote, tenant 404)
- [x] FE-1 types regen + ResultsCategory/ResultsListCategory split; lib/run-summary.ts + node:test (12)
- [x] FE-2 RunSummary / RunOutcomes (Live page too)
- [x] FE-3 page: one new-lead count, Run complete + icon, 3 tabs, CSV gating (csvHasRows vs tabHasLeads), EmptyNewLeads
- [x] FE-4 table copy per view, per-row reason, "No address" badge
- [x] V-1 tsc/eslint/next build; pytest subsets (PACS 1257 passed; UX 845 passed after supplying BL_TEST_REDIS_SERVER); Playwright 95/95 at 7 widths
- [x] V-2 Codex: consult FAIL->reconciled; PACS review FAIL->PASS; UX review NO-GO->(3 passes)->PASS

## Review
- 71 was right; 0 was not a trustworthy answer: a silent enrichment failure (PACS 302), now visible per row and in the run log.
- No new taxonomy: the six-bucket partition already reconciled. The UX now words it honestly ("had no property or mailing address", never "couldn't be matched"), puts new leads first, gives every outcome a way to inspect it, and stops saying "No records found" on a run that found records.
- Follow-ups: Island throttle (pacing + budget + deferral for the owner-name path); re-run 6b1f3445's records after the PACS PR deploys; FE PR must wait for the BE schema merge (types gate).

# Mailing-address forensic audit (2026-10-02)

Branch `audit/mailing-address-2026-10-02`, worktree `C:/Users/Windows/bl-wt/mailing-audit` (cut from origin/main `d10f95a6`; the main checkout is detached 562 commits behind, do not audit it).

Owner's question: for every supported WA county and record type, does BridgeLeads retrieve a legitimate owner/taxpayer mailing address when one is available? Evidence, not assumptions.

## Phases
- [x] 0. Fresh worktree from origin/main; read prior mailing history (memory + `docs/HANDOFF-mailing-address-2026-09-13.md`)
- [x] 1. Map architecture source -> UI (5 parallel read-only mappers: county_gis, enrich orchestration, persistence/API/export, scraper registry, recovery sweep)
- [x] 12. Read-only prod DB analysis (`scratchpad/dq_mailing_audit.py` via `railway run`, role postgres, transaction_read_only=on). Result: coverage is COUNTY-shaped, not record-type-shaped.
- [x] 4. Clark + Benton probate jobs pulled (ids, ranges, counts, logs, samples) — see report
- [x] 2/3. County x record-type matrices (code + prod config + official-source research) — see final report
- [x] 5. Real parcels verified: Clark 196948000 + 97976264 (PIC), Benton 131073011125003 (PACS: county publishes mailing, BridgeLeads NULL), Okanogan 9935250696 / 1250110000 / 3322070010 (TaxSifter: 1250110000 is county-owned, assigned to two leads = wrong inference), Thurston 74700001201 (A+)
- [x] 6/7/9/10/11. Confirmed from code: no property->mailing copy in enrichment (but the PACS grid parser WAS a situs echo: fixed); parcels never int-cast; skip trace gates only Tracerfy; dedup does not block later lookups; one column name end to end
- [x] 8. Sources probed: PACS forms identical on 6 portals (Island offline), Clark PIC 429 after ~10 fast requests, Chelan detail GET 500 without session, Whitman token-required, Kitsap psearch 500s
- [x] Phase 1 `86195315`: pacs_parcel.py adapter (7 PACS counties) + pacs.py situs-echo fix + detail parser; 72 tests
- [x] Phase 2 `c07d7c78`: thurston_assessor.py; 24 tests
- [x] Phase 3 `1d2c3d2a`: Okanogan never infers parcel from surname; TaxSifter owner addresses shared helper; 36 tests
- [x] Phase 4 `77a6a86c` + `e4f1d153`: workers/data_quality.py hourly sweep + ops alert + scripts/data_quality_report.py; 17 tests. Prod dry run: king code_violation 37014cb9 is a TRUE positive (3.5% mailing vs 65% baseline)
- [x] Phase 5 `a91da0db` (stacked on -76's 9ff6bceb): wire adapters into county_gis `_BULK_MAILING_SOURCES`; `has_mailing_source()` drives deferral + `mailing_missing`; recovery/backfill discover `parcel + NULL mailing` rows marker-independently (Snohomish tax 1,751)
- [x] Phase 6 `99673842`: backfill script (dry-run default, county-scoped, fill-only, outcome counts) — counts to owner, approval before apply
- [x] Phase 7: live E2E (pipeline -> DB -> API -> CSV): Benton 4/4 MATCH vs independent county read, Thurston filled, Clark deferred (PIC URL serves no record; reported to -76). Codex r1-r5, r5 GATE: PASS. Journal entry. UI rendering verified by code only (MailingValue renders the API value verbatim); no browser run
- [x] Codex consult with the evidence (scratchpad `codex_consult_out.txt`): root cause CONFIRMED fleet-wide; P1s to honor: PACS parcel→prop_id identity must be corroborated (explicit parcel_mismatch), never reuse the owner-NAME PACS parser for parcel enrichment, PACS "mailing" built from address lines may be a situs echo (reject mailing == property unless the page labels it mailing), provenance on every write, backfill discovers rows independent of deferred markers with dry-run + per-source outcome counts + rollback; DQ report needs outcome distributions not just coverage %.
- [x] Coordination: Clark PIC mailing is being built by session -76 (worktree wt-clark-mailing, uncommitted, Codex P1s in progress, no PR). Clark is OUT of my fix scope; I stack on its `_BULK_MAILING_SOURCES` / `has_mailing_source()` after it merges. Until then I touch only NEW files.
- [ ] CHECK-IN with owner: findings + proposed fix scope before any code change
- [ ] 13. Admin data-quality health report (per-run coverage %, baseline comparison, warning)
- [ ] 14/15. Fix at the right abstraction (county adapter for the counties that have a public source); never fabricate; fill-only writes
- [ ] 16. Historical backlog counts (done, see report) + idempotent backfill design (no quota, no skip-trace, resumable, rate-limited) — approval before running
- [ ] 17. Regression tests (list in owner prompt)
- [ ] 18. Browser E2E (Playwright, not Claude-in-Chrome) for Clark + Benton probate
- [x] Codex review r1-r5 (r5 GATE: PASS); journal; memory

## Working notes
- Prod kill switch `COUNTY_GIS_RESTRICTED_MAILING_ENABLED=true` on worker (read 2026-10-02) — not the cause.
- Clark probate job `62404bd0` (admin, 09/01/2025..09/30/2026): 1335 rows, 1335 parcel, 1292 property, **0 mailing**, 0 deferred markers. Logs never mention a mailing lookup; "Enrichment complete: addresses added".
- Benton probate job `bc8d507c` (admin, 07/04..10/02/2026): 7 rows, 4 parcel, 4 property, 0 mailing.
- Every 0%-mailing county (benton, chelan, clark, okanogan) is 0% on EVERY record type it has; king/pierce/snohomish/cowlitz are 56–100%. Snohomish tax_delinquent since 09-18: 1,751 rows, 0% mailing, parcel 100%, no deferred marker (pre-#346 rows, never retried).

## Review
Root cause: county coverage gap in the shared enrichment (no mailing source outside pierce/king/snohomish/cowlitz), plus a PACS situs-echo parser and Okanogan surname-invented parcels. Fixed on this branch (11 commits on top of -76's Clark commit); 475 targeted tests green; full suite NOT run (memory-reaped). Not merged, not deployed, no prod data changed. Next: -76 PR, this PR, backfill dry runs, owner approval per county.

---

## Contact lookup stuck in "starting" (2026-11-07) — branch `fix/contact-lookup-stuck`

### Root cause (verified against production catalog + rows, read-only)
- `contact_lookup_actions`, `contact_lookup_action_results`, `contact_lookup_action_events` carry ONLY
  migration 101's untargeted `*_user_isolation` policy (needs `app.current_user_id`). Workers and the
  reconciler run as `bridgeleads_system` (NOBYPASSRLS) with no tenant GUC, so they see 0 rows.
- 101 left the `_app`/`_system` policies to `scripts/apply_rls_cutover_policies.sql`, never re-run in prod.
  Catalog audit: these 3 are the only RLS tables `bridgeleads_system` can SELECT with no system policy.
- Effect: worker T1 `_move(dispatching->running)` updates 0 rows and returns `not_dispatching` silently;
  reconciler P1 (30-min expiry) selects 0 rows silently. All 3 actions ever created sit in `dispatching`
  (Clark 643 / Thurston 35 / Pierce 9 leads, one account). 0 pending rows, 0 Tracerfy credits: nothing bought.
- Codex consult (read-only) concurred; corrections folded in below.

### Phase 1 — backend (5 files)
- [x] Migration 133: role-guarded, idempotent, one transaction. On actions/results: drop `_user_isolation`,
      add `_app_select`, `_app_insert` (GUC), `_system` FOR ALL. On actions: `_app_update` FOR UPDATE
      (GUC AND status='dispatching', USING + WITH CHECK). On events: app select/insert, system select/insert.
      Postcondition: if both roles exist, assert the system policies exist. Downgrade drops every
      replacement policy, then restores `_user_isolation`.
- [x] `scripts/apply_rls_cutover_policies.sql`: tighten the existing actions `_app_update` to
      status='dispatching'; fix its comment. Script and migration agree.
- [x] Recurrence guard: a beat check (own task, not inside the latency canary's early return) that alerts
      when any RLS-enabled public table `bridgeleads_system` can SELECT has no policy applying directly to
      that role for SELECT/ALL. Catalog-only, never RLS-filtered.
- [x] `run_action` T1 zero-row: log and return distinct outcomes for invisible-or-missing,
      past-deadline, and not-dispatching.
- [x] Tests: migration policy shape + system role can move/expire an action (integration, skips without
      roles), drift-check query flags a table with only a PUBLIC policy, T1 outcome classification.

### Phase 2 — frontend (bridgeleads-web, branch `fix/contact-lookup-stuck`)
- [x] `ContactLookupProgress.tsx`: `dispatching` (no reason) older than 5 min shows "taking longer than
      usual to start"; `running` gets its own copy. No billing claim in delayed copy beyond what the
      dispatching state guarantees. Unit test.

### Not doing (existing design already covers it; the defect was visibility, not lifecycle)
- Rebuilding lifecycle/heartbeat/retry/idempotency: states, 30-min deadline, lease take-back, republish,
  fenced tokens and per-row billing decisions already exist and are correct once rows are visible.

### Owner approval required
- Merge + deploy (migration 133 runs on API boot). Within ~2 min after, the reconciler expires all 3
  stuck actions -> leads `abandoned`, page shows "didn't start in time, nothing charged". Customer re-quotes.
- Low, separate: `anon`/`authenticated` hold full grants on `pending_skip_trace_rows` (RLS forced, no
  policy for them, so blocked); revoke in a later change.

### Phase 1 review (2026-11-07)
- Done, uncommitted in worktree `C:/Users/micha/bl-wt/contact-stuck`. 6 code files (the 6th is the
  schema test that asserted the incident's RLS refusal; relaxed to assert only the guard).
- Tests on isolated `bridgeleads_cls_test` (alembic 132->133 clean, after merging main whose 130-132 are privacy): new file 6 passed; contact_lookup /
  reconcile / beat_schedule / rls subset passed (2 rls_isolation failures were fixture grants missing on
  a fresh DB, proven environmental). Mutation: dropping the actions system policy fails the migration's
  own postcondition. ruff clean. No Python type-checker is configured in CI.
- Codex: consult concurred; adversarial review 0 Critical/High, "would deploy". Fixed both Mediums
  (single-role cluster now fails; drift alert states it is a convention check). Low accepted:
  the run_action test uses a missing id, not an RLS-hidden existing one.
- Production read-only: drift SQL flags exactly the 3 ledger tables today.

## Contact lookup follow-ups (2026-11-07, branch `fix/contact-lookup-followups`)
- [x] Migration 134: revoke everything anon/authenticated hold in public (tables, sequences, functions, default
      privileges) and service_role EXECUTE on functions; object by object, owned objects only, extensions skipped;
      postcondition (tables incl. foreign + column privileges; callable definer functions). Downgrade no-op.
      Why: Data API serves public to the publishable key; SECURITY DEFINER privacy_rule_rows() was callable by anon.
- [x] Hourly audit alerts `api_role_exposure` (same checks, effective privileges incl. PUBLIC).
- [x] Status route returns `as_of` (server clock); FE times the slow-start copy on it (Codex Medium from #319).
- [x] Tests: tests/test_supabase_api_roles.py (7), as_of assertion in test_contact_lookup_status.
- Disagreement with Codex (recorded): no global `ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC`;
  it would silently break future migrations whose app roles rely on the default; the hourly audit catches a
  definer function callable through PUBLIC within the hour.
- Owner: disable the Supabase Data API in the dashboard (nothing uses it); send the customer note (draft in session
  scratchpad). Customer already re-ran Pierce after the fix: settled 2026-11-07, 8 found / 1 not found.

## Canary: per-type down state + recovery alert (2026-11-15)

Why: `health_status` is one flag per connector, so (a) a second broken record type on an
already-down connector never paged, and (b) a connector-level down->healthy flip can be
another type recovering. Codex consult before build; owner chose Redis + email-only recovery.

- [x] Redis marker per (connector id, record type) = the bad kind it was paged with
      (`canary` / `canary_zero_output`); written only after the unit's status commits
- [x] DOWN pages when THIS type is not already marked down (was: connector-level status)
- [x] Same-type success (records this week, or historical hit) clears the marker and,
      if one was set, sends "Canary RECOVERED" to e-mail + audit row only (no Better
      Stack: its webhook would open a new incident, not resolve the DOWN one)
- [x] Tests on real Postgres + Redis: Lewis mixed-type false recovery, second-type DOWN
      pages, zero-output recovery, inconclusive history is not recovery, no PII in bodies
- [x] Codex review gate, ruff, canary + ops-alert tests

Accepted limits (Codex): Redis is best-effort (lost key = missed recovery mail or one
extra DOWN page, still cooldown-limited); marker cleared before the send, so a failed
e-mail loses that recovery (the audit row still records it); DOWN cooldowns untouched,
so a flap back to down within the cooldown stays suppressed as today.

Review: Codex consult -> owner picked Redis + e-mail-only -> build -> Codex NO-GO x2
(High: undelivered DOWN never retried; Mediums: time limits swallowed by the Redis
handlers, webhook=False untested through the real sender) -> fixed: DOWN marker stored
`canary_unsent` and promoted to `canary` only after delivery, reraise_time_limit in every
Redis handler, real-sender tests sync + running loop -> Codex GO. 55 passed locally
(test_canary_check, test_ops_alerts); enrichment canary 11 passed. Pre-existing local-only
failure: test_db_canary::test_the_next_tick_samples_again_once_the_gate_expires fails on
unchanged main too (key gone before pttl; slow local Redis connect), unrelated.

## Clallam cross-scraper integrity + no-address promotion leak (2026-11-15)

Investigation (read-only prod) — runs 7dfa7d6c probate / 8f70234c pre / cd7ae48b death, one account:
- Pre (3 LP + 12 NTS) vs Death (23 recorded "Death"): 0 shared instruments; equal "15 already
  delivered" is coincidence. Death's 15 = 14 delivered by the probate run 11 min earlier + 1 older probate run.
- EagleWeb probate includes DEATH + TOD by design; death_certificate (whole-label DEATH) is a subset.
  Owner: keep, disclose the overlap. Dedup once per property (parcel|address): owner confirmed.
- 51/77 delivered probate leads mailing "Pending" = deferred lookup; policy is property OR mailing.
- DEFECT (systemic): mailing recovery fills rows of done jobs that had NO address at delivery; they
  become live "new" leads never billed/claimed-as-delivered/e-mailed (Clark 62404bd0 643 billed vs 655
  live; Jefferson 013bbdd6 39 vs 46; King/Cowlitz too). CV rows are already safe (held by
  mark_not_qualified_rows). Owner chose: promote AND bill.

Plan (Codex consult before code; approval between phases):
- [x] Phase 1 hold (`7831916c`, Codex GO, ~1,945 tests): at delivery, hold every non-CV record type's no-address rows (+ same-run siblings)
      with delivery_excluded_reason = 'no_address'; add to EXCLUSION_REASONS; No-address list keeps
      listing held rows until late-delivered; idempotent on watchdog re-run. Stops the leak.
      Codex design consult adds: deliverable_before_cap_sql must exclude NO_ADDRESS (not just
      NOT_QUALIFIED); owner_recovery/property_recovery may still enrich NO_ADDRESS-held rows;
      hold every same-run sibling of a held survivor; run_breakdown live partition counts a held
      row as no_address; keep weak-claim release; hold failure is fatal before delivery.
      Files: lead_actionability.py, plan_cap.py, tasks.py, results_category.py, run_breakdown.py
      (1a) + owner_recovery.py, property_recovery.py (1b), tests per sub-phase.
- [x] Phase 2 late delivery (`bb4e9353`, Codex NO-GO tax cap -> GO): widen cv_late_delivery to deliver + bill a held no_address row once it
      has an address (any record type), same locks/grant_records/late_delivery proof/notice; flag-gated.
- [x] Phase 3 historical: dry-run report (below); owner decides. Nothing written.

### Phase 3 dry run (read-only prod, 2026-11-16)

Rule: done, billed, non-CV runs; a row counts when it is a live lead now (address, not excluded,
not duplicate, not privacy-suppressed, no late_delivery) but had NEITHER address when its run was
billed (property empty or property_recovery_last_at > billing_applied_at, AND mailing empty or
mailing_recovery found after billing). Gap = live leads - billed_count. Ids are prefixes; no PII.

A. Exact match (candidates = gap), all account b6d2095d, all still hold their claim: 45 rows
   - Clallam probate 7dfa7d6c (2026-11-15): 3
   - Clark probate 62404bd0: 12, 371c1a44: 10, e6e09238: 11, 5176d851: 1
   - Jefferson probate 013bbdd6: 7
   - King tax e629d68a: 1
B. Partly explained (candidates < gap): King tax b2f2ecd5 (acct ba64975a) 22 of 24; King tax
   230a1d0f 6 of 8; King pre 7afdda0c 2 of 32; Cowlitz probate 4bc38e82 1 of 7. These runs predate
   the breakdown snapshot (Sep 2026); the rest of each gap has other causes (not this bug).
C. Unattributable: Cowlitz probate 4f1fbb37 (gap 13) and pre dfa811a0 (gap 8): every live row now
   has both addresses but carries no recovery stamp, so which rows were unbilled cannot be told
   from the data. Same class of leak, written by a path that leaves no timestamp.
D. Separate anomaly (not this bug): King tax 68d83263, acct 01dc9396 (Starter, limit 50), manual
   run 2026-09-04, record_count 10,344, billed 0, 16,549 live leads (5,865 match the rule).
   Looks like a pre-cap run that was never capped or billed; needs its own look.
E. Negative gaps (live < billed; Pierce, King tax, Okanogan): rows billed that are no longer leads
   (lost actionability later). Opposite direction; not this bug.

Phase 2 does NOT touch any of these: they carry no no_address marker, so they stay live and
unbilled. Options for the owner (nothing done without approval):
   1. Leave them (recommended): the customer already received them; charging months later, in the
      current window, is a surprise bill for data already used.
   2. Stamp them no_address so Phase 2 bills them now (billing change; current window).
   3. Hide them (stamp held, no bill): takes away leads the customer may already be working.
   OWNER (2026-11-16): option 2, bill them. scripts/backfill_hold_unbilled_no_address.py stamps
   exactly the 45 (prod read-only check of its selection: 7/10/1/12/3/1/11 = 45; account is
   agency/unlimited, the one King tax row is 2026 and cap-exempt). Run ONLY after the Phase 2
   deploy, with owner approval: dry run, then --apply --expect 45. King 68d83263 anomaly: later.
- [ ] Copy (frontend repo): No-address tab wording ("may still be pending"); probate/death overlap note.

## Canary: re-probe down connectors promptly; Clallam tax retry backoff (2026-11-18)

Cause (read-only prod): Clallam tax canary 2026-11-16 20:18 UTC, PID 17038 portal page had no tax
table 3x within ~1 s (300 ms retry gap) -> connector 'down' (hidden from customers). Page reads fine
now. 'down' gets no canary priority (only never-checked/'unknown' do), 5 random units/hour of ~68,
so it sat 30+ h. Owner-approved one-off probe 2026-11-18 -> healthy (6 leads), RECOVERED sent.
- [x] 1. `_canary_units`: down connectors share the priority slots (pending keeps >=1 while any
      down exist), random sample, the Redis-marked type (one MGET, 2 s bounded, advisory);
      recovery probes run LAST in the tick; siblings stay in rotation. `_canary_check_impl`: a type
      that failed this tick keeps its connector down, and a connector down at tick start stays
      down until its last unit this tick has run.
- [x] 2. Clallam `_portal_status`: waits 2 s then 5 s between retryable failures, never under POLITE_DELAY_MS.
- [x] Tests (positive-controlled), ruff; Codex 8 review rounds, no Critical/High; every P2/P3 fixed
      except the one below.
Owner (2026-11-18): ship as is. Known limit (Codex P2, pre-existing): one health flag per connector,
so recovering one marked type can relist a connector whose other marked type is still broken
(that type still pages on its own). Per-type health would need a migration + listing change.

---

# Parcel review CLI (2026-11-24) — branch feat/parcel-review-cli

Why: #675 leaves a handwritten-parcel match as a review candidate (`ambiguous` + `apn_candidates`),
never attached. Owner chose a review tool over hand edits.

Design (Codex consult 2026-11-24, reconciled): store the operator's decision PER RECORDING, and
apply it in the scraper BEFORE the run inserts and dedups. Rejected: patching the finished row —
its weak claim was already released (`release_parcelless_no_address_claims`), and adding a parcel
changes `dedup_hash`, so it could bill a property already delivered under another key (Codex).

## Phase 1 (≤5 files)
- [x] Migration + model `parcel_review_decisions` (state, county, instrument_number, parcel_id,
      decision approved|rejected, reason code, reviewed_by uuid, reviewed_at). Unique per
      (state, county, instrument). RLS on, system role SELECT/INSERT only (write-once), no app
      read (public-record fact, shared by every account).
- [x] `src/workers/parcel_review.py`: scope WA/benton; eligible rows are #675 prefix-review rows
      (exact evidence, one 15-digit candidate equal to the evidence's parcel and under its
      prefix); EVERY ambiguous row of the recording must be eligible and name the same parcel;
      approve first checks the parcel is that candidate (no GIS request otherwise), then looks
      up its county GIS site address and refuses if there is none; the write re-checks the
      candidates in the same statement; one write-once decision per recording; reject takes
      fixed reason codes.
- [x] scripts/apply_rls_cutover_policies.sql installs the table's SELECT/INSERT policies for a
      cutover run after migrations (Codex round 6). Follow-up: migration 158
      nts_recorder_documents has the same pre-existing gap.
- [x] `scripts/parcel_review.py`: list / show / approve / reject, nts_review operator pattern
      (DATABASE_URL_MIGRATE + privacy_operator_check, no names in `list`).
- [x] Tests (real test DB, no mocks): 41 incl. two-transaction race and operator gate.

## Phase 2
- [x] `eagleweb._resolve_index_prefixes`: an approved decision for the row's instrument sets
      `parcel_id` + outcome `found` (`parcel_source = operator_review`) before save; rejected
      -> stays `unreadable` with no candidate. Tests.
- [x] (documented in the CLI; needs a customer run) Davis-type rows outside the rolling window need a custom-date run to pick the decision up.
- [x] Codex (Phase 1 review, High): apply an approval ONLY when the run freshly produces the same
      eligible singleton (prefix evidence, one 15-digit candidate == approved parcel); then set
      parcel_id and let normal enrichment fetch the situs, exactly like a cover-sheet `found` row,
      so the dedup key matches the existing parcel path. Keep the pre-review raw_html_hash (source
      fingerprint) unchanged. A same-job retry whose row was already saved keeps it untouched (the
      fingerprint conflict skips it); the decision applies on a fresh job. Test both retry paths.

## Out of scope
AcclaimWeb / Laserfiche candidates (multi-parcel recordings need a different rule — Codex).

## 2026-11-24 — Cowlitz tax: read minimum bids by position (re-issued 11/5 listing)

**Problem:** the Treasurer re-issued the listing PDF without changing its "Last Update 11/5"
header. Amounts accrued and gained thousands separators, and in text order the first two
rows' bids now land after the page footer. Row 1's bid is printed `4.447.43`. The text parser
fails closed ("row 6204902 has no holder or minimum bid"), so the connector cannot go live.

**Fix (one phase, 4 files):**
- [x] `src/scrapers/cowlitz_wa_tax_delinquent.py`: read text items with coordinates (pypdf
      visitor, same page cap and encryption checks). A bid is an amount in the Minimum Bid
      column (x >= the header's x - margin). It belongs to the row whose parcel-id item, on the
      same page, is the nearest one below it, within one row's height. Exactly one amount per
      row, every amount assigned, or the run fails. Text order still gives holder and situs.
- [x] Amount format (revised after Codex: `4.447.43` is HELD, not read): `1234.56`, `1,234.56`, and `4.447.43` (one consistent separator for
      thousands groups, two decimals). Anything else fails the run.
- [x] `tests/test_cowlitz_tax_delinquent.py` + fixture `cowlitz_tax_listing_items_2026-11-24.json`
      (positioned items from today's PDF, owner names redacted): bids by row, the dotted bid,
      a row with two amounts fails, an amount with no row fails, "Starting bid TBD" is ignored.
- [x] Local real run + Codex review (GO on round 5)
- [ ] Push + PR + merge (needs owner OK), then Playwright QA, then activation (owner OK)

### Review (2026-11-24)
- Shipped locally on `fix/cowlitz-tax-postsale-listing` (5 commits, 3 files + this plan):
  `nts_pdf.extract_pdf_items` (positioned text; `extract_pdf_text` behaviour unchanged),
  `read_bids` in the Cowlitz scraper, 58 Cowlitz tests (470 across PDF + tax suites).
- Live run on today's county PDF: 7 listed, 6 leads, 1 held (`6204902`, bid printed
  `4.447.43`), every bid matching its row; `080980081` keeps "sale date pending".
- Codex: plan review (4 High folded in), then 5 diff reviews: NO-GO x4 (column bounds,
  property-id pairing, footer identity, duplicate rows, column to page foot, one-PDF test),
  GO on round 5. Its last Low (UTC sale-day boundary) fixed; no unit test for it because
  `scrape()` reads the clock directly and tests here may not mock.
- Disagreement recorded: Codex asked for right-edge alignment; the live PDF starts
  same-length amounts at different x (519.3 vs 525.6), so a measured bid box is used instead.
