# Asotin County, WA: completion (branch `feat/asotin-wa-completion`)

## Finding (2026-12-31, read from main at 38f37459)
The run holds a row only when it has NEITHER a property NOR a mailing address
(`plan_cap.mark_no_address_rows`). Asotin probate and tax check owner, parcel, property and
mailing address in their readers. Asotin trustee_sale and pre_foreclosure do not: a lead with
one address, or no owner, can be delivered and billed.

## Phase 1: strict hold (`asotin_strict_v1`)
- [x] `src/api/lead_qualification.py`: policy + Python and SQL twins (usable owner, parcel,
      known property address, known mailing address); state; reasons reuse existing codes.
- [x] `src/workers/tasks.py`: stamp at the single insert for an Asotin, WA run of
      probate / pre_foreclosure / trustee_sale / tax_delinquent; hold after enrichment with
      `mark_no_address_rows` and `mark_not_qualified_rows`; one run-log line counts both.
- [x] `src/workers/tasks_helpers/dedup.py`: a qualified member outranks unqualified ones.
- [x] `src/workers/tasks_helpers/plan_cap.py`: a prior-run copy of a held lead is held, not
      shown as already delivered.
- [x] `src/workers/cv_late_delivery.py`: exclude the policy from the no-address release.
- No late delivery: a later run takes the claim and delivers it. No migration, no switch
  (Asotin has three manual configs and no scheduled ones). Rows already stored are unstamped
  and keep today's rule.

## Phase 2: pipeline tests through the real `run_scrape_job`
- [x] `tests/test_asotin_strict_run.py`: all four types: positive, held for each missing field,
      billed once, rerun not billed again, held lead delivered by a later complete run,
      CSV with a formula in a field, verified zero, source failure unbilled, batch run.

- [x] The Asotin tax reader applies the 18-month recency cap: it billed leads the site hides.
- [x] Owner decision 2026-12-31: Asotin is exempt from that cap (`TAX_CAP_EXEMPT_SOURCES`); the drop stays as a safeguard.

## False-zero guard for the tax crawl (branch `feat/asotin-tax-false-zero-guard`)
- [x] `pacs_tax_crawler.py`: a zero is stored only between two parcels showing debt; alert.
- [x] Codex on the plan: NO-GO on retrying unproven parcels first (starvation). Kept, because in
      an outage no parcel can be proven, and afterwards the oldest are read first (tested).
      Adopted: any parcel showing debt is proof; known debtors never come from the batch.

## Phase 3: website (bridgeleads-web, `feat/asotin-lis-pendens-copy`)
- [x] Lis pendens wording on the county page, title and selection chip.
- [x] Held Asotin records no longer promise automatic delivery.
- [x] Chromium at 1440px and 390px: selection, results, export, held record.

## Phase 4
- [x] Source research and `docs/audits/asotin-wa-seven-type-report.md`.

## Phase 5
- [x] ruff, OpenAPI check, full backend suite in six groups, website type check, lint, tests, build.
- [x] Codex: plan, phase 1 (one Medium, one Low, both fixed), final diff and security (GO, none open).

## Review
Handed to the owner: public county count, Tribune access, reCAPTCHA solving,
push / merge / deploy. Columbia and Ferry share the tax reader and need the same cap check.
