# Terms of Service version bump: cutover runbook (audit 2026-12, P3)

The Terms section 3 rewrite (FE branch `audit/bridgeleads-legal-compliance`) adds renewal, trial,
cancellation, refund and price-change terms. That is a material change, so it ships with a
`terms` version bump. **Nothing here has been run.** Every step needs the owner's go-ahead.

## Blockers before any step

1. The owner and counsel close every `<Fill>` in Terms section 3, `/cancellation-policy` and
   `/refund-policy`:
   - renewal reminder;
   - cancel timing and proration;
   - refund rule;
   - price-change notice period.
2. The owner approves the final text, including one sentence I added that is a business commitment:
   "A new price applies from your next billing period after the notice, not to a period you have
   already paid for." This matches Stripe's default for price changes at renewal, but it is the
   owner's promise to make.
3. The new version is the **publish date** (`YYYY-MM-DD`). The bump is not prepared in advance
   because that date is not known yet.

## What the bump does in production (verified in code, 2026-12-15)

- **Every existing customer is blocked until they re-accept.**
  - `LEGAL_REACCEPT_ENFORCED` is on, so `refuse_if_acceptance_required` (`legal_acceptance.py`)
    returns 403 `legal_acceptance_required` on every non-exempt route for anyone without a row for
    the new version.
  - The FE re-acceptance screen takes them through it.
  - This is intended, but it is customer-visible: the owner may want to send a notice first. Sending
    one is a customer communication and needs separate approval.
- **Signup keeps working throughout.** The FE reads the current versions from `GET /auth/config`
  at submit time, so it always submits what the BE expects.
- **No Terms grace window exists.** Only Privacy has one (`PREVIOUS_PRIVACY_*`). It isn't needed,
  because signups submit the BE's versions. The cost is that during the deploy gap, someone may
  accept the new version while looking at the old page text.

## Ordering constraint (why the steps below are in this order)

- FE CI regenerates `lib/api-types.generated.ts` from the **backend main** OpenAPI and fails on any
  diff. `LEGAL_VERSIONS` is typed against it.
- So an FE PR carrying the new date fails CI until the BE bump is on `main`. The BE must merge first.
- Merging BE to `main` deploys it. That opens a window in which re-acceptance demands the new version
  while bridgeleads.io still shows the old Terms text. Keep that window to minutes.

## Steps

1. **BE PR** (one commit):
   - In `src/config/constants.py`, set `LEGAL_DOCUMENT_VERSIONS["terms"]` to the publish date.
   - Regenerate `schema/openapi.json` (the `LegalVersions` literal).
   - Run `pytest tests/test_legal_acceptance_registration.py tests/test_legal_reacceptance.py tests/test_legal_acceptances_schema.py`
     against the guarded test database.
   - Get a Codex review.
2. **FE PR**, prepared at the same time:
   - In `app/(marketing)/terms/page.tsx`, set `lastUpdated` to the same date and remove the `<Fill>`s.
   - In `lib/legal-versions.ts`, set `terms` to the same date.
   - Regenerate `lib/api-types.generated.ts` after the BE merge.
   - `lib/legal-versions.test.mjs` checks that the page date and the constant match.
3. With the owner's merge approval: merge the BE PR and verify the Railway deploy. Check that
   `GET /auth/config` returns the new `terms` value.
4. Re-run FE CI right away. It goes green against the new `main` schema. Merge, then verify that the
   Vercel production deployment serves the new `/terms` date (see the Vercel deploy pitfalls note in
   memory: confirm the domain with `vercel inspect`).
5. Smoke test with a **test account only**:
   - a fresh signup records `terms` with the new version;
   - an existing test account gets the re-acceptance screen, accepts it, and is unblocked.
6. Rollback: revert the BE constant first. That unblocks users at once, because their old rows match
   again. Then revert the FE.

## Open question for counsel

Whether re-acceptance-on-login is adequate notice of a material change for existing subscribers, or
whether advance email notice is also needed. This is relevant to state auto-renewal laws, for example
California's ARL notice-of-material-change rules.
