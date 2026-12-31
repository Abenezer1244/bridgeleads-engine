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
- **The gap affects existing customers too, not only signups** (independent review, 2026-12-15).
  From the BE merge onward, every signed-in customer gets 403 `legal_acceptance_required`. The
  re-acceptance dialog links `/terms`, which still serves the old text, so a customer could record
  acceptance of a version they were never shown. Steps 0 and 4b below close that gap.

## Ordering constraint (why the steps below are in this order)

- FE CI regenerates `lib/api-types.generated.ts` from the **backend main** OpenAPI and fails on any
  diff. `LEGAL_VERSIONS` is typed against it.
- So an FE PR carrying the new date fails CI until the BE bump is on `main`. The BE must merge first.
- Merging BE to `main` deploys it. That opens a window in which re-acceptance demands the new version
  while bridgeleads.io still shows the old Terms text. Keep that window to minutes.

## Steps

0. **Before the BE merge**, with the owner's approval, set `LEGAL_REACCEPT_ENFORCED=false` on the
   Railway api service. Signup still records acceptance; existing customers just aren't blocked
   during the gap.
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
   4b. Only once production `/terms` shows the new date, set `LEGAL_REACCEPT_ENFORCED=true` again.
5. Smoke test with a **test account only**:
   - a fresh signup records `terms` with the new version;
   - an existing test account gets the re-acceptance screen, accepts it, and is unblocked.
6. Rollback:
   - set `LEGAL_REACCEPT_ENFORCED=false` first, which unblocks everyone at once;
   - then revert the BE constant and the FE together (while BE `main` carries the new literal, every
     unrelated FE PR's CI fails);
   - then re-enable enforcement.
   Accounts that signed up or accepted only the new version have no row for the old one, so they will
   be asked to re-accept the old version. That is expected after a rollback.

## Open questions for counsel and the owner

- Whether re-acceptance-on-login is adequate notice of a material change for existing subscribers.
  See the next paragraph.
- **Purchase confirmation:** our code sends no acknowledgment email after a paid subscription starts
  (only welcome, trial and similar messages). California's ARL and similar laws expect one that
  states the renewal terms and how to cancel. Decide whether Stripe receipts (a dashboard setting,
  not in code) are enough, or whether we add our own.
- **Refund versus termination:** Terms section 12 lets either party terminate at any time. With
  "non-refundable", that would let us end an annual plan without cause and keep the fee. Counsel
  should add a pro-rata refund when we terminate without cause, or narrow section 12.
- **Cancellation by email:** `/cancellation-policy` and `/refund-policy` give legal@bridgeleads.io
  as the fallback. The footer calls privacy@ "the one published, monitored inbox". Confirm legal@ is
  read before publishing, or switch to privacy@.
- **Proration, part answered by the code:** a downgrade gets no credit (`proration_behavior` "none",
  BillingTab.tsx). The portal's cancel timing is still unknown.

Whether re-acceptance-on-login is adequate notice of a material change for existing subscribers, or
whether advance email notice is also needed. This is relevant to state auto-renewal laws, for example
California's ARL notice-of-material-change rules.
