# BridgeLeads website compliance audit, December 2026: executive report

This is a delta on the November 2026 audit (`docs/legal/audit-2026-11/`).

**This is engineering evidence, not legal advice.** Nothing here says BridgeLeads is legally
compliant or protected from lawsuits. Every item marked "counsel" needs a qualified attorney before
publication.

Status as of 2026-12-16:
- All changes are on local branches (`audit/bridgeleads-legal-compliance` in both repos), unpushed,
  undeployed.
- Nothing in production was changed. No billing, data, customer communications, tracking or
  registrations were touched.

## What changed (frontend, 6 local commits; backend docs only)

| Area | Change | Ships when |
|---|---|---|
| Legal pages | New `/cookies`, `/refund-policy` and `/cancellation-policy`, linked from the footer. The cookie notice now links `/cookies`. They are sub-pages of the Privacy Policy and Terms, not separately versioned. | After the owner `<Fill>`s are closed |
| Terms section 3 | Rewritten to cover plans, metered lookups (both the quoted kind and the automatic per-search add-on), the card-free trial, automatic renewal, online cancellation, refunds and price changes. | Only with a Terms version bump (`TERMS-CUTOVER.md`) |
| Marketing claims | "Never a resold list" / "not from a list broker" now say the records are read directly and owner contacts come from a skip-trace provider. Fixed in 5 places (November P2-9). | With the branch |
| Third-party code | LightPillar confirmed as React Bits (MIT + Commons Clause). Licence notice and full text added. | With the branch |
| Accessibility | Focused controls were hidden under the cookie notice (WCAG 2.2 2.4.11). Faint text on sign-in/sign-up (1.4.3). The /cookies table could not be scrolled by keyboard (2.1.1). | With the branch |
| CI guard | Terms/Privacy text is pinned to its version by hash. An edit without a bump fails CI, and a new version cannot carry `<Fill>`. | With the branch. It intentionally fails this branch until the cutover. |

## Legal-risk matrix

Likelihood and impact are engineering judgement. "Counsel" marks items whose legal weight an
attorney must set.

| # | Risk | Likelihood | Impact | Status | Owner of next step |
|---|---|---|---|---|---|
| 1 | Placeholders live on /privacy and /terms: entity name, mailing address, governing law, dispute clause (Nov P0-3) | Certain (live) | High | **Open** | Owner + counsel |
| 2 | Terms had no renewal, trial or cancellation terms (Nov P1-7, Terms half) | Certain (live) | High (state auto-renewal laws, ROSCA) | Drafted on branch. Blocked on 4 `<Fill>`s and the version cutover | Owner + counsel |
| 3 | No purchase-confirmation email with renewal terms and how to cancel | Likely | Medium-High (e.g. California ARL) | **Open**. Decide whether Stripe receipts suffice | Owner + counsel |
| 4 | "Terminate at any time" plus "non-refundable" lets us end a paid annual plan and keep the fee | Possible | Medium (unconscionability, UDAP) | **Open** | Counsel |
| 5 | Annual downgrade forfeits prepaid time (Nov P1-9) | Certain (code: no proration) | Medium | **Open**. Re-confirmed in code | Owner |
| 6 | Cancellation-by-email fallback uses legal@, but the footer calls privacy@ the only monitored inbox | Possible | Medium (a working cancel route is required) | **Open** | Owner |
| 7 | GA4 `_ga` cookies set before any interaction. A notice, not consent (Nov P1-8) | Certain (live) | Low if US-only; High if EU/UK in scope; CA CIPA exposure | **Open** on the EU/UK scope decision | Owner + counsel |
| 8 | Promotional email held until `COMPANY_POSTAL_ADDRESS` is set (Nov P1-5) | n/a | CAN-SPAM, if promos are sent | **Open**. The guard holds | Owner |
| 9 | Legal entity and registration not established: WA CCFS search was inconclusive | Unknown | Medium | **Open** | Owner |
| 10 | Data-broker registration status (Nov P0-5) | Unknown | High | Not re-verified here | Owner + counsel |
| 11 | Re-acceptance gap during a Terms bump: customers accept text they can't yet see | Certain if done naively | Medium (proof of assent) | Mitigated in the runbook (enforcement off during the gap) | Engineering, at cutover |
| 12 | Unqualified "never a resold list" (Nov P2-9) | Was live | Medium (FTC Act s.5) | **Fixed on branch** | - |
| 13 | False billing statement: "every lookup is quoted" | Would have shipped | High (chargebacks, UDAP) | **Fixed on branch** before any PR | - |
| 14 | Third-party UI component without its licence notice | Was in repo | Low | **Fixed on branch** | - |
| 15 | WCAG 2.2 AA failures on public and auth pages | Was live | Medium (ADA demand letters) | 3 **fixed on branch**. Not fully covered: about 75 contrast items over images and canvas, no screen-reader pass, signed-in app out of scope | Engineering |
| 16 | Fake reviews or testimonials | Not present | - | Verified none: no testimonials, logos or invented stats; county counts are live data | - |
| 17 | Image copyright | Not present | - | Verified: own brand marks and screenshots, OFL fonts, no stock images | - |

The other November items (P0-4 source rights and CAPTCHA, P1-1 RCW 42.56.070(8), P1-2 DNC,
P1-3 TCPA acknowledgement, P1-10 sales tax, P1-11, P1-12, P2-x) were **not re-verified** in this
audit. Their status is as recorded in the November register.

## Decisions needed from the owner

1. Legal entity name, type and UBI, plus a mailing address for the Terms and Privacy.
2. In the Stripe billing portal: does cancelling end access immediately or at the period end? Is
   anything prorated? Is the renewal-reminder email on, and how many days ahead?
3. The refund rule, and the price-change notice period (for example 30 days).
4. Approval of the added sentence "a new price applies from your next billing period after the
   notice".
5. Whether EU/UK visitors are in scope. This decides whether the GA banner must become opt-in.
6. Whether legal@ is monitored. Otherwise the policy pages should point to privacy@.
7. Whether to email customers before the Terms bump. That is a customer communication and needs
   separate approval.

## Gates still open before any PR is merged

- **Codex review.** The project's mandatory second-model review could not run (Codex usage limit
  until 2026-12-19). An independent Claude reviewer stood in. It found 3 High issues: 2 are fixed,
  and the third is handled by the CI guard plus draft/do-not-merge status. Codex must still review.
- **CI is intentionally red** on this branch (the pinned-hash test) until the Terms cutover.
- **The Terms cutover** follows `TERMS-CUTOVER.md`. The backend merges first, with
  `LEGAL_REACCEPT_ENFORCED` off during the gap.
