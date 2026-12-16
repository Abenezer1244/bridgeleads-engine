# BridgeLeads legal-compliance audit, 2026-12 (delta on the 2026-11 audit)

Branch `audit/bridgeleads-legal-compliance`, in two worktrees:
- BE `C:/Users/micha/bl-wt/legal-be` (from main 34d7d0c4)
- FE `C:/Users/micha/bl-wt/legal-fe` (from master cc6f1c7)

Nothing gets pushed, merged, deployed or changed on live billing without the owner's OK.

## Starting point (verified 2026-12-15)

The 2026-11 audit already covers most of the 31 sections. Evidence is in `docs/legal/audit-2026-11/01..08` and
memory `compliance-audit-2026-11`. Already live:
- Privacy request intake (behind a flag) and the suppression/erasure pipeline (P1-P8)
- Versioned legal acceptance with re-acceptance
- CAN-SPAM unsubscribe
- Checkout renewal disclosure
- GA blocked when the browser sends GPC or DNT
- A truthful cookie notice
- DNC notices
- Email routing for the `@bridgeleads.io` legal addresses

So this run does **not** redo that work. It closes the gaps below and re-checks for drift since 2026-11.

Live gaps, measured on bridgeleads.io:
- G1: `/cookies`, `/refund-policy` and `/cancellation-policy` return 404.
- G2: Terms section 3 says only "non-refundable except where required by law". It has no renewal, cancellation or
  trial terms. This is the Terms half of P1-7 and is still open.
- G3: 1 placeholder is left on each policy: `[Legal entity name]` in Privacy and the dispute clause in Terms.
  Both need the owner or counsel, not me.
- G4: Possible drift since 2026-11. The landing page was rebuilt (#341-#359), there is a dashboard redesign, and new
  images and claims. Claims, images, accessibility and contrast need a fresh pass.
- G5: Cancellation goes through the Stripe Customer Portal. Its settings (cancel now vs at period end, proration)
  live in the Stripe dashboard and can't be seen from code, so the owner has to confirm them.

## Phases (each phase touches at most 5 files and needs owner approval before the next)

- [x] **P0 Codex consult** on this delta plan (read-only). Result folded into `docs/legal/audit-2026-12/P1-FINDINGS.md` §6.
- [x] **P2 done 2026-12-15 (local FE commit, not pushed).** Added `/cookies`, `/refund-policy` and
  `/cancellation-policy` as unversioned sub-pages; added the footer links and pointed the banner link at
  `/cookies`.
  - Owner gaps are marked with `<Fill>`.
  - The three pages are deliberately left out of the GA path allowlist.
  - They are not in the sitemap until the owner gaps are closed.
- [x] **P6 done 2026-12-16 (local commits, not pushed). Codex was unavailable (usage limit until
  2026-12-19), so the Codex review gate is STILL OPEN.** An independent Claude subagent reviewed the
  diffs instead: NO-GO, 3 High.
  - Fixed: the 3 new routes were missing from `route-access.ts` (CI test red).
  - Fixed: Terms and Refund wrongly said every lookup is quoted; the per-search add-on bills
    automatically.
  - Fixed: production cookie prefixes (`__Secure-`/`__Host-`, verified live with curl).
  - Fixed: the 7-day failed-payment grace.
  - Fixed: /cookies storage list and lifetimes.
  - Runbook gains the `LEGAL_REACCEPT_ENFORCED` off/on steps around the cutover, a fuller rollback,
    and counsel items (purchase confirmation, termination vs refund, legal@ inbox, proration).
  - Still open, next phase: `Proof.tsx:29,36` "not from a list broker" claim; a CI guard that fails
    on `<Fill` in `/terms` and `/privacy` (High 3: merging as-is would publish placeholders and a
    material change with no version bump, so any PR stays draft and do-not-merge).
- [x] **P5 done 2026-12-15 (local FE commit 7d7bd69, not pushed).**
  - Method: axe-core 4.14.1 on 13 pages (WCAG 2.0-2.2 A/AA), run from a scratchpad copy that was not
    committed.
  - Fixed: the cookie notice hid focused controls (2.4.11); low-contrast muted text over the pillar
    on the auth pages (1.4.3, about 4.4:1 by visual estimate); the /cookies table could not be
    scrolled by keyboard (2.1.1).
  - Not covered: the "incomplete" contrast items over images and the canvas on marketing pages were
    not hand-verified; no screen reader pass; the signed-in app was out of scope.
- [x] **P4 done 2026-12-15 (local FE commit, not pushed).**
  - "Never a resold list" is qualified with the skip-trace source in the FAQ (2 answers) and the
    about page's meta description.
  - LightPillar is confirmed by diff as React Bits commit 1eeb6f1 (MIT + Commons Clause). Notice
    headers are added and the full licence is in `components/LightPillar.LICENSE.md`.
  - The FE repo is private, so the source is not redistributed.
- [x] **P3 done 2026-12-15 (local FE commit, not pushed).** Terms section 3 now covers plans, the
  free trial, automatic renewal, cancellation, refunds and price changes, with owner gaps marked
  `<Fill>`.
  - The version bump is deliberately NOT prepared: the new version must equal the publish date.
  - Ordering, the customer-visible re-acceptance block and rollback are in
    `docs/legal/audit-2026-12/TERMS-CUTOVER.md`.
  - The BE must merge first, because FE CI pins types to backend main.
- [x] **P1 Re-verify facts**, no code changes. Includes trials, refund handling, portal behaviour (owner), current
  claims and testimonials on the landing, about and pricing pages, an image inventory and licences, a business
  registration lookup on WA CCFS (public record; never publish a residential address), and a live
  cookie/storage/network scan with Playwright.
- [ ] **P2 Legal pages (FE, at most 5 files):**
  - `app/(marketing)/cookies/page.tsx`
  - `refund-policy/page.tsx`
  - `cancellation-policy/page.tsx`
  - a Footer link
  - a banner link to `/cookies`

  These use the existing `LegalShell` and are drafted only from verified behaviour. Anything unresolved is
  marked "pending owner/counsel".
- [ ] **P3 Terms section 3 renewal/cancellation/refund wording** (draft, counsel approves). If the text changes
  materially, decide whether to bump the legal version, since re-acceptance is enforced in prod.
- [ ] **P4 Claims and images fixes** from the P1 findings. Remove or qualify unsupported claims; replace any
  unlicensed asset.
- [ ] **P5 Accessibility and contrast pass** on the public pages and the critical flows (signup, billing,
  cancellation): axe plus manual keyboard testing at 320-1920 px, light and dark.
- [ ] **P6 Codex adversarial review**, then a regression pass (eslint, tsc, build, FE tests, link check).
- [ ] **P7 Report:** an updated risk matrix in `docs/legal/audit-2026-12/`, and a BUILD_JOURNAL entry.

## Gates (unlazy)

- G1 met when each of the 3 routes returns 200 on the local build and is linked from the footer.
- G2 met when the Terms text names renewal, how to cancel and the refund rule, matching portal behaviour the owner
  has confirmed.
- G4 met when every claim and image on the public pages has a verdict in the report. "Unverified" is allowed;
  "missing" is not.
- Every phase: `npx tsc --noEmit`, `npx eslint . --quiet` and `npm run build` pass in legal-fe.

## Needs owner (not guessable)

1. Legal entity name and UBI (or OK for me to look them up on WA CCFS).
2. Stripe portal settings: does cancelling take effect immediately or at the end of the period, and is there any
   proration or refund?
3. The refund policy itself: keep "non-refundable except where required by law", or something else.
4. Whether trials are offered today, and on what terms.
5. Counsel: the dispute/venue clause and the earlier open counsel questions (01-... section C).

## Review
(filled at the end)
