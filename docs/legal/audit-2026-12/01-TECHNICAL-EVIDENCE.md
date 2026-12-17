# Audit 2026-12: technical evidence

Companion to `00-EXECUTIVE-REPORT.md`.

- Fact re-check: `P1-FINDINGS.md`.
- Terms version cutover: `TERMS-CUTOVER.md`.

## Branches and commits (local, unpushed)

Frontend `bridgeleads-web`, branch `audit/bridgeleads-legal-compliance`, base `origin/master`
`cc6f1c7`:

| Commit | What |
|---|---|
| `61ff8cd` | /cookies, /refund-policy and /cancellation-policy; footer links; banner link |
| `39c9952` | Terms section 3 rewrite |
| `c31318f` | "Never a resold list" qualified (FAQ, about meta); LightPillar licence |
| `7d7bd69` | Accessibility: cookie notice focus (2.4.11), auth text contrast (1.4.3), table scroll region (2.1.1) |
| `36db038` | Review fixes: route classification, automatic-lookup billing, 7-day payment grace, cookie names and storage |
| `369ff16` | Proof.tsx claim; pinned-hash and placeholder CI guard |

Backend `web-scrapper-automation`, same branch name, base `origin/main` `34d7d0c4`: docs only
(`1ac3f5f9`, `bfcdaffe`, and this report's commit).

## How each claim was verified

### Cookies
- **Auth.js names in production:** `curl -D - https://bridgeleads.io/api/auth/session` returned
  `__Host-authjs.csrf-token` and `__Secure-authjs.callback-url`, both `HttpOnly; Secure;
  SameSite=Lax`, with no expiry (session cookies). Values were redacted.
- **Session token:** `lib/auth.ts` JWT strategy, `maxAge` 7 days, rolling.
- **Sidebar cookie:** `components/shell/SidebarProvider.tsx` sets `bl_sidebar_collapsed`,
  max-age 31536000.
- **GA:**
  - `G-CGXBSL5TJN` loads only on `ANALYTICS_PATHS` (`lib/analytics-url.ts:14`), and not under
    GPC/DNT (`site-analytics.tsx`).
  - In a live first-visit scan of `/` (no GPC sent), `_ga` and `_ga_CGXBSL5TJN` were set before any
    click.
  - Only the googletagmanager.com and google-analytics.com third-party hosts were contacted.
- **Browser storage:** grep of `localStorage`/`sessionStorage` across `app`, `lib` and `components`.
  Each key is listed on /cookies section 3.

### Billing behaviour
- **Trial:** `constants.TRIAL_PERIOD_DAYS = 7`. Card-free, stamped at registration. The hourly
  `_expire_trials_impl` moves the account to Starter and charges nothing.
- **Cancel:** the Stripe portal from BillingTab "Manage subscription". The portal config has
  `subscription_update` disabled. **Cancel timing and proration are not visible in code (owner).**
- **Deleted subscription:** goes to Starter (`billing.py` webhook).
- **Failed payment:** served for `BILLING_PAST_DUE_GRACE_DAYS = 7` (`billing_entitlement.py:121`),
  then frozen.
- **Automatic lookups:** `skip_trace_enabled` add-on, Pro+, metered per lookup
  (`constants.SKIP_TRACE_ADDON_PLANS`; `routes/scrapers.py`, `batches.py`). It can be switched off
  on an existing search (scraper edit page; the update schema accepts the field).
- **No renewal reminder from our code:** no `invoice.upcoming` handler.
- **Downgrade:** no proration (`proration_behavior` "none").

### Accessibility
- **Scanner:** axe-core 4.14.1 (npm, Deque), served temporarily from `public/` (not committed),
  rules `wcag2a`, `wcag2aa`, `wcag21a`, `wcag21aa` and `wcag22aa`.
- **Pages:** `/`, `/pricing`, `/coverage`, `/about`, `/guides`, `/compare/propstream`, `/privacy`,
  `/terms`, `/cookies`, `/refund-policy`, `/cancellation-policy`, `/register`, `/login`.
- **Widths:** 1024 px, plus 320 px for `/` and `/cookies`.
- **Result after fixes:** no violations.
- **Auth contrast:** axe's reported ratio was a false background (light body under a dark WebGL
  layer). The real ratio was estimated from a screenshot at about 4.4:1 before and about 6.2:1
  after. This is an estimate: the background animates.
- **2.4.11 Focus Not Obscured:** every `main` link and button was focused in order, and controls
  fully covered by the notice were counted.
  - Before: 1 at 1024 px, 8 at 320 px.
  - After: 0 of 33 at both widths.
  - The padding clears on dismiss.
- **Keyboard:** the skip link is the first Tab stop, focus outlines are visible, and the cookie
  notice button can be reached.

### Third-party code
- `components/LightPillar.jsx` was diffed against React Bits commit `1eeb6f1`
  (`src/content/Backgrounds/LightPillar/LightPillar.jsx`). The only difference is our async shader
  compile. The CSS is identical.
- The licence is MIT + Commons Clause (2026, David Haz).
- `gh repo view` shows the FE repo is PRIVATE, so the component source is not redistributed.

### Business identity
- WA CCFS business search for "BridgeLeads" and "Bridge Leads" returned 0.
- A positive control, "Costco Wholesale", also returned 0, so the search is inconclusive from
  automation.
- No residential address was looked up or recorded.

## Checks run on the final frontend branch

| Check | Result |
|---|---|
| `npx tsc --noEmit` | pass |
| `npx eslint . --quiet` | pass |
| `npm run build` | pass (at 7d7bd69; later commits are text and test changes, and tsc/eslint ran on them) |
| `npm run test:unit` | 267 pass, **1 intended fail**: "terms/page.tsx changed but its version (2026-10-01) did not". Positive control: the guard passes 7/7 with master's Terms restored. |
| Rendered routes | /cookies, /refund-policy and /cancellation-policy return 200 on a local production build. No horizontal scroll at 320 px. |

## Reviews

| Review | Result |
|---|---|
| Codex consult before work (P0) | Done. Advice adopted: unversioned sub-pages, version-bump sequencing, keep P1-5/P1-8/P0-3 open |
| Codex adversarial review (P6) | **Did not run**: Codex usage limit until 2026-12-19. **Gate still open.** |
| Independent Claude reviewer (stand-in) | NO-GO, 3 High, 7 Medium, 2 Low. All High addressed: 2 fixed, 1 handled by the CI guard and draft status. Mediums fixed or added to the owner/counsel list. |

## Not covered

- The signed-in application: neither the accessibility audit nor the cookie inventory beyond
  storage keys.
- Screen-reader testing; manual contrast checks of text over images on marketing pages.
- Dark mode on marketing pages (they are light-only by design).
- Live Stripe prices, portal settings, receipts and reminder settings (dashboard; the owner has
  access).
- November items not listed in the executive matrix.
