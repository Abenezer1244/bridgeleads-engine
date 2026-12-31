# P1 fact re-check, 2026-12-15 (delta on the 2026-11 audit)

Scope:
- Code: BE main 34d7d0c4, FE master cc6f1c7.
- Live: bridgeleads.io in a Chromium-based browser that sent no GPC or DNT signal.

This is engineering evidence, not legal advice. Nothing here says BridgeLeads is legally compliant.

Status keys:
- **V** verified (code or live)
- **U** unverified, needs owner
- **C** needs counsel

## 1. Billing, trial, cancellation, refunds

| Fact | Status | Evidence |
|---|---|---|
| Trial: 7 days of Pro, no card, 1,000 records and 25 lookup credits | V | `constants.py:184` (`TRIAL_PERIOD_DAYS = 7`); `registration.py:191`; FAQ in `data.ts:236` |
| Trial end: an hourly job drops the account to Starter. Nothing is charged automatically | V | `scheduler_helpers/billing.py:447-489`; FAQ in `data.ts:236` agrees |
| Cancellation is through the Stripe Customer Portal from Settings > Billing | V | `billing.py:1998`; FAQ in `data.ts:229` |
| Plan switching in the portal is turned off (`subscription_update` disabled, config bpc_1TGRdU...) | V (per code comment, verified against the account 2026-11) | `billing.py:1985-1991` |
| The portal's **cancel timing** (immediately or at period end) and proration | **U** | Dashboard setting, not visible in code. The code reads `cancel_at_period_end` (`billing.py:812,2649`) |
| Subscription deleted: the account drops to Starter | V | `billing.py:2020` |
| Checkout shows the renewal terms (Stripe `custom_text`) | V | `billing.py:1395` |
| **Annual renewal reminder**: not sent by our code (no `invoice.upcoming` handler) | V (gap) | grep for `invoice.upcoming` in `src/` finds nothing. Stripe's own "upcoming renewal" email setting is **U** |
| Refunds: none are automated. Terms section 3 says "non-refundable except where required by law" | V (current text), **U/C** (policy) | `terms/page.tsx:41`; refund/dispute access policy is owner item B1-5 |
| Terms has no renewal, trial or cancellation clauses (Terms half of P1-7) | V (gap) | `terms/page.tsx:37-43` |

## 2. Marketing claims and endorsements

| Claim / item | Verdict | Evidence |
|---|---|---|
| Testimonials, reviews, customer logos | **None present** (V) | `Proof.tsx:6` says "There are no customer testimonials yet". No logo assets in `public/` |
| County counts ("N Washington counties connected") | Verified: computed from the live connector API, not hard-coded | `Coverage.tsx:23-30`, `Proof.tsx:22-26`, `about/page.tsx:24-26` |
| Old "174,000+ leads" and "78% traced" stats | Already removed (comment in `data.ts:4-5`) | V |
| Dashboard showcase numbers | Labelled "Sample data. Your dashboard shows your own runs." | `DashboardShowcase.tsx:81-82,146` |
| Hero product screenshot | Our own product, with every owner field redacted; alt text describes it | `public/marketing/results-pierce-redacted.png`, `Hero.tsx:72-74` |
| "Not affiliated with any county government" | Present in the footer | `Footer.tsx:73` |
| PropStream comparison | Dated ("as of") with a Sources section. Using the trademark to name the competitor is a counsel note (low) | `compare/propstream/page.tsx:149,220` |
| **"Never a resold list"** (P2-9, still open) | **Misleading in 2 places**: phones and emails come from Tracerfy, a third-party provider. `about/page.tsx:63` is already qualified; `data.ts:224` ("Where does the data come from?") and `data.ts:233` ("How fresh is the data?") are not. `Proof.tsx:29` is about the record runs and reads accurately | P4 fix: qualify the wording (owner copy OK) |
| Pricing: "save 20%", "Daily" freshness, county caps per plan | Matches the 402 cap enforcement. Live Stripe amounts are **U** | `data.ts:267-270`, `PlanCardsGrid.tsx:7` |

## 3. Images, fonts, third-party code

| Asset | Source | Licence | Status |
|---|---|---|---|
| `public/logo.png`, `app/icon.svg`, `app/apple-icon.png` | In-house brand mark (#300, 2026-10-31) | Own work | V (owner confirms authorship) |
| `public/marketing/results-pierce-redacted.png` | Screenshot of our own app, owner data redacted | Own work. Underlying public-record fields are blurred | V |
| `components/pillar-still.jpg` (OG and landing fallback) | Still render of `LightPillar.jsx` | Follows LightPillar | see next row |
| `components/LightPillar.jsx` + `.css` | **Likely React Bits "Light Pillar"**: its default colours `#5227FF`/`#FF9FFC` match that library. Not yet confirmed | React Bits is MIT + Commons Clause, which allows use in a product. MIT requires keeping its notice; the file has none | **U**. P4: confirm the source and add the notice |
| Fonts: Newsreader, Hanken Grotesk, IBM Plex Mono | Google Fonts through `next/font`, self-hosted (no request to Google) | SIL OFL 1.1 | V |
| Other assets | None. No stock photos, video, customer logos or AI imagery found in the repo | - | V |

`alt` attributes: every `<img>`/`<Image>` has one. The two decorative ones (avatar crop, OG background) are `alt=""`.

## 4. Cookies, storage, network (live, first visit, no interaction, no GPC/DNT)

| Item | Provider | First/third party | Set before any click | Notes |
|---|---|---|---|---|
| `_ga`, `_ga_CGXBSL5TJN` | Google Analytics 4 | Third party (first-party cookie set by gtag.js) | **Yes** | Owner-chosen model: loads unless the browser sends GPC or DNT (`site-analytics.tsx:60-64`). `npa` is present; no `uid`; payload carries page URL and title only |
| Vercel Web Analytics and Speed Insights | Vercel | First-party proxy paths (`/…/script.js`) | n/a (no cookies) | Disclosed in Privacy section 2 |
| `bl_cookie_ack` (localStorage) | BridgeLeads | First | Only after "Got it" | Banner acknowledgement |
| Session cookie | BridgeLeads | First | After sign-in only | `lib/session-cookie.ts` |
| Third-party hosts contacted | `www.googletagmanager.com`, `www.google-analytics.com` only | - | - | No iframes, embeds, chat widgets, pixels or external fonts |
| `/register` | GA does **not** load. Fields: email plus an **unticked** Terms/Privacy checkbox | - | - | Data-minimal signup; name and password are collected at verify-email |

The cookie banner text is accurate. It is a notice, not a consent tool, which matches the owner's GPC model. Opt-in consent is needed only if EU/UK visitors are in scope (owner B1-9 **U**; also CA CIPA exposure **C**). So P1-8 stays **open** on that decision (Codex).

## 5. Business identity

- Searched WA CCFS (ccfs.sos.wa.gov) for "BridgeLeads" and "Bridge Leads": 0 results. **But** the positive control
  ("Costco Wholesale") also returned 0, so the search doesn't work from this browser. **The result is
  inconclusive, not evidence of non-registration.**
- The owner must supply the legal entity name, entity type, UBI and status (or a DBA/trade name), and whether
  "BridgeLeads" is a registered trade name. A residential address is never published.
- Gas Safe and trade registrations: **not applicable**. BridgeLeads advertises no gas, electrical, plumbing or
  construction services (checked: no such services in marketing copy). No licence numbers are to be added.

## 6. Codex P0 consult (gpt-5.6-luna, read-only) and how it was reconciled

1. Renewal, cancellation and refund wording in the Terms is material, so **bump the `terms` version** in BE
   (`constants.py:538-548`, enforced by `legal_acceptance.py:68-90`) and FE (`legal-versions.ts`) in a
   controlled cutover. **Adopted.** Order: owner and counsel approve the text, the FE deploys, then the BE bump
   deploys immediately after.
2. `/refund-policy` and `/cancellation-policy` should be informational sub-pages of the Terms, **not separately
   versioned**, with the Terms as the controlling document. **Adopted.** `/cookies` follows the same pattern
   under Privacy.
3. Verify the portal timing, proration, reminders and live Stripe amounts first. **Adopted** as owner items.
4. P1-8 (consent scope), P1-5 (postal address for promotional email) and P0-3 (placeholders) are **still
   open**. **Adopted**; the plan's "already live" list is corrected.

## Correction: placeholders still live (P0-3)

My first live grep matched only capitalised brackets, so it under-counted. The FE master source has:
- Privacy: `[Legal entity name]`.
- Terms: `[legal entity name]` ×3 (sections 10, 11, 14), `[state / country]` (section 13), the dispute/venue
  clause (section 13) and `[mailing address]` (section 14).

All of them need owner facts or counsel.

## Owner questions (each blocks only the item named)

1. Legal entity name, type and UBI (or a trade name). Blocks the Privacy placeholder and the footer business
   details.
2. Stripe portal: does cancelling stop access immediately or at the end of the period, and is anything
   prorated or refunded? Is Stripe's "upcoming renewal" reminder email turned on? Blocks the
   `/cancellation-policy` and Terms renewal wording.
3. Refund policy: keep "non-refundable except where required by law" or change it. Blocks `/refund-policy`.
4. Will EU/UK visitors be in scope (B1-9)? This decides whether the GA banner needs to become opt-in consent.
5. Is `COMPANY_POSTAL_ADDRESS` set on the api and worker? Promotional email stays held until it is (P1-5).
6. OK to qualify "never a resold list" in the 2 FAQ answers as "records straight from county systems; owner
   contacts from a licensed skip-trace provider".
