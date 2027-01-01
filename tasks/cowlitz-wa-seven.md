# Cowlitz County, WA — seven record types (branch `feat/cowlitz-wa-seven-record-types`)

Worktree `C:\Users\micha\bl-wt\cowlitz-7`, started from origin/main c8fcfecb; origin/main (head 163) merged
in at a0222a63, Cowlitz migrations renumbered 164-166. Discovery 2026-11-15: read-only
production SQL, public county pages, bounded read-only recorder searches (6 searches, paced), no logins,
nothing bought, no Tracerfy, nothing written to production.

## Baseline (production, read-only, 2026-11-15; period = all time, 2026-09-10 to 2026-10-12)

Connector `edfee01c`: Laserfiche WebLink `cowlitzinfo.net/WLAudPublic`, template mode, [probate,
pre_foreclosure], active, healthy, `assessor_url` NULL. Only 3 jobs ever ran.

| type | jobs | done | failed | records_found NULL | found | saved/billed | already delivered | no party | no parcel | no property addr | no mailing |
|---|---|---|---|---|---|---|---|---|---|---|---|
| probate | 2 | 2 | 0 | 1 (2026-09-10, predates column) | 52 | 30 | 17 | 0/76 | 0/76 | 26/76 | 24/76 |
| pre_foreclosure | 1 | 1 | 0 | 0 | 12 | 4 | 0 | 0/12 | 0/12 | 8/12 | 8/12 |

Probate rows carry Death Certificate, Death Certificate to Perfect Death Deed, Transfer on Death Deed,
Affidavit Lack of Probate (death certificates are mis-filed under probate).

## Defects found (verified)

1. **Short parcels never enriched (root cause of every missing address).** `county_gis.py` skips any
   parcel shorter than 6 chars (lines 853, 1414, 1524). Cowlitz parcels are often 5 chars ("03110",
   "21044"); the county's own GIS layer has situs + mailing for all of them (checked 8/8). Unique leads:
   short parcel 27/27 no address; 6+ chars 1/35 no address (that one is a rural no-situs parcel).
2. **Silent partial capture.** Live 10/15-11/14/2026: portal reported 1,428 results, template captured
   1,068 (75%) and returned them as complete. The virtual-scroll loop stops after 8 empty scrolls or a
   bottom sweep and only logs. AFNs are sequential (span 1,425 ≈ 1,428), so completeness is provable.
3. **`_extract_page` swallows every exception** and returns [] (reads as zero rows).
4. **Multi-parcel documents**: the parcel cell can stack several parcels (NTS 3799745: 61896 + 6190401);
   we keep one. Must keep all and never auto-pick.
5. Death certificates live in the probate keyword map; no separate `death_certificate` type.
6. **The results grid shows only the FIRST value of multi-valued fields.** NTS 3799745's entry
   properties list 4 grantees (APLET TIFFANY, FIDELITY NATIONAL TITLE, GUILD MORTGAGE, MERS) and 2
   parcels (61896, 6190401); the grid shows one of each. An NTS whose first grantee is a lender/title
   company hides the borrower and is dropped (5 of 12 NTS in 10/15-11/14 have a company first grantee).
   Fix: read the full metadata pane (row click) for documents of the active type only.
7. Capture is complete on small windows (single days: 97/97, 74/74) and short only on large ones
   (30 days: 1,068/1,428), so split windows until each one is provably complete.

## Source feasibility (live 30-day window 10/15-11/14/2026 unless noted)

| Type | Source | Volume | Status | Why |
|---|---|---|---|---|
| probate | Recorder: Affidavit Lack of Probate, TOD deed (living-owner gate) | 10 + 19 / 30 d | Fix + keep | Court probate needs paid Odyssey (see divorce) |
| pre_foreclosure | Recorder: Notice Of Trustees Sale, Lis Pendens | 12 + 1 / 30 d | Fix + keep | Discontinuance already dropped as cancellation |
| death_certificate | Recorder: Death Certificate (+ "to Perfect Death Deed") | 2 / 30 d | Build (map split) | Recorded public instrument, not a vital record. HHS closed certificates to the public Jan 2021 |
| trustee_sale | Recorder NTS document image + existing OCR (`nts_recorder_ocr.py`, Chelan) ; Discont Of Trustees Sale cancels | 12 NTS + 3 discont / 30 d | Build, pending image-access check | Sale date/amount only in the document. Viewer offers 3 pages; plain-text view returned no text, so OCR route |
| tax_delinquent | Treasurer 2026 Certificate of Delinquency (13 parcels, 2023-or-earlier taxes, judgment 10/2/2026, auction 12/7/2026 PublicSurplus) | 13 / year | Owner decision | GIS TAX_STATUS blank on all 57,987 parcels. Per-parcel property app carries an RCW 42.56.070(9) commercial-list acknowledgement |
| divorce | Superior Court via Odyssey Portal (clerk-issued paid subscription + agreement), JIS-Link (paid, display-only) ; recorder: 0 dissolution docs in 30 d | n/a | Blocked by source access | GR 31 bulk / commercial solicitation limits; nothing bought |
| code_violation | County Nuisance Abatement (complaint form only); Accela portal has no enforcement module; Longview, Kelso, Kalama: complaint intake only; Castle Rock, Woodland: none found | n/a | Blocked by source access | No public case-level index anywhere |

## Owner decisions 2026-11-15
Run Phases 1-3 in a row (Codex review per phase). Build tax_delinquent from the 13-parcel list.

## Codex pre-build consult (2026-11-15, read-only) — reconciled, all adopted
- Completeness gate = distinct RAW portal rows == "N Results", counted before type/party/parcel
  filtering; parse comma totals; AFN span is supporting evidence only. Split windows until complete;
  a one-day window still short raises. Return [] only for a verified zero or a complete capture.
- Short parcels: county-query minimum length (default 6, Cowlitz 5) at the county query only; the
  statewide guards stay at 6.
- Multi-parcel docs: `parcel_id=None`, `recording_apn_lookup="ambiguous"`, `apn_candidates=[...]`
  (AcclaimWeb pattern), retained but never delivered or billed; no concatenation.
- death_certificate: reuse `orient_probate_party`; migration like `157_chelan_death_certificate.py`.
  Appending a type to the ACTIVE recorder row makes it live at deploy; deploy stays owner-gated.
- trustee_sale: generalize Chelan's OCR staging (APN extraction + Chelan-only review guard);
  discontinuance must durably cancel earlier NTS, incl. ones outside the window.
- tax_delinquent: an annual certificate does not prove continuing delinquency; need fresh
  redemption evidence and expire auction claims after 12/7/2026.

## Plan (phases, <=5 files each, approval between phases)

- [x] **Codex pre-build consult** on this plan (before any code); reconciled above.
- [x] **Phase 1 — done 2026-11-15 (Codex r4 GO; live 1,428/1,428 both types).** Built: per-day searches
  with exact count check (bisecting was slow: 8-day windows still short, 339/399); DocView
  properties parsed from `#metadataTable` (BeautifulSoup), stable-read + AFN + grid-row
  cross-check, else raise; NTS borrower from grantees; primary person + same-surname
  co-parties only (others to heirs: live NTS listed 6 person-like grantees, an LP listed HUD);
  multi-parcel -> ambiguous; `gis_min_parcel_len()` used by every generic GIS gate
  (enrich.py x3, mailing recovery), King/Pierce gates untouched. Live 10/15-11/14 (pre-final
  code): 1,428/1,428 raw rows; 12 pre_foreclosure leads (11 NTS + 1 LP) vs the 7 the grid
  allowed; 3 ambiguous. Codex r1 NO-GO (worker 6-char gate, DocView completeness, tests):
  all fixed. Tests: 33 template + 3 worker-level; negative controls fail on old code.
  Open item for owner: owner-on-title display (`assessor_current_owner`) from the GIS deed
  holder is King-only today; Cowlitz mailing depends on COUNTY_GIS_RESTRICTED_MAILING_ENABLED.
  Original scope (`templates/laserfiche_weblink.py`,
  `enrichment/county_gis.py`, tests): capture every row (root-cause the 75% capture; split the window
  if needed) and prove it per window (count == total, AFN coverage), else raise; `_extract_page`
  errors raise; keep all parcels of a multi-parcel doc, no auto-pick; per-county minimum parcel length
  (Cowlitz 5). Offline fixtures from saved live HTML. Live re-proof on one bounded window.
- [x] **Phase 2 — done 2026-11-15 (Codex GO; one Low added as scrape-level tests).** Map split
  (probate no longer carries certificates), death_certificate routed through orient_probate_party,
  shared agency regexes accept the recorder's "DEPARMENT" (1 prod Cowlitz probate lead named the
  agency as decedent), migration 162 verified up / re-run / down / up on the local DB. Billing
  identity is record-type-free (tasks.py:1251/1477), so reclassifying never re-bills. Live
  10/15-11/14: 1,428/1,428 rows, 4 certificates -> 3 leads (2 found, 1 ambiguous with 6 parcels;
  1 with no parcel dropped). Original scope:
  **Phase 2 — death_certificate** (template map split, doc scope/registry, migration adding the type
  to connector `edfee01c`): decedent = grantee when the State is grantor; parcel required.
- [x] **Phase 3 — trustee_sale (auction leads), done.** 3a `10c27137`: the OCR child reads Laserfiche's
  CCITT Group 4 "Print (as PDF)" (bytes wrapped as TIFF, never decoded in Python; PDF-token drawing
  grammar after a Codex High). 3b `6d1d6304`: Chelan's recorded-NTS review pipeline made per county;
  Cowlitz discovery (NTTRUS / DISTRS from entry properties), fetch_pdf (browser download cancelled,
  URL re-read through safe_download_to_file, same-origin), crawl staging each notice inside one budget,
  reach-back + fail-loud gap; shared fix: deferred retries count as unread (Chelan too). 3c `d840718f`:
  reader, NTS_MATCH_COUNTIES, beat 09:00 UTC, connector INACTIVE (now migration 165). Live 11/03-11/13:
  13 recordings, 9 PDFs OCR'd; OCR unaided read the amount 9/9, the sale date 4/9 (operator confirms
  every field against the image). 2 of 9 notices have no parcel in the index: not approvable.
  Codex: 3a r3 GO, 3b r3 GO, 3c GO.
- [x] **Phase 4 — tax_delinquent, done** `60dc1370` + `8bce696e`: the Treasurer's live listing (13
  certified, 7 listed, updated 11/5) reconciled with Count and title-report links; holder must equal
  the Assessor's DEED_HOLDER_NAME (live 7/7); stale (>45 d), future-dated or other-cycle listings fail;
  past a (tentative) sale date the run fails ("outcome not published"); amount = minimum bid with its
  basis; bill_year None (validator exception for this source only); status "tax_foreclosure_sale_tentative".
  Connector INACTIVE (migration 166). Codex r1 NO-GO, r2 GO for merge inactive.
- [x] Codex: pre-build consult; per phase (every record type, incl. blocker evidence); final
  adversarial review r1 NO-GO (stale base; migration collision), after merging main r2 **GO for merge
  and deploy with 165/166 inactive**.
- [x] Full suite on the Phase 1-3a head: 8,825 passed, 54 skipped (49 min). Merged head: see review.
- [ ] Playwright UI QA: not done (the new types are not deployed anywhere a UI can reach).
- [ ] Recovery (needs approval): re-enrich the 27 short-parcel leads already in production; fix the
  1 production Cowlitz probate lead whose party is the State agency.

## Readiness matrix (2026-11-15)

| Type | Source | Status | Remaining before customers |
|---|---|---|---|
| probate | Recorder (Affidavit Lack of Probate, TOD deed) | Implemented, live-verified, awaiting deploy | deploy; recovery of 19 short-parcel leads |
| pre_foreclosure | Recorder (NTS, Lis Pendens) | Implemented, live-verified, awaiting deploy | deploy; recovery of 8 short-parcel leads |
| death_certificate | Recorder (recorded Death Certificate) | Implemented, live-verified; migration 164 turns it on at deploy | deploy |
| trustee_sale | Recorder NTS images, OCR + operator review | Implemented, connector INACTIVE (165) | deploy, first crawl, operator reviews, then activate |
| tax_delinquent | Treasurer's live foreclosure listing | Implemented, connector INACTIVE (166) | show the minimum-bid basis in exports/UI, then activate before 12/7/2026 |
| divorce | Superior Court (Odyssey, paid + GR 31) | Blocked by source access / legal | none planned |
| code_violation | none: complaint intake only (county + 5 cities) | Blocked by source access | none planned |

## Review (2026-11-15)
- The two live scrapers were silently incomplete (75% of rows; grid hid co-grantees and extra
  parcels) and 5-character parcels never reached any GIS gate. All three are fixed at the root.
- Auction leads reuse Chelan's reviewed pipeline instead of a new one; the refactor kept Chelan's
  behaviour (its suites pass) except the stricter "deferred retries are unread" rule.
- Deploy prerequisites (Codex final): migrate to 166 and check the Cowlitz rows (recorder +
  death_certificate; 165/166 inactive); deploy worker + beat together and confirm Chromium,
  Tesseract (eng), Redis locking and recorder alerts in the image; watch the first Cowlitz crawl;
  before activating 165 review the first notices; before activating 166 expose the minimum-bid basis.
- Follow-ups: Chelan's pre-existing silent 60-day reach clamp; cross-type identity of recorder vs
  approved-notice leads for the same property (all counties); Cowlitz deed-holder mailing depends on
  COUNTY_GIS_RESTRICTED_MAILING_ENABLED (owner/counsel).

Nothing is pushed, merged, deployed, or enabled without owner approval. Connectors for new types are
seeded INACTIVE.
---

# Completion pass, 2026-12-31 (live: PR #764, 834c3bfb)

Sections 1 to 19 describe the state before the merge. Section 21 is the current state.

This section replaces the 2026-11-15 matrix and statuses above.

## Readiness matrix

| | probate | pre_foreclosure | death_certificate | trustee_sale | tax_delinquent | divorce | code_violation |
|---|---|---|---|---|---|---|---|
| Source | Recorder index | Recorder index | Recorder index | Recorder NTS images | Treasurer foreclosure listing PDF | Superior Court (Odyssey Portal) | none published |
| Agency | County Auditor | County Auditor | County Auditor | County Auditor | County Treasurer | County Clerk | county and 5 cities |
| URL | cowlitzinfo.net/WLAudPublic | same | same | same | co.cowlitz.wa.us foreclosure pages | courts.wa.gov Odyssey FAQ | see "Blocked types" |
| Access | public, no login | public | public | public | public | clerk registration, fees, GR 31 | complaint forms only |
| Freshness | daily | daily | daily | daily crawl + operator review | listing updated 12/08/2026 | n/a | n/a |
| Date coverage | one search per day, count checked | same | same | sales inside the run's window length | current cycle only | n/a | n/a |
| Existing or new | existing, fixed | existing, fixed | live since 11/16 | live since 11/16 | live since 12/31 | none | none |
| Fields | decedent or grantor, parcel, date, doc type | borrower, parcel, date | decedent, parcel, date | sale date, time, amount and basis, trustee, location | holder, minimum bid, sale date | n/a | n/a |
| Parcel | recorder index; several or none = held | same | several = held, none = dropped | index or image, county-confirmed | on the listing | n/a | n/a |
| Owner | Assessor deed holder (strict rule, off) | same | same | same, plus operator | Assessor, always on | n/a | n/a |
| Mailing | county GIS, licence switch | same | same | same | same | n/a | n/a |
| Local live run (found / new billed / re-run billed) | 11 / 2 / 0 | 10 / 6 / not re-run | 4 / 4 / 0 (batch repeat) | 3 / 3 / 0 | 2 / 2 / 0 | n/a | n/a |
| Failure handling | short, empty-looking or sign-in page fails the run | same | same | stale crawl fails the run | stale or passed sale fails the run | not offered | not offered |
| Codex review | PASS | PASS, 1 Medium fixed | PASS | PASS | PASS | PASS (block justified) | PASS (block justified) |
| Status | Implemented but awaiting validation | Implemented but awaiting validation | Implemented but awaiting validation | Implemented but awaiting validation | Implemented but awaiting validation | Blocked by legal/data restrictions | Blocked by source access |
| Blocker | push, deploy | push, deploy | push, deploy | push, deploy, notice details | push, deploy, activation | none planned | none planned |

"Awaiting validation" means proven on a local stack with live county data, not yet in production.

## 1. Production baseline (read-only, 2026-12-31, all time)

| type | runs | done | failed | verified zero | records_found NULL | found | billed | rows | no property address | no mailing | duplicates | owner checked |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| probate (9/10 to 10/12/2026) | 2 | 2 | 0 | 0 | 1/2 | 52 | 30 | 76 | 3/76 | 0/76 | 26/76 | 0/76 |
| pre_foreclosure (10/12/2026) | 1 | 1 | 0 | 0 | 0/1 | 12 | 4 | 12 | 0/12 | 0/12 | n/a | 0/12 |
| death_certificate, trustee_sale, tax_delinquent | 0 | 0 | 0 | 0 | n/a | n/a | 0 | 0 | n/a | n/a | n/a | n/a |

One user, no batches. Notices: 34 approved and live, 14 rejected, 7 discontinuances. Trustee and sale
location empty on 34/34; amount empty on 1/34. pre_foreclosure health: parser_failure since 12/30 17:24 UTC.

## 2. Probate fixes
Filings with no indexed parcel are now kept, held and counted (before: dropped silently). 12/01 to
12/30/2026: 12 of 37 probate-type filings have no parcel (5 of 13 affidavits, 7 of 24 death deeds). The
index gives only section, township and range. 0 of the 19 sections hold exactly one parcel (36 to 1,250),
so no exact recovery exists and none is attempted.

## 3. Pre-foreclosure fixes
- Cause of the 12/30 failure: the portal handles one session's requests one at a time, so a stuck request
  hangs the next page. Retries came a second apart in the same session. Now each document has its own
  session and a retry waits 10 s, then 20 s, in a new session. A real failure still fails.
- Live proof: 9 of 9 runs, 3 per type, portal 253 = captured 253. A later local run hit "results count never
  appeared", retried and finished.
- No parcel: lis pendens 2 of 3, NTS 5 of 17. A foreclosure deed no longer counts as active distress.
- A grid row with no recording number fails the run.

## 4. New adapters
None. Tax reader updated for the county's second-auction page.

## 5. Owner and parcel enrichment
`cowlitz_strict_v1`, behind `COWLITZ_STRICT_QUALIFICATION=false`: verified parcel, party equal to the
Assessor's deed holder, property address, mailing address. A mismatch goes to review, including a trust in
the person's name and most decedents. SQL and Python agree on the named cases and 600 random rows. Leads
billed before the rule do not change or bill again.

## 6. Trustee-sale matching and financial accuracy
- All 34 notice images read. The approved sale date appears in the image text on 34/34 (3799007 is written
  out in words) and the approved amount on 32/33. On
  3799890 OCR reads $467,298.78 through a watermark; the original note was $197,359.00, which fits the approved
  $167,298.78, not the OCR.
- 3799007: the borrower partly cured the default. The notice asks $5,384.54 to cure and states a total
  principal balance of $353,431.11. An operator should confirm it before it is entered.
- 15 of 34 source links are dead since the recorder re-indexed. Links now use the recording's name.
- The portal queues PDFs: 3799007 was served after 129 s and we stopped at 120. Now 300 s.
- A discontinuance and a later sale date both replace the older notice (tested).

Values for an operator to confirm and enter with `scripts/nts_review.py set-details`:

| Notice | Trustee | Sale location |
|---|---|---|
| 3798834 | QUALITY LOAN SERVICE CORPORATION | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3799007 | CRAIG M. MCREARY, P.S. | Hall of Justice, first floor lobby, 312 South First West, Kelso, WA |
| 3799147 | MTC FINANCIAL INC. DBA TRUSTEE CORPS | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3799189 | AZTEC FORECLOSURE CORPORATION OF WASHINGTON | Main entrance, Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3799207 | AFFINIA DEFAULT SERVICES, LLC | Entrance of the Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3799307 | MTC FINANCIAL INC. DBA TRUSTEE CORPS | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3799365 | MICHELLE R. GHIDOTTI, ESQ. (OCR reads GHIDOTT) | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3799644 | WESTERN PROGRESSIVE - WASHINGTON, INC. | Main entrance, Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3799661 | AFFINIA DEFAULT SERVICES, LLC | Entrance of the Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3799690 | AFFINIA DEFAULT SERVICES, LLC | Main entrance, Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3799744 | CLEAR RECON CORP | Entrance of the Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3799745 | QUALITY LOAN SERVICE CORPORATION | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3799844 | MTC FINANCIAL INC. DBA TRUSTEE CORPS | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3799872 | QUALITY LOAN SERVICE CORPORATION | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3799890 | NORTH STAR TRUSTEE, LLC | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3800150 | MTC FINANCIAL INC. DBA TRUSTEE CORPS | Entrance of the Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3800206 | MTC FINANCIAL INC. DBA TRUSTEE CORPS | Entrance of the Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3800630 | QUALITY LOAN SERVICE CORPORATION | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3800703 | QUALITY LOAN SERVICE CORPORATION | Entrance of the Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3800809 | QUALITY LOAN SERVICE CORPORATION | Entrance of the Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3800930 | NORTH STAR TRUSTEE, LLC | Main entrance, Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3800931 | NORTH STAR TRUSTEE, LLC | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3800933 | CLEAR RECON CORP | Main entrance, Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3800983 | WESTERN PROGRESSIVE - WASHINGTON, INC. | Main entrance, Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3801026 | QUALITY LOAN SERVICE CORPORATION | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3801170 | NORTH STAR TRUSTEE, LLC | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3801171 | QUALITY LOAN SERVICE CORPORATION | Main entrance, Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3801174 | MTC FINANCIAL INC. DBA TRUSTEE CORPS | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3801249 | CLEAR RECON CORP | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3801276 | NANCY K. CARY | Front of the Hall of Justice, 312 SW First Avenue, Kelso, WA |
| 3801346 | MTC FINANCIAL INC. DBA TRUSTEE CORPS | Entrance of the Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3801442 | WESTERN PROGRESSIVE - WASHINGTON, INC. | Main entrance, Cowlitz County Administration Building, 207 4th Avenue North, Kelso, WA 98626 |
| 3801489 | QUALITY LOAN SERVICE CORPORATION | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |
| 3801570 | PRIME RECON LLC | Lobby of the Cowlitz Superior Courthouse, 312 SW 1st Avenue, Kelso, WA 98626 |

## 7. Tax status correctness
The 2026 sale is not over: a second auction is set for January 11, 2027 with 2 parcels. The connector stays
off. The sale day ends at midnight Pacific (tested). To turn it on, all of these must be true:
1. This branch is deployed.
2. The county page shows a sale date that has not passed, and a listing under 45 days old (the current one
   goes stale after January 22, 2027).
3. A dry run reconciles the listing count, and every holder matches the Assessor.
4. Recommended first: show the tax sale date in the export. It is stored, but the shared column is King only.

## 8. Code-violation coverage, checked 2026-12-31
County https://www.co.cowlitz.wa.us/2975/Nuisance-Abatement: request form only. Accela
https://aca-prod.accela.com/COWLITZ/Default.aspx: no enforcement module. Longview
https://www.mylongview.com/172/Code-Compliance: information only. Kelso
https://www.kelso.gov/285/File-a-Complaint: complaint intake. Kalama
https://www.cityofkalama.com/page/code-enforcement/: report form. Castle Rock https://ci.castle-rock.wa.us/:
complaint PDF. Woodland https://www.ci.woodland.wa.us/: 403 bot challenge, not bypassed.

## 9. Court and vital-record limits
Divorce needs a clerk-issued Odyssey registration with fees, and GR 31 limits bulk and commercial use
(https://www.courts.wa.gov/subsite/sccms/docs/Odyssey_Portal_FAQ.pdf). 0 dissolution recordings among 1,315
in 30 days. Death certificates come only from the recorder's index; no medical data is read.

## 10. Single and batch compatibility (local stack, live county data)
Used records 21 = 2 tax + 2 probate + 6 + 4 pre-foreclosure + 4 death certificate + 3 auction. Re-runs of
tax, probate and auction billed 0. A batch of all 5 types: 8 leads in the CSV, 4 newly billed and 4 already
delivered; 1 held probate row left out. No finished job has an unknown count.

## 11. Automated tests
Full suite in 8 parts at e0ff2899: 11,724 passed, 1 failed.
`test_contact_lookup_confirm.py::test_a_rollback_that_fails_after_the_stamp_still_accepts_the_purchase`
checks captured logs, is not touched by this branch, and passes alone (75/75). After that, the PDF wait and
crawl reserve changed: recorder tests 50 and notice tests 70 pass. Ruff clean. No type checker is configured.

| Section 16 item | Test |
|---|---|
| positive extraction | test_extract_rows_reads_every_rendered_row_with_its_document_link |
| verified zero | test_a_verified_empty_window_is_zero_rows |
| source schema change | test_a_listing_without_its_header_fails, test_a_label_and_code_that_disagree_fail_discovery |
| source access failure | test_a_page_the_browser_never_loads_is_asked_again_then_fails |
| unexpected login page | test_a_login_page_in_place_of_the_portal_fails_the_run |
| broken pagination | test_a_day_read_short_fails_the_job, test_rows_the_portal_never_serves_fail_the_day |
| missing date range | test_custom_missing_dates_422, test_reversed_dates_fail_instead_of_reading_nothing |
| incorrect classification | test_only_active_distress_is_pre_foreclosure, test_death_certificates_are_their_own_type_not_probate |
| missing source identifier | test_a_row_without_a_recording_number_fails_the_run |
| invalid parcel | test_each_reason_and_its_state, test_the_parcel_must_be_one_the_recording_names |
| leading-zero parcel | test_a_single_short_parcel_keeps_its_leading_zero |
| multiple parcel candidates | test_several_parcels_are_held_ambiguous_never_picked |
| wrong county match | test_other_counties_and_types_are_never_under_it |
| historical vs current owner | test_how_the_deed_holder_is_judged |
| recording party mistaken for owner | test_nts_borrower_comes_from_the_grantees_not_the_trustee, test_an_agency_beside_the_defendant_never_joins_the_lead |
| missing mailing address | test_each_reason_and_its_state |
| PO Box mailing address | test_each_reason_and_its_state (qualified row) |
| LLC or trust ownership | test_how_the_deed_holder_is_judged |
| non-property document | test_scrape_keeps_one_parcel_holds_several_and_drops_none |
| restricted court record | test_a_restricted_record_is_never_kept (King; Cowlitz reads no court source) |
| stale tax balance | test_a_stale_listing_is_never_read_as_current |
| trustee-sale cancellation | test_a_discontinuance_naming_an_approved_notice_cancels_it |
| duplicate events | test_a_reindexed_notice_moves_to_its_new_id_and_is_not_staged_twice |
| idempotent retry | test_a_lead_billed_before_the_rule_is_unchanged_and_never_billed_again |
| batch aggregation | test_a_batch_delivers_the_complete_types_and_holds_the_incomplete_one (Asotin, shared code) |
| quota accounting | tests/test_quota_accounting.py |
| tenant isolation | tests/test_rls_isolation.py, test_batches_read.py |
| export | test_the_export_puts_the_bid_in_its_own_column_never_under_balance_owed |
| source provenance | test_approval_writes_a_cowlitz_notice_linked_to_the_recorders_viewer |
| failure alerts | test_a_silent_source_raises_a_durable_alert |

## 12. Browser QA (Playwright Chromium)
Setup, finished and failed runs, tax, probate, auction, re-run and batch pages at 320, 375, 390, 430, 768,
1024, 1440 and 1920 px, light and dark: 128 views, no sideways scroll or page error. One view logged a 429
from the test's own pace. The running screen, details, search and CSV were used at 1440 or 390 px; filter and
column menus were opened, not applied. Only the first setup step was walked.

## 13 and 14. Codex
Seven type reviews: all PASS. Final adversarial review: PASS, no Critical or High. Open Mediums: a tax parcel
whose bid cannot be read is held and counted only in the worker log; `set-details` does not rewrite leads
already created (0 exist).

## 15 and 16. Files and branch
23 files against main before this report. Worktree `C:/Users/micha/bl-wt/cowlitz-done`, stacked on
`fix/cowlitz-tax-postsale-listing`. No migration. Main has moved 2 commits (Columbia tax cap), no shared file.

## 17. Approvals needed
Push and PR, merge and deploy, production notice details, tax connector, strict switch.

## 18. Historical recovery
Enter the 34 notice details, which also repairs each link. No other backfill is recommended.

## 19. Remaining risks
- Sale location is stored with the lead but not shown in the app or CSV. Trustee is in the CSV.
- Auction runs look ahead by the length of the date window. At 90 days, 13 of the 34 live sales show.
- With the strict switch on, most probate leads will go to review, since a decedent is often not the
  current deed holder.
- The recorder is slow and sometimes stalls. Runs retry, then fail visibly.

## 20. Extra checks after the owner's approval (2026-12-31)

- **Strict rule on live county data (local stack, switch on):** 21 leads judged across the five types, 5 qualified,
  5 billed. The SQL and Python rules never disagreed. Re-runs billed nothing.
- **Why the switch stays off:** two held foreclosure borrowers look like the real owner: one name is misspelled in
  the index, the other lists its parts in a different order. Both are held as `owner_conflict`.
- **Pre-foreclosure:** 12/09 to 12/11 found 4 filings, and the second run billed 0.
- **Browser:** all four setup steps at 390 and 1440 px; the absentee filter, a column hide and the sort applied.
- **Tax dry run:** the county lists 2 parcels, 2 read, both holders match the Assessor. Sale January 11, 2027.
- **Merges with main:** Clark's and Columbia's strict rules touch the same files. The second merge had dropped
  Cowlitz from the step that holds a copy of a held lead. It is restored, with a test that fails without it.
  Codex passed both merges.
- **Tests:** full suite on the Clark merge: 11 failures, 9 of which pass alone. The 2 row-level-security ones needed
  a grant the extra local databases lacked and pass on the usual one. After the Columbia merge, 2,435 related
  tests pass.

## 21. Shipped (2026-12-31)

- **Merged and deployed:** PR #764, 834c3bfb. All four production services run it, with no older copy left running.
- **Notices:** trustee and sale location are on all 34 approved notices, and all 34 links go by recording name.
  The amount on 3799007 stays blank until the operator confirms it.
- **Tax connector:** on. The dry run on the merged code read both listed parcels and matched both holders to the
  Assessor. From January 12, 2027, the day after the sale, it refuses the old listing and fails visibly.
- **Still off:** the strict switch. No backfill was run and no records were bought.
