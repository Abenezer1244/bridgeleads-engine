# Counties that returned zero leads while leads existed

Branch `fix/silent-zero-counties` from main `2a42f4b0`. No migration. Nothing is pushed, merged or deployed.

## What is wrong (measured live, read-only, 2026-12-29)
| County | Cause |
|---|---|
| Whatcom | Card prints `APN# Assessor Parcel # <16 digits>`; the parser wants digits right after `APN#`, so every card is dropped. Labels gained `Trustee Sale - Residential/Commercial`, `Amended Trustee Sale`, and a trailing `References: ...`. |
| Skagit | A search with ONE result renders a 2-row table; the reader skips tables under 3 rows, so the run fails. Three dropdown types are never searched. |
| Grant | Labels `Not/trustee Sa`, `Am/not/foreclos`, `Amend Lis Pend` unknown. Index parcels `99-9999-999`, `99-9999`, `99-9999-99` unread (pre-foreclosure AND probate). |
| Island | Label `... Trustees Sale` unknown. Parcels (`A99999-999-9999` style) are on the detail page only, unread (pre-foreclosure AND probate). Trustee-sale notices have none there; the recorded document (free, public, text PDF) prints it. |
| Jefferson | Labels `Trustees Sale`, `Trustees Sale Commercial` unknown. |
| Whitman | Labels `Notice Tr. Sale`, `Notice/default` unknown. |
| Whitman, Jefferson, Island, Grant | A window with no filing at all (a weekend) prints `No results found`, which the reader took for a page that never loaded, so the whole run failed. |
| All | Releases spelled `Rel/lis Pendens`, `Part Rel/lis Pe`, `Rel Lis Pendens`, `Disc Tstee Sale`, `Notice Of Discon. Of Trustees Sale` pass the cancellation guard. |

## Lookup facts (statewide layer and PACS, measured)
- Grant statewide ids are 9 digits. Printed WITH a 3-digit suffix: 146 of 156 found. Printed short: the base names exactly one parcel for 97 of 105; for 8 it names several (000, 001, ...), so padding would be a guess.
- Island statewide ids keep their dashes (`A99999-999-9999`, `A9999-99-99999-9`); our lookup strips dashes, so it can never match. Island PACS finds the dashed spelling and finds nothing without dashes; our PACS code defers every lettered id.
- Whatcom (16 digits), Jefferson (9), Whitman (15) already match.

## Plan
- [x] 1. `doc_types.py`: one per-county EagleWeb label table (`_EAGLEWEB_COUNTY_TOKENS`) merged into `availability_for`; `eagleweb.py` reads its keywords from the same table, so the two cannot drift. Whatcom gains `TRUSTEE SALE`; Skagit tokens gain the amended dropdown labels. `normalize_doc_type` learns `trustees sale`.
- [x] 2. `preforeclosure.py`: one word-bounded pattern for the abbreviated releases.
- [x] 3. `whatcom_wa.py`: parcel pattern for both layouts, `References:` ends the label, and a page whose cards print a parcel number we cannot read raises instead of returning 0 (some unread: a warning on the run). A date window whose search errors fails the run; it was skipped.
- [x] 4. `skagit_recording.py`: 2-row table is a result; search the three extra types.
- [x] 5. `eagleweb.py`, Grant only: read the three spellings. Full ones become 9 digits. A short one is completed only when the statewide layer names exactly ONE parcel under it; several -> no parcel, with a run warning; layer unreachable -> the run fails as transient (a parcel that varies by run would change the billing key).
- [x] 6. `eagleweb.py`, Island only: read the lettered parcel off the detail page; a detail page that cannot be read after retries fails the run, for any record type, instead of losing the lead. A trustee-sale notice without one: read the recorded document, accept only when it names exactly ONE parcel; several or none -> not delivered.
- [x] 7. `county_gis.py`: Island formatter restores both dashed spellings (same mechanism as Kitsap). The single-parcel lookup was left alone: nothing calls it.
- [x] 8. `pacs_parcel.py` / `pacs.py`: Island ids become searchable (dashes kept in the query, key compared letter+digits). Scoped by site: other counties keep deferring lettered ids.
- [x] 9. Billing: a lead delivered earlier WITHOUT a parcel is keyed `NAME|DATE`; the same filing with a parcel hashes `parcel|address`, so a re-run would deliver and bill it again. Production has 6 such claims, all Island probate. In Grant and Island, a filing whose county recording number this user already received without a parcel (same county and record type, claim still held) keeps that claim's key, so it is marked already delivered. Matching on name and date was dropped: Codex showed it would hide a second, different filing (High). Never rewrites claims, never changes the frozen hash.
- [x] 9a. Grant prints some parcels only on the detail page: read it there when the index has none.
- [x] 9b. EagleWeb: `No results found` is an empty window, but only next to the portal's echo of the search.
- [x] 10. Tests that fail on the old code; live runs after; full suite; ruff; Codex; journal.

## Not in scope
Whatcom probate cards without a parcel (stay dropped), commercial borrowers (no person party), multi-parcel filings (first parcel, as today everywhere), `Intent to Foreclose` (Whatcom; not a filed sale or suit).

## Review
Live, real scraper, same windows, read-only (2026-12-29). Counts are leads (with a parcel).
| County | Before | After |
|---|---|---|
| Whatcom pre-foreclosure 12/01-12/12 | 0 | 3 (3): 2 lis pendens, 1 trustee sale |
| Whatcom probate 12/14-12/18 | 0 | 13 (13) |
| Skagit pre-foreclosure 12/01-12/20 | run failed | 2 (2): 1 default, 1 trustee sale |
| Skagit probate 12/22-12/29 | run failed | 5 (5) |
| Skagit divorce 10/01-12/20 | 0 | 1 (1) |
| Grant pre-foreclosure 11/02-11/30 | 0 | 6 (6): 5 trustee sale, 1 lis pendens |
| Grant probate 11/02-11/08 | 1 (0) | 1 (1) |
| Island pre-foreclosure 11/02-11/30 | 0 | 4 (4): 3 lis pendens, 1 trustee sale |
| Island probate 11/02-11/08 | 13 (0) | 13 (7) |
| Jefferson pre-foreclosure 10/01-11/30 | 1 (1) | 5 (5): 4 trustee sale, 1 lis pendens |
| Whitman pre-foreclosure 06/15-08/15 | 3 (3) | 6 (6): 3 trustee sale, 3 lis pendens |
| Whitman pre-foreclosure 08/15-11/01 | run failed | 6 (6): 5 trustee sale, 1 lis pendens |

No released or discontinued filing is in any result.

Limits: Grant's mailing-address portal did not answer from this machine, so that step is unproven for Grant. A Grant filing whose short number fits several parcels, and an Island notice naming several parcels or scanned as a picture, get no property; the run says so.
