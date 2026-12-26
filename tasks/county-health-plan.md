# County health repair + Douglas auction amounts (2026-12-26)

Branch `fix/county-health-and-douglas-auction-owed`. Not merged or deployed when this was written.

## Root causes (all reproduced against the live source or read in production)

| # | Counties | Cause |
|---|---|---|
| R1 | Lewis, Pacific, Thurston (EagleWeb) | The portal refuses a search ending after its "verified through" date ("Recording Date cannot end after MM/DD/YYYY") and answers 200 on docSearchPOST.jsp. We waited 3 min for a results page and raised "table missing". |
| R2 | Pacific | `/` is a meta-refresh page; the disclaimer check ran before the refresh. |
| R3 | Thurston | The login control became `<button>Public Log In</button>`; only the `<input>` form of that label was matched. |
| R4 | Spokane | Cloudflare answers the search itself (docSearchPOST.jsp) with HTTP 429 and an interactive bot check, after a normal public login (2026-12-26). External; never bypassed. We used to wait it out and report a timeout. |
| R5 | Okanogan | Disclaimer click aborted (`net::ERR_ABORTED`), one attempt only; the portal also answers 403 when visited often. |
| R6 | Benton tax | The sale was held 11/16; the Treasurer replaced the listing with "FORECLOSURE SALE RESULTS". No parcel is in a current listing. |
| R7 | Asotin probate + trustee sale | Newspaper sitemap is 404 since its maintenance; the category pages still work (`?page=N`, allowed by robots). The site has posted nothing since 12/01. |
| R8 | Cowlitz (4 types) | Search form renamed; fixed in PR #746 (another session). |
| R9 | Chelan, Cowlitz trustee sale | Recordings waiting for operator review past the lag limit. Works as designed; needs a person. |
| R10 | Clark trustee sale | Deliberate hold (owner, 2026-11-14). |
| R11 | Shared | One status per connector, one word for every failure; a cooled PACS source has no probe, so it never clears. |
| R12 | Douglas | The recorder's free page prints no amount; the image is sold. Not a parser failure, but nothing says so. |

## Changes
1. `eagleweb.py`: follow the landing refresh; one public-login locator; read the portal's own ceiling, search up to it, and publish `covered_to`; a chunk wholly past the ceiling is never a zero; challenge page -> ScraperBlockedError.
2. `enrich.py`/`tasks.py`: `job.date_to` = what the county had published, so "since last run" resumes there.
3. `tyler_selfservice.py`: bounded disclaimer retry; a refusal is a block, not a layout change.
3b. `laserfiche_weblink.py` (Cowlitz): a day or document the portal never drew is asked for again, three tries, then the run fails.
4. `benton_wa_tax_delinquent.py`: a results report for a held sale, with no listing beside it, is a verified zero.
5. `nts_nwmarket.py` + crawler: discovery from the category pages; no heartbeat when the paper stopped posting.
6. `source_probe.py`: a PACS probe for every PACS county.
7. `health.py` + migration 206: per-type state on the connector (healthy, verified_zero, degraded, source_unavailable, access_blocked, parser_failure, worker_failure, data_quality_failure, unknown); `scripts/county_health.py` prints the matrix. `health_status` rules unchanged.
8. Douglas: a blank amount from a source that prints none reads "Not published by the county" in both CSVs and on the website. Derived when read, from the notice's source, so no stored value changes and no new API field is needed. A blank from any other source stays blank for the customer and still raises the null-amount alert, which is what tells a failed read apart.

Codex reviewed the plan (15 findings) and then the code four times (every P0/P1 fixed, the only one declined being a separate machine-readable `amount_status` field, dropped for the reason in 8).

Not done: bypassing Spokane's check, buying Douglas images, changing Cowlitz (PR #746, merged and deployed 2026-12-26 10:38 UTC), any production write.
