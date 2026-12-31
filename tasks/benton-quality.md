# Benton property resolution: finish (2026-12-31, branch fix/benton-quality-finish)

Plan (all done here; nothing merged, deployed or switched on):
- [x] A recording that names several parcels is never pinned to the first one.
- [x] The assessor's answer and current owner are recorded for all five types, inline and in recovery.
- [x] `benton_strict_v1`, off by default (`BENTON_STRICT_QUALIFICATION`), with late delivery behind its own
      switch (`BENTON_STRICT_LATE_DELIVERY_ENABLED`).
- [x] Honest reason text (bridgeleads-web, same branch name). Review-tool Phase 2 is its own PR.

## Rule (new rows only)
County reference + 15-digit parcel the assessor's CURRENT roll carries + owner name + property address +
mailing address. A failing row is held `not_qualified` (or `no_address` when it has neither address): not
billed, listed as a lead, exported or sent. An owner who differs from the decedent stays a flag.

## Reason codes (brief section 10 -> stored value)
| Code | Stored as | Customer text |
|---|---|---|
| PARCEL_NOT_IN_SOURCE | `recording_apn_lookup=none` | No parcel in the record |
| PARCEL_EXTRACTION_FAILED | `recording_apn_lookup=unreadable` | Parcel unreadable |
| PARCEL_LOOKUP_NOT_ATTEMPTED | no `assessor_lookup`, no `mailing_lookup_deferred` | reason `parcel_unresolved` |
| PARCEL_LOOKUP_TIMEOUT | `assessor_lookup.outcome` / `mailing_recovery_outcome` = `request_failed`, `source_unavailable`; `gave_up` when retries ended | Address lookup failed |
| NO_AUTHORITATIVE_MATCH | outcome `parcel_not_found`, `parcel_mismatch` | Parcel not on the county roll |
| MULTIPLE_PARCEL_CANDIDATES | `recording_apn_lookup=ambiguous` + `apn_candidates`; foreclosures: multi-parcel marker | Parcel needs review |
| OWNER_UNVERIFIED | `missing_owner`; `title_status=current_owner_name_differs` (flag only) | No usable owner name / flag |
| MAILING_ADDRESS_MISSING | outcome `none`; reason `mailing_unresolved` | No mailing address on file |
| SOURCE_NOT_PROPERTY_RELATED | no value of its own: the county index cannot prove it. Shown as `recording_apn_lookup=none` | No parcel in the record |
| SOURCE_DOCUMENT_UNAVAILABLE | `recording_apn_lookup=unreadable`; a refused document read is an error, never "none" | Parcel unreadable |
| ENRICHMENT_PENDING | `mailing_lookup_deferred=true`; state `enrichment_pending` | Address lookup pending |

Added value: `assessor_lookup {source, parcel, outcome, checked_at}`. Raw errors are never shown.

## Test map (brief section 16)
S = tests/test_benton_strict_run.py, C = test_eagleweb_cover_sheet_fill.py, P = test_pacs_parcel.py,
R = test_parcel_review_apply.py (review-tool PR), W = bridgeleads-web lib/*.test.mjs.
1 S complete_lead_is_delivered_and_billed_once · 2 R platted_lot_is_a_review_candidate ·
3 P real_benton_grid_resolves_the_one_matching_row · 4 S complete_lead (the parcel layer's site address; no
Benton source is searched BY address) · 5 S parcel_off_the_current_roll · 6 C death_certificate_over_several_parcels,
P two_rows_for_our_parcel_is_ambiguous · 7 S assessors_owner_is_kept_apart · 8 test_probate_party.py
orient_cowlitz_dept_of_health_promotes_decedent · 9 C only_a_recording_naming_no_parcel_may_be_looked_up_by_name ·
10 S complete_lead[probate] · 11 test_pacs_owner_name.py flag_on_the_four_recovered_records · 12 S
lead_missing_a_required_detail[mailing] · 13 S po_box · 14 S parcel_that_starts_with_zero · 15 P
an_unknown_county_makes_no_request, S policy_is_bentons_alone · 16 S source_that_is_down, P page_without_the_grid ·
17 S assessor_outage (refused and timeout) · 18 S assessor_outage · 19 S lead_missing_a_required_detail ·
20 S complete_lead · 21 S complete_lead, same_recording_never_bills_twice · 22 S held_lead_uses_no_quota ·
23 S lead_delivered_before_the_switch · 24 S batch_delivers_the_complete_types · 25 S formula_in_a_scraped_name ·
26 S one_accounts_delivery · 27 S assessor_outage (ticks repeated) · 28 W run-summary, held-reasons.

## Review
Codex: consult before code; pass 1 PASS; a second, harder pass found two High and one Medium, all fixed
(policy flip between retries, one bill per recording, evidence lost with a failed save). `_owner_keys` in
mailing recovery is shared code: care-of and representative names are now dropped for every PACS county, as
inline already did.
Finished runs are not changed by any of this.
