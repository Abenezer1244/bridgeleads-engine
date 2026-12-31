"""Each King list holds only its own kind of record (items 19, 20, 22 and 23)."""
from __future__ import annotations

import pytest

from src.scrapers import king_wa_probate as kwp
from src.scrapers.king_record_type import wrong_type
from src.scrapers.king_tax_state import TAX_STATE_LABELS
from src.scrapers.king_wa_probate import KingCountyLandmarkWebScraper
from src.scrapers.sources import nts_pdf


def _row(doc_type, n=1):
    return {"5": "DEPT OF HEALTH", "6": "DOE JANE", "7": "12/01/2026", "8": doc_type,
            "12": f"2026120100{n:04d}", "14": "LOT 1 PID: 0123456789"}


def _saved(record_type, *doc_types):
    scraper = KingCountyLandmarkWebScraper(record_type=record_type)
    rows = scraper._parse_json_results([_row(d, i) for i, d in enumerate(doc_types)])
    return [r.doc_type for r in rows], scraper._refused


# ── 19: probate is not guardianship ─────────────────────────────────────────────────────

@pytest.mark.parametrize("doc_type", ["LETTERS OF GUARDIANSHIP", "ORDER APPOINTING GUARDIAN",
                                      "CONSERVATORSHIP", "GDN", "G/E", "MGD"])
def test_a_guardianship_is_never_a_probate_lead(doc_type):
    assert _saved("probate", "DEATH CERTIFICATE", doc_type) == (["DEATH CERTIFICATE"], {"guardianship": 1})


# ── 23: a wrong document is never a death record ────────────────────────────────────────

@pytest.mark.parametrize("record_type", ["probate", "death_certificate"])
@pytest.mark.parametrize("doc_type, reason", [
    ("Transfer on Death Deed", "living owner"),
    ("MARRIAGE CERTIFICATE", "not a death record"),
    ("BIRTH CERTIFICATE", "not a death record"),
    ("NOTICE OF TRUSTEE SALE", "not a death record"),
])
def test_a_wrong_document_is_never_a_death_record(record_type, doc_type, reason):
    assert _saved(record_type, doc_type) == ([], {reason: 1})


@pytest.mark.parametrize("doc_type", ["DEATH CERTIFICATE", "CERTIFICATE OF DEATH", "AFFIDAVIT OF DEATH",
                                      "Death Certificate to Perfect Death Deed", "A NEW LABEL", "", None])
def test_a_death_record_or_an_unknown_label_is_kept(doc_type):
    assert wrong_type("death_certificate", doc_type) is None


# ── 22: a restricted record is never collected ──────────────────────────────────────────

@pytest.mark.parametrize("record_type", ["probate", "death_certificate", "divorce", "pre_foreclosure"])
@pytest.mark.parametrize("doc_type", ["DEATH CERTIFICATE - SEALED", "CONFIDENTIAL INFORMATION FORM",
                                      "JUVENILE DEPENDENCY", "PETITION FOR ADOPTION"])
def test_a_restricted_record_is_never_kept(record_type, doc_type):
    assert _saved(record_type, doc_type) == ([], {"restricted record": 1})


def test_another_county_on_the_same_portal_is_untouched():
    clark = KingCountyLandmarkWebScraper(county="clark", record_type="probate")
    assert len(clark._parse_json_results([_row("LETTERS OF GUARDIANSHIP")])) == 1


def test_refused_documents_alert_with_counts_only(monkeypatch):
    from src.workers import ops_alerts

    sent = []
    monkeypatch.setattr(ops_alerts, "send_ops_alert", lambda *a, **k: sent.append(a))
    kwp._alert_refused("probate", {})
    kwp._alert_refused("probate", {"guardianship": 2})
    assert [a[:2] for a in sent] == [("king_wrong_type", "probate")] and "2 guardianship" in sent[0][3]


# ── 20: a trustee sale is not a tax auction ─────────────────────────────────────────────

TAX_SALE = """
NOTICE OF REAL PROPERTY TAX FORECLOSURE SALE. SUPERIOR COURT OF WASHINGTON FOR KING COUNTY.
King County, a political subdivision, Plaintiff, v. the real property described below.
Certificate of Delinquency No. 26-2-00000-1 SEA. The Treasurer will sell the following
parcels at public auction on October 7, 2026: Parcel No. 0123456789, taxes for 2023.
"""
TRUSTEE_SALE = "NOTICE OF TRUSTEE'S SALE TS No WA00000000-26-1 pursuant to RCW 61.24 grantor DOE JANE"


def test_a_tax_foreclosure_notice_is_not_a_trustee_sale():
    both = nts_pdf.split_notice_blocks(nts_pdf.normalize_pdf_text(f"{TAX_SALE}\n{TRUSTEE_SALE}"))
    assert len(both) == 1 and "TS No WA00000000-26-1" in both[0] and "Certificate of Delinquency" not in both[0]
    assert nts_pdf.split_notice_blocks(nts_pdf.normalize_pdf_text(TAX_SALE)) == []


def test_a_tax_auction_is_labelled_as_one():
    assert TAX_STATE_LABELS["auction_scheduled"] == "Tax auction scheduled"
    assert not any("trustee" in label.lower() for label in TAX_STATE_LABELS.values())
