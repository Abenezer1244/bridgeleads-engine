"""Whose name a King lead shows: the taxpayer on the county's account, or a name in a filing.

King's assessor page and tax account name the TAXPAYER. That is usually the owner, but not
always (an escrow company, a relative, a buyer on contract), and no source BridgeLeads reads
gives King's legal owner of record: the deed history sits in Assessor files whose terms bar
contacting the people they name. So a
King name is always shown with where it came from and is never called the legal owner.

Pure. The Python and SQL forms say the same thing (tests/test_king_owner_basis.py).
"""
from __future__ import annotations

from typing import Any

from src.scrapers.king_tax_state import SOURCE as KING_TAX_SOURCE

TAXPAYER = "Taxpayer on the county tax account"
FILING = "Named in the recorded filing"

KING_OWNER_SOURCE = "king_erealproperty"        # king_parcel_locate.OWNER_SOURCE
# "This row's run is King County, WA", over a query's scraper_configs alias ``sc``.
KING_RUN_SQL = "lower(btrim(sc.county)) = 'king' AND upper(btrim(sc.state)) = 'WA'"
_FILING_SOURCES = ("king_landmark_json", "king_county_recorder")


def owner_name_basis(party_name: Any, enrichment: Any, *, king: bool) -> str | None:
    """Where the lead's name came from; None for no name, or a row of no King source.

    ``king``: the row's run is King County, WA. Never read off the row: another county on
    the same recorder software stores King's source names."""
    if not king:
        return None
    if not (isinstance(party_name, str) and party_name.strip()) or not isinstance(enrichment, dict):
        return None
    if enrichment.get("source") == KING_TAX_SOURCE or enrichment.get("owner_source") == KING_OWNER_SOURCE:
        return TAXPAYER
    # A trustee-sale notice: its source is the newspaper.
    notice = isinstance(enrichment.get("nts_source"), dict)
    return FILING if notice or enrichment.get("source") in _FILING_SOURCES else None


def basis_sql(party: str, doc: str, king: str) -> str:
    """SQL twin over the party column, the enrichment expression and a King-run condition."""
    filings = ", ".join(f"'{s}'" for s in _FILING_SOURCES)
    return (f"CASE WHEN ({king}) IS NOT TRUE OR {party} IS NULL OR btrim({party}) = '' THEN NULL "
            f"WHEN {doc}->>'source' = '{KING_TAX_SOURCE}' OR {doc}->>'owner_source' = '{KING_OWNER_SOURCE}' "
            f"THEN '{TAXPAYER}' WHEN {doc}->>'source' IN ({filings}) "
            f"OR json_typeof({doc}->'nts_source') = 'object' THEN '{FILING}' END")
