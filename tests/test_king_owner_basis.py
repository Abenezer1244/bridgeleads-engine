"""Item 18 (and 8): a King taxpayer is never presented as the legal owner."""
from __future__ import annotations

import json

import pytest
from sqlalchemy import text

from src.scrapers.enrichment.king_parcel_locate import OWNER_SOURCE
from src.utils import owner_basis
from src.utils.lead_export import CRM_V1_LABELS, build_lead_export_row, resolve_crm_export_columns
from src.utils.owner_basis import FILING, TAXPAYER, basis_sql, owner_name_basis

CASES = [
    ("SMITH JOHN", {"source": "king_county_delinquent_taxes"}, TAXPAYER),
    ("SMITH JOHN", {"source": "seattle_sdci", "owner_source": "king_erealproperty"}, TAXPAYER),
    ("SMITH JOHN", {"source": "king_landmark_json"}, FILING),
    ("SMITH JOHN", {"source": "king_county_recorder"}, FILING),
    ("SMITH JOHN", {"source": "tacoma_code_violations", "owner_source": "pierce_atip"}, None),
    ("SMITH JOHN", {"source": "queen_anne_news", "county": "king", "nts_source": {"notice_id": "n"}}, FILING),
    ("SMITH JOHN", {"source": "queen_anne_news", "county": "snohomish", "nts_source": {"notice_id": "n"}}, None),
    ("SMITH JOHN", {"source": "queen_anne_news", "county": "king", "nts_source": "n"}, None),
    ("SMITH JOHN", {"source": "clark_landmark_json"}, None),
    ("SMITH JOHN", {}, None),
    ("SMITH JOHN", None, None),
    ("  ", {"source": "king_county_delinquent_taxes"}, None),
    (None, {"source": "king_landmark_json"}, None),
]


@pytest.mark.parametrize("party, ed, basis", CASES)
def test_a_name_says_where_it_came_from(party, ed, basis):
    assert owner_name_basis(party, ed) == basis


def test_no_king_name_is_called_the_legal_owner():
    assert owner_basis.KING_OWNER_SOURCE == OWNER_SOURCE
    assert "taxpayer" in TAXPAYER.lower() and "owner" not in (TAXPAYER + FILING).lower()


async def test_the_sql_form_agrees(db):
    rows = (await db.execute(text(
        f"SELECT {basis_sql('x.party', 'x.ed')} FROM jsonb_to_recordset(CAST(:r AS jsonb)) "
        "AS x(n int, party text, ed json) ORDER BY x.n"),
        {"r": json.dumps([{"n": i, "party": p, "ed": e} for i, (p, e, _) in enumerate(CASES)])})).scalars().all()
    assert rows == [basis for _, _, basis in CASES]


def test_the_csv_and_the_api_carry_it():
    from src.api.schemas import ResultRow

    row = {"record_type": "tax_delinquent", "party_name": "SMITH JOHN",
           "enrichment_data": {"source": "king_county_delinquent_taxes"}}
    assert build_lead_export_row(row)["owner_name_basis"] == TAXPAYER
    for record_type in ("tax_delinquent", "code_violation"):
        assert CRM_V1_LABELS[resolve_crm_export_columns(record_type)[-1]] == "Owner Name Source"
    shown = ResultRow.model_validate({
        "id": "00000000-0000-0000-0000-000000000001", "date_recorded": None, "heirs": None,
        "legal_description": None, "parcel_id": None, "property_address": None, "mailing_address": None,
        "created_at": "2026-12-26T00:00:00Z", **row})
    assert shown.owner_name_basis == TAXPAYER
