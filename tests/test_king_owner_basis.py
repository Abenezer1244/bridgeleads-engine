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
    ("SMITH JOHN", {"source": "queen_anne_news", "nts_source": {"notice_id": "n"}}, FILING),
    ("SMITH JOHN", {"source": "queen_anne_news", "nts_source": "n"}, None),
    ("SMITH JOHN", {}, None),
    ("SMITH JOHN", None, None),
    ("  ", {"source": "king_county_delinquent_taxes"}, None),
    (None, {"source": "king_landmark_json"}, None),
]


@pytest.mark.parametrize("party, ed, basis", CASES)
def test_a_name_says_where_it_came_from(party, ed, basis):
    assert owner_name_basis(party, ed, king=True) == basis
    assert owner_name_basis(party, ed, king=False) is None, "another county on the same software"


def test_no_king_name_is_called_the_legal_owner():
    assert owner_basis.KING_OWNER_SOURCE == OWNER_SOURCE
    assert "taxpayer" in TAXPAYER.lower() and "owner" not in (TAXPAYER + FILING).lower()


async def test_the_sql_form_agrees(db):
    rows = (await db.execute(text(
        f"SELECT {basis_sql('x.party', 'x.ed', 'x.king')} FROM jsonb_to_recordset(CAST(:r AS jsonb)) "
        "AS x(n int, party text, ed json, king boolean) ORDER BY x.n"),
        {"r": json.dumps([{"n": i, "party": p, "ed": e, "king": k}
                          for k in (True, False, None) for i, (p, e, _) in enumerate(CASES, 100 * (not k) + 100 * (k is None))])},
    )).scalars().all()
    assert rows == [basis for _, _, basis in CASES] + [None] * (2 * len(CASES))


def test_the_csv_carries_it():
    row = {"county": "king", "state": "WA", "record_type": "tax_delinquent", "party_name": "SMITH JOHN",
           "enrichment_data": {"source": "king_county_delinquent_taxes"}}
    assert build_lead_export_row(row)["owner_name_basis"] == TAXPAYER
    assert build_lead_export_row({**row, "county": "clark"})["owner_name_basis"] == ""
    for record_type in ("tax_delinquent", "code_violation"):
        assert CRM_V1_LABELS[resolve_crm_export_columns(record_type)[-1]] == "Owner Name Source"


@pytest.mark.parametrize("county, basis", [("king", FILING), ("clark", None)])
async def test_every_screen_and_file_reads_the_runs_own_county(client, starter_user, starter_token, county, basis):
    from src.db.session import SyncSessionLocal
    from src.workers.batch_export import _iter_combined_pairs
    from tests.test_results_date_sort import _job, _rows

    job = await _job(starter_user)
    await _rows(job, starter_user.id, [{"party": "SMITH JOHN"}])
    with SyncSessionLocal() as s:
        s.execute(text("UPDATE results SET enrichment_data = '{\"source\": \"king_landmark_json\"}' WHERE job_id = :j"),
                  {"j": job})
        s.execute(text("UPDATE scraper_configs SET county = :c WHERE id = "
                       "(SELECT scraper_config_id FROM jobs WHERE id = :j)"), {"c": county, "j": job})
        s.commit()
        pairs = list(_iter_combined_pairs(s, starter_user.id, [job]))
    assert [r.owner_name_basis for r, _ in pairs] == [basis]
    page = (await client.get(f"/jobs/{job}/results", headers={"Authorization": f"Bearer {starter_token}"})).json()
    assert [r["owner_name_basis"] for r in page["items"]] == [basis]


@pytest.mark.parametrize("county, basis", [("king", FILING), ("clark", None)])
def test_the_public_api_says_it_too(county, basis):
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from src.api.v1.leads import Lead, _lead

    fields = dict.fromkeys([*Lead.model_fields, "job_id", "scraper_config_id", "created_at"])
    row = SimpleNamespace(**{**fields, "id": "00000000-0000-0000-0000-000000000001", "county": county, "state": "WA",
                             "record_type": "probate", "party_name": "SMITH JOHN", "created_at": datetime.now(UTC),
                             "delivered_at": datetime.now(UTC), "enrichment_data": {"source": "king_landmark_json"}})
    assert _lead(row, False).owner_name_basis == basis
