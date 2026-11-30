"""A sale that already ran never attaches to a pre_foreclosure lead filed after it,
and scripts/repair_nts_past_sale_before_filing.py clears the ones already stored.

Shape of a real case (prod 2026-11-28): a Pierce lis pendens recorded in November
carried a September trustee sale and its amount from an earlier notice on the same
parcel. All names, addresses and amounts below are made up. Seeded here on the guarded test database, end to end through the matcher.
"""
import importlib.util
import uuid
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import delete, text

_SCRIPT = Path(__file__).parent.parent / "scripts" / "repair_nts_past_sale_before_filing.py"
_spec = importlib.util.spec_from_file_location("repair_nts_past_sale_before_filing", _SCRIPT)
repair = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(repair)


@pytest.fixture
def seeded():
    """One user/config/job and a PAST notice (sale 20 days ago) on one parcel. Yields a
    function adding a lead with a given filing date; everything is deleted after."""
    from src.api.auth import hash_password
    from src.db.models import Job, NtsNotice, Result, ScraperConfig, User
    from src.db.session import SyncSessionLocal

    tag = uuid.uuid4().hex[:8]
    parcel = "".join(c if c.isdigit() else "4" for c in tag).ljust(10, "6")[:10]
    sale = date.today() - timedelta(days=20)
    ids: dict = {"results": []}
    with SyncSessionLocal() as db:
        user = User(id=str(uuid.uuid4()), email=f"pastsale_{tag}@test.bridgeleads.io",
                    password_hash=hash_password("TestPass123!"), plan="pro",
                    records_used=0, records_limit=1000)
        db.add(user)
        db.flush()
        cfg = ScraperConfig(id=str(uuid.uuid4()), user_id=user.id, name=f"past sale {tag}",
                            county="pierce", state="WA", record_type="pre_foreclosure",
                            fields=["party_name", "parcel_id"], enrichment=[],
                            schedule={"frequency": "manual"}, deliver={"format": "csv", "emails": []})
        db.add(cfg)
        db.flush()
        job = Job(id=str(uuid.uuid4()), user_id=user.id, scraper_config_id=cfg.id, status="done")
        db.add(job)
        notice = NtsNotice(id=str(uuid.uuid4()), source="tacoma_daily_index", ts_number=f"TEST-{tag}",
                           county="pierce", state="WA", parcel=parcel,
                           property_address="100 TEST AVE W, TACOMA, WA 98400",
                           property_address_normalized="100 TEST AVE W|98400",
                           grantor="TESTER JANE", auction_date=sale,
                           principal_owing=Decimal("123456.78"), is_active=False,
                           fetched_at=datetime.now(UTC))
        db.add(notice)
        db.commit()
        ids.update(user=user.id, cfg=cfg.id, job=job.id, notice=notice.id)

    def add_lead(recorded: date, doc_type: str = "LIS PENDENS") -> str:
        with SyncSessionLocal() as db:
            res = Result(id=str(uuid.uuid4()), job_id=ids["job"], user_id=ids["user"],
                         date_recorded=recorded.strftime("%m/%d/%Y"), party_name="TESTER JANE",
                         parcel_id=parcel, property_address="100 TEST AVE W",
                         doc_type=doc_type)
            db.add(res)
            db.commit()
            ids["results"].append(res.id)
            return res.id

    yield {"add_lead": add_lead, "sale": sale, **ids}

    with SyncSessionLocal() as db:
        db.execute(delete(Result).where(Result.id.in_(ids["results"])))
        db.execute(delete(NtsNotice).where(NtsNotice.id == ids["notice"]))
        db.execute(delete(Job).where(Job.id == ids["job"]))
        db.execute(delete(ScraperConfig).where(ScraperConfig.id == ids["cfg"]))
        db.execute(delete(User).where(User.id == ids["user"]))
        db.commit()


def _row(rid):
    from src.db.models import Result
    from src.db.session import SyncSessionLocal

    with SyncSessionLocal() as db:
        return db.get(Result, rid)


def test_a_lead_filed_after_the_sale_gets_no_sale(seeded):
    from src.db.session import SyncSessionLocal
    from src.workers.nts_matcher_task import match_job_inline

    rid = seeded["add_lead"](seeded["sale"] + timedelta(days=10))
    with SyncSessionLocal() as db:
        match_job_inline(db, seeded["job"])
    r = _row(rid)
    assert r.auction_date is None and r.nts_notice_id is None and r.default_amount is None


def test_a_lead_filed_before_the_sale_still_gets_it(seeded):
    """Positive control: the same notice and parcel, filed before the sale, attaches."""
    from src.db.session import SyncSessionLocal
    from src.workers.nts_matcher_task import match_job_inline

    rid = seeded["add_lead"](seeded["sale"] - timedelta(days=100), doc_type="TRUSTEE SALE")
    with SyncSessionLocal() as db:
        match_job_inline(db, seeded["job"])
    r = _row(rid)
    assert r.auction_date == seeded["sale"] and r.nts_notice_id == seeded["notice"]
    assert r.default_amount == Decimal("123456.78")


def test_the_repair_detaches_only_the_wrong_rows_and_keeps_an_audit_copy(seeded):
    from src.db.session import SyncSessionLocal

    wrong = seeded["add_lead"](seeded["sale"] + timedelta(days=60))
    right = seeded["add_lead"](seeded["sale"] - timedelta(days=100), doc_type="TRUSTEE SALE")
    with SyncSessionLocal() as db:  # stamp both the way the old matcher did
        db.execute(text("""
            UPDATE results SET auction_date = :sale, default_amount = 123456.78,
                nts_notice_id = CAST(:nid AS uuid), nts_match_confidence = 0.95,
                enrichment_data = '{"source": "arms", "nts": {"ts_number": "X"}}'::json
            WHERE id = ANY(CAST(:ids AS uuid[]))"""),
            {"sale": seeded["sale"], "nid": seeded["notice"], "ids": [wrong, right]})
        db.commit()

    with SyncSessionLocal() as db:
        found = [r.id for r in db.execute(text(repair._SELECT)).all()]
        assert wrong in found and right not in found
        assert db.execute(text(repair._DETACH), {"rid": wrong}).rowcount == 1
        assert db.execute(text(repair._DETACH), {"rid": right}).rowcount == 0  # guarded
        db.commit()

    w, r = _row(wrong), _row(right)
    assert (w.auction_date, w.default_amount, w.nts_notice_id, w.nts_match_confidence) == (None,) * 4
    assert "nts" not in w.enrichment_data and w.enrichment_data["source"] == "arms"
    audit = w.enrichment_data["nts_detached"]
    assert audit["reason"] == "past_sale_before_filing"
    assert audit["auction_date"] == seeded["sale"].isoformat()
    assert audit["nts_notice_id"] == seeded["notice"] and audit["nts"] == {"ts_number": "X"}
    assert audit["nts_match_confidence"] == 0.95
    assert r.auction_date == seeded["sale"] and r.nts_notice_id == seeded["notice"]


def test_the_repair_never_touches_a_sale_still_ahead(seeded):
    """A filing dated after a sale that has not happened yet belongs to the live pass."""
    from src.db.session import SyncSessionLocal

    future_sale = date.today() + timedelta(days=30)
    rid = seeded["add_lead"](future_sale + timedelta(days=5))
    with SyncSessionLocal() as db:
        db.execute(text("""
            UPDATE results SET auction_date = :sale, nts_notice_id = CAST(:nid AS uuid)
            WHERE id = CAST(:rid AS uuid)"""),
            {"sale": future_sale, "nid": seeded["notice"], "rid": rid})
        db.commit()
        assert rid not in [r.id for r in db.execute(text(repair._SELECT)).all()]
        assert db.execute(text(repair._DETACH), {"rid": rid}).rowcount == 0
        db.rollback()


def test_apply_refuses_without_the_fix_deployed():
    assert repair.commit_has_fix("") is False
    assert repair.commit_has_fix("--upload-pack=x") is False  # never reaches git as an option
