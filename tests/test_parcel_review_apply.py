"""An operator's parcel decision applied by the next run (eagleweb._apply_review_decisions).

The real run_scrape_job, the real cover-sheet fill and the real decision table, on the real
test DB. Only the network edges are replaced: the recorder's index rows, the assessor's
prefix and plat searches (saved pages of 2026-12-31), its mailing answer and the statewide
parcel layer. A property must be billed once however it is found, before or after a review.
"""
from __future__ import annotations

import json
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from src.api.auth import hash_password
from src.db.models import CountyConnector, Job, ScraperConfig, User
from src.db.session import SyncSessionLocal, system_sync_session
from src.scrapers.base_scraper import ScrapedRecord
from src.scrapers.enrichment import county_gis, pacs_parcel
from src.scrapers.enrichment.snohomish_assessor_roll import MailingAnswer
from src.scrapers.templates.eagleweb import EagleWebScraper
from src.workers import parcel_review as pr
from src.workers import tasks

_FIX = Path(__file__).parent / "fixtures"
_URL = "https://erecording.co.benton.wa.us/recorder/web/"
_INS = "1999-021485"
_PREFIX, _PARCEL, _OTHER = "131083000001", "131083000001000", "131083000001999"
_USERS: list[str] = []


@pytest.fixture(autouse=True)
def _cleanup():
    with system_sync_session() as s:
        row = CountyConnector(id=str(uuid.uuid4()), county="benton", state="WA",
                              record_types=["probate", "death_certificate"], scraper_class="",
                              base_url=_URL, active=True)
        s.add(row)
        s.commit()
        connector = row.id
    yield
    ids, _USERS[:] = list(_USERS), []
    with SyncSessionLocal() as s:
        s.execute(text("DELETE FROM county_connectors WHERE id = :i"), {"i": connector})
        s.execute(text("DELETE FROM parcel_review_decisions WHERE instrument_number LIKE '1999-%'"))
        s.execute(text("DELETE FROM job_logs WHERE job_id IN (SELECT id FROM jobs "
                       "WHERE user_id = ANY(CAST(:ids AS uuid[])))"), {"ids": ids})
        for table in ("results", "property_list_membership", "delivered_records", "jobs",
                      "scraper_configs", "users"):
            key = "id" if table == "users" else "user_id"
            s.execute(text(f"DELETE FROM {table} WHERE {key} = ANY(CAST(:ids AS uuid[]))"),  # noqa: S608
                      {"ids": ids})
        s.commit()


def _user() -> str:
    start = datetime.now(UTC) - timedelta(days=10)
    uid = str(uuid.uuid4())
    with SyncSessionLocal() as s:
        s.add(User(id=uid, email=f"review_{uid[:8]}@test.bridgeleads.io",
                   password_hash=hash_password("TestPass123!"), plan="business", records_limit=5000,
                   records_used=0, subscription_status="active", quota_anchor_at=start,
                   quota_period_start=start, quota_period_end=start + timedelta(days=30),
                   records_period_start=start))
        s.commit()
    _USERS.append(uid)
    return uid


@pytest.fixture
def index(monkeypatch):
    """What the recorder's index and the assessor answer; ``candidate`` is the prefix match."""
    state = SimpleNamespace(candidate=_PARCEL, printed=None, text="Section: 31 Parcel: 131083000001...",
                            prefix=_PREFIX)

    async def scrape(*_a, record_type, **_k):
        rec = ScrapedRecord()
        rec.party_name, rec.doc_type = "DOE, ADA M", f"Cert Of Death\n{_INS}"
        rec.date_recorded = (date.today() - timedelta(days=5)).strftime("%m/%d/%Y")
        rec.enrichment_data = {"instrument_number": _INS.split("-")[1]}
        rec.parcel_id = state.printed
        rec._index_parcel_prefix, rec._index_text = state.prefix, state.text
        # As the real pass: identity is fixed before any parcel is filled in.
        scraper = EagleWebScraper(_URL, "benton", "WA", [record_type], record_type=record_type)
        records: list[ScrapedRecord] = []
        scraper.dedupe_extend([rec], set(), records)
        await scraper._fill_parcels_from_cover_sheets(records)   # no document link: unreadable
        return records

    def layer(_url, params=None, **_k):
        where = (params or {}).get("where", "")
        body = {"features": [{"attributes": {
            "ORIG_PARCEL_ID": p, "SITUS_ADDRESS": "100 TEST ST", "SITUS_CITY_NM": "KENNEWICK",
            "SITUS_ZIP_NR": "99336"}} for p in (_PARCEL, _OTHER) if p in where]}
        return SimpleNamespace(status_code=200, json=lambda: body, text=json.dumps(body))

    monkeypatch.setattr(tasks, "_run_scraper", scrape)
    monkeypatch.setattr(pacs_parcel, "resolve_prefixes",
                        lambda _c, prefixes, **_k: dict.fromkeys(prefixes, state.candidate))
    monkeypatch.setattr(pacs_parcel, "resolve_mailing", lambda _c, ids, **_k: dict.fromkeys(
        ids, MailingAnswer("found", mailing_address="PO BOX 1, KENNEWICK, WA 99336", role="owner")))
    monkeypatch.setattr(county_gis, "safe_get", layer)
    return state


def _job(uid: str, record_type: str = "probate") -> str:
    with SyncSessionLocal() as s:
        cfg = ScraperConfig(
            id=str(uuid.uuid4()), user_id=uid, name="Benton", county="benton", state="WA",
            record_type=record_type, fields=["party_name"], enrichment=[],
            schedule={"frequency": "manual", "date_range_mode": "rolling_90"},
            deliver={"format": "csv", "emails": []}, active=True)
        s.add(cfg)
        s.flush()
        job = Job(id=str(uuid.uuid4()), user_id=uid, scraper_config_id=cfg.id, status="pending",
                  trigger="manual")
        s.add(job)
        s.commit()
        return job.id


def _go(job_id: str):
    tasks.run_scrape_job.apply(args=[job_id])
    with SyncSessionLocal() as s:
        job = s.execute(text("SELECT status, billed_count, user_id, error_message FROM jobs WHERE id = :j"),
                        {"j": job_id}).one()
        rows = s.execute(text(
            "SELECT id::text, parcel_id, property_address, mailing_address, is_duplicate, dedup_hash, "
            "source_fingerprint, enrichment_data AS ed FROM results WHERE job_id = :j"), {"j": job_id}).all()
        used = s.execute(text("SELECT records_used FROM users WHERE id = :u"), {"u": job.user_id}).scalar_one()
    assert job.status == "done", job.error_message
    return SimpleNamespace(billed=job.billed_count or 0, used=used, rows=rows, id=job_id)


def _run(uid: str, record_type: str = "probate"):
    return _go(_job(uid, record_type))


def _decide(decision: str, parcel: str = _PARCEL) -> None:
    with system_sync_session() as s:
        key = {"state": "WA", "county": "benton", "instrument": _INS, "reviewer": str(uuid.uuid4())}
        if decision == "approved":
            pr.approve(s, **key, parcel=parcel, situs="100 TEST ST KENNEWICK WA 99336")
        else:
            pr.reject(s, **key, reason="wrong_parcel")
        s.commit()


def test_an_approval_makes_the_next_run_deliver_and_bill_the_lead_once(index):
    uid = _user()
    before = _run(uid)
    [row] = before.rows
    assert (before.billed, before.used, row.parcel_id) == (0, 0, None)
    assert row.ed["recording_apn_lookup"] == "ambiguous" and row.ed["apn_candidates"] == [_PARCEL]

    _decide("approved")
    after = _run(uid)
    [row] = after.rows
    assert (after.billed, after.used, row.parcel_id) == (1, 1, _PARCEL)
    assert row.property_address and row.mailing_address
    assert row.ed["recording_apn_lookup"] == "found" and row.ed["parcel_source"] == "operator_review"
    assert "apn_candidates" not in row.ed

    again = _run(uid)                                     # and never a second time
    assert (again.billed, again.used) == (0, 1) and again.rows[0].is_duplicate
    # Its death-certificate list is its own lead (owner, 2026-11-30): once there too.
    assert [_run(uid, "death_certificate").used for _ in range(2)] == [2, 2]


def test_a_property_already_delivered_is_not_billed_again_by_an_approval(index):
    """The approved row's claim key is the one a parcel printed in the index gives."""
    uid, other = _user(), _user()
    _run(other)
    index.printed = _PARCEL
    direct = _run(uid)
    assert (direct.billed, direct.used) == (1, 1)
    index.printed = None
    _decide("approved")
    reviewed = _run(uid)
    assert (reviewed.billed, reviewed.used) == (0, 1) and reviewed.rows[0].is_duplicate
    assert reviewed.rows[0].dedup_hash == direct.rows[0].dedup_hash


def _retry(job_id: str):
    with SyncSessionLocal() as s:                         # as the watchdog hands a job back
        s.execute(text("UPDATE jobs SET status = 'pending', started_at = NULL, finished_at = NULL "
                       "WHERE id = :j"), {"j": job_id})
        s.commit()
    return _go(job_id)


def test_a_retry_of_a_job_that_saved_its_row_leaves_it_and_a_new_job_applies_it(index):
    uid = _user()
    first = _run(uid)
    _decide("approved")
    same = _retry(first.id)
    assert len(same.rows) == 1 and same.rows[0].id == first.rows[0].id     # no second copy
    assert (same.rows[0].parcel_id, same.used) == (None, 0)
    fresh = _run(uid)
    assert (fresh.rows[0].parcel_id, fresh.used) == (_PARCEL, 1)
    assert fresh.rows[0].source_fingerprint == first.rows[0].source_fingerprint
    redone = _retry(fresh.id)                             # a retry after the approval
    assert len(redone.rows) == 1 and redone.used == 1


@pytest.mark.parametrize("answer", [_OTHER, None])
def test_an_approval_is_ignored_when_the_run_finds_another_parcel_or_none(index, answer):
    uid = _user()
    _run(uid)
    _decide("approved")
    index.candidate = answer                              # renumbered since, or the search failed
    run = _run(uid)
    assert (run.billed, run.rows[0].parcel_id) == (0, None)
    assert run.rows[0].ed["recording_apn_lookup"] == ("ambiguous" if answer else "unreadable")


def test_a_rejection_drops_the_candidate_and_attaches_nothing(index):
    uid = _user()
    _run(uid)
    _decide("rejected")
    run = _run(uid)
    ed = run.rows[0].ed
    assert (run.billed, run.rows[0].parcel_id) == (0, None)
    assert ed["recording_apn_lookup"] == "unreadable" and "apn_candidates" not in ed


def test_decisions_that_cannot_be_read_leave_the_candidate_for_review(index, monkeypatch):
    uid = _user()
    _run(uid)
    _decide("approved")

    def broken(*_a, **_k):
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(pr, "decisions", broken)
    run = _run(uid)
    assert (run.billed, run.rows[0].parcel_id) == (0, None)
    assert run.rows[0].ed["recording_apn_lookup"] == "ambiguous"


# ── the legal description, against the assessor's own plat search ───────────

def _page(code: str) -> str:
    return (_FIX / f"benton_pacs_plat_{code}.html").read_text(encoding="utf-8")


_FORM = (_FIX / "benton_pacs_subdivisions.html").read_text(encoding="utf-8")


@pytest.mark.parametrize("legal, code, parcel", [
    ("Subdivision COLUMBIA CENTER EST NO02 Lot 3 Block 7   Parc...", "375", "130993040007003"),
    ("Subdivision HORN RAPIDS DIV01 Lot 25 Block 3   Parcel: 12...", "728", "129081020003025")])
def test_a_platted_lot_names_one_parcel_on_the_roll(legal, code, parcel):
    """2026-017307 and 2026-019592, against the real result pages."""
    lot = pacs_parcel.platted_lot(legal)
    assert pacs_parcel.plat_code(_FORM, lot.plat) == code
    assert pacs_parcel.parse_plat_results(_page(code), lot) == parcel


def test_a_legal_that_does_not_name_one_lot_is_not_looked_up():
    for legal in ("Subdivision TIGHES ADD Lot 14 Parcel: , Subdivision TIGHES ADD Lot 15 Parcel: 1018920...",
                  "Subdivision A ADD Lot 14 Parcel: 1", "Section: 31 Township: 10 Range: 28",
                  "Subdivision A ADD Lot 3 Block 7 & 8", "", "Lot 1 Section: 11"):
        assert pacs_parcel.platted_lot(legal) is None, legal
    # 2026-019417: forty Richland plats share the name, so none is chosen.
    assert pacs_parcel.plat_code(_FORM, "RICHLAND PLAT OF") is None
    assert pacs_parcel.plat_code(_FORM, "COLUMBIA CENTER EST NO09") is None


def test_an_unsure_plat_page_names_no_parcel():
    lot, page = pacs_parcel.PlattedLot("HORN RAPIDS DIV01", 25, 3), _page("728")
    legal = "HORN RAPIDS DIVISION NO 1 BLOCK 3 LOT 25"
    assert legal in page
    for changed in (page.replace(legal, "HORN RAPIDS DIVISION NO 1 BLOCK 3 LOTS 24 & 25"),
                    page.replace(legal, "HORN RAPIDS DIVISION NO 1 BLOCK 3 PORTION LOT 25"),
                    page.replace("BLOCK 3 LOT 24", "BLOCK 3 LOT 25"),          # two parcels
                    page.replace("1 - 129 of 129", "1 - 129 of 300"),          # not the whole plat
                    page.replace("HORN RAPIDS DIVISION NO 1 BLOCK 3 LOT 24: DECLARATION OF "
                                 "CONVENANT 5/27/94 AF#94 18376 (MA", ""),     # unreadable row
                    "<html>None found</html>"):
        assert changed != page and pacs_parcel.parse_plat_results(changed, lot) is None
    assert pacs_parcel.parse_plat_results(page, pacs_parcel.PlattedLot("x", 999, 3)) is None


def test_a_platted_lot_is_a_review_candidate_an_operator_can_approve(index, monkeypatch):
    index.prefix, index.text = None, "Subdivision HORN RAPIDS DIV01 Lot 25 Block 3   Parcel: 13..."
    monkeypatch.setattr(pacs_parcel, "resolve_platted_lots",
                        lambda _c, lots, **_k: dict.fromkeys(lots, _PARCEL))
    uid = _user()
    first = _run(uid)
    assert (first.billed, first.rows[0].parcel_id) == (0, None)              # never on its own
    assert first.rows[0].ed["apn_candidates"] == [_PARCEL]
    _decide("approved")
    assert _run(uid).used == 1

    index.text = index.text.replace("13...", "12...")                        # contradicts the index
    other = _run(_user())
    assert other.rows[0].ed["recording_apn_lookup"] == "unreadable"
