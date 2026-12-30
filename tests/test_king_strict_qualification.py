"""King strict qualification, king_strict_v1 (item 5): every type needs an owner verified for
its own parcel, a property address and a mailing address before it is delivered or billed.

Real Postgres and the real scrape task; only the county portal and R2 are replaced. The
county's owner answers are rows of king_parcel_owners, where every King run stores them.
"""
from __future__ import annotations

import json
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import text

from src.api import lead_qualification as lq
from src.api.lead_qualification import KING_STRICT_TYPES, POLICY_KING_STRICT, qualification_reasons
from src.config import settings
from src.db.models import Job, NtsNotice, ScraperConfig
from src.db.session import SyncSessionLocal
from src.scrapers.base_scraper import ScrapedRecord
from src.utils.data_exporter import DataExporter
from src.workers import cv_late_delivery as late
from src.workers import king_owner_evidence as evidence
from src.workers import tasks
from src.workers.tasks_helpers.dedup import sort_key_for
from tests.test_snohomish_strict_run import (  # noqa: F401 -- autouse teardown
    _cleanup,
    _job,
    _new_user,
)

PIN = "0123456789"


def _row(record_type="probate", **over):
    party = over.get("party_name", "DOE JANE")
    ed = {lq.POLICY_KEY: POLICY_KING_STRICT, lq.POLICY_RECORD_TYPE_KEY: record_type,
          "owner_evidence": {"source": "king_parcel_owners", "pin": PIN, "match": "verified",
                             "party_fp": lq.party_fingerprint(party)}, **over.pop("ed", {})}
    return {"party_name": party, "parcel_id": PIN, "property_address": "1 STRICT AVE, SEATTLE, WA",
            "mailing_address": "PO BOX 1, SEATTLE, WA", "enrichment_data": ed, **over}


def _ev(**over):
    return {"owner_evidence": {**_row()["enrichment_data"]["owner_evidence"], **over}}


CASES = [
    (_row(), [], "qualified"),
    (_row(parcel_id="012345678900", ed={"resolved_by": "rpacct_account_number", "resolved_parcel_id": PIN}),
     [], "qualified"),
    (_row(parcel_id="12345", ed={"owner_evidence": None}), ["parcel_unresolved"], "not_qualified"),
    (_row(parcel_id="9999999999"), ["owner_pending"], "enrichment_pending"),
    (_row(ed={"owner_evidence": None}), ["owner_pending"], "enrichment_pending"),
    (_row(ed=_ev(match="different")), ["owner_conflict"], "needs_review"),
    (_row(ed=_ev(match="absent")), ["owner_not_on_record"], "not_qualified"),
    (_row(ed=_ev(party_fp=lq.party_fingerprint("SOMEBODY ELSE"))), ["owner_pending"], "enrichment_pending"),
    (_row(ed=_ev(source="snohomish_owner_roll")), ["owner_pending"], "enrichment_pending"),
    (_row(party_name=None), ["missing_owner"], "enrichment_pending"),
    (_row(party_name=None, ed={"owner_recovery_outcome": "gave_up"}), ["missing_owner"], "not_qualified"),
    (_row(property_address=None), ["missing_property_address"], "enrichment_pending"),
    (_row(property_address="UNKNOWN"), ["missing_property_address"], "enrichment_pending"),
    (_row(property_address=None, ed={"property_lookup_outcome": "no_site_address"}), ["missing_property_address"],
     "not_qualified"),
    (_row(mailing_address=""), ["mailing_unresolved"], "enrichment_pending"),
    (_row(mailing_address="", ed={"mailing_recovery_outcome": "identity_unverified", "mailing_lookup_deferred": True}),
     ["mailing_unresolved"], "enrichment_pending"),
    (_row(mailing_address="", ed={"mailing_recovery_outcome": "identity_unverified", "mailing_lookup_deferred": False}),
     ["mailing_unresolved"], "not_qualified"),
    (_row(mailing_address="", ed={"mailing_recovery_outcome": "none"}), ["mailing_unresolved"], "not_qualified"),
]


@pytest.mark.parametrize("row, reasons, state", CASES)
def test_each_reason_and_its_state(row, reasons, state):
    assert qualification_reasons(row) == reasons
    assert lq.qualification_state(row) == state


def test_the_sql_and_python_rules_agree():
    values = [r for r, _, _ in CASES]
    with SyncSessionLocal() as s:
        got = s.execute(text(
            "SELECT t.n, " + lq.qualified_sql("t") + " AS ok FROM (SELECT x.*, NULL::numeric AS delinquent_amount, "
            "NULL::int AS delinquent_bill_year, NULL::date AS auction_date, NULL::text AS date_recorded "
            "FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(n int, party_name text, parcel_id text, "
            "property_address text, mailing_address text, enrichment_data json)) t ORDER BY t.n"),
            {"rows": json.dumps([{**r, "n": i} for i, r in enumerate(values)])}).all()
    assert [r.ok for r in got] == [lq.is_qualified(r) for r in values]


def test_the_policy_constant_mirrors_the_resolver():
    from src.workers.tasks_helpers.enrich import KING_ACCOUNT_RESOLVER

    assert lq.KING_ACCOUNT_RESOLVER == KING_ACCOUNT_RESOLVER


def test_the_deliverable_filing_of_a_group_is_elected():
    good = {**_row(), "id": "b"}
    bad = {**_row(ed={"owner_evidence": None}), "id": "a", "heirs": "MORE COMPLETE"}
    assert min([bad, good], key=sort_key_for("probate")) is good


# ── through the real scrape task ────────────────────────────────────────────────────────


def _pin() -> str:
    return f"{9_000_000_000 + uuid.uuid4().int % 900_000_000:010d}"


@pytest.fixture
def county(monkeypatch):
    """county.answer(pin, name): what King's assessor page said; name None = no owner shown."""
    monkeypatch.setattr(settings, "KING_STRICT_QUALIFICATION", True)
    for off in ("CV_LATE_DELIVERY_ENABLED", "NO_ADDRESS_LATE_DELIVERY_ENABLED", "KING_TAX_LATE_DELIVERY_ENABLED"):
        monkeypatch.setattr(settings, off, False)
    built: list[str] = []
    build = DataExporter.export

    def _export(self, *args, **kwargs):
        path = build(self, *args, **kwargs)
        built.append(Path(path).read_text("utf-8"))
        return path

    monkeypatch.setattr(DataExporter, "export", _export)
    pins: list[str] = []
    notices: list[str] = []

    class County:
        files = built

        def answer(self, pin, name, *, days=0):
            pins.append(pin)
            with SyncSessionLocal() as s:
                s.execute(text(
                    "INSERT INTO king_parcel_owners (parcel_id, outcome, owner_name, observed_at, source) VALUES "
                    "(:p, :o, :n, now() - make_interval(days => :d), 'erealproperty') ON CONFLICT (parcel_id) "
                    "DO UPDATE SET outcome = :o, owner_name = :n, observed_at = now()"),
                    {"p": pin, "o": "found" if name else "not_on_record", "n": name, "d": days})
                s.commit()

        def notice(self):
            sale = date.today() + timedelta(days=60)
            notice = NtsNotice(id=str(uuid.uuid4()), source="queen_anne_news", ts_number=uuid.uuid4().hex[:12],
                               auction_date=sale, county="king", state="WA")
            notices.append(notice.id)
            with SyncSessionLocal() as s:
                s.add(notice)
                s.commit()
                return {"notice_id": notice.id, "ts_number": notice.ts_number, "auction_date": sale.isoformat()}

        def run(self, record_type, records, *, state="WA", county="king", missing=()):
            if record_type == "trustee_sale":
                for record in records:
                    record.enrichment_data["nts_source"] = self.notice()

            async def _portal(*_a, outcome=None, **_k):
                if outcome is not None:
                    outcome["missing_sources"] = list(missing)
                return records

            monkeypatch.setattr(tasks, "_run_scraper", _portal)
            with SyncSessionLocal() as s:
                user = _new_user(s, "king", datetime.now(UTC) - timedelta(days=10))
                config = ScraperConfig(
                    id=str(uuid.uuid4()), user_id=user.id, name="King strict", county=county, state=state,
                    record_type=record_type, fields=["party_name"], enrichment=[], active=True,
                    schedule={"frequency": "manual"}, deliver={"format": "csv", "emails": []})
                s.add(config)
                s.flush()
                job = Job(id=str(uuid.uuid4()), user_id=user.id, scraper_config_id=config.id,
                          status="pending", trigger="manual")
                s.add(job)
                s.commit()
                job_id = job.id
            tasks.run_scrape_job.apply(args=[job_id])
            return job_id

    yield County()
    with SyncSessionLocal() as s:
        s.execute(text("DELETE FROM king_parcel_owners WHERE parcel_id = ANY(:p)"), {"p": pins})
        s.execute(text("UPDATE results SET nts_notice_id = NULL WHERE nts_notice_id::text = ANY(:n)"), {"n": notices})
        s.execute(text("DELETE FROM nts_notices WHERE id::text = ANY(:n)"), {"n": notices})
        s.commit()


def _filing(pin, party, *, mailing="PO BOX 1, SEATTLE, WA 98101", **ed):
    n = uuid.uuid4().int % 10**6
    return ScrapedRecord(
        date_recorded="12/01/2026", party_name=party, parcel_id=pin, property_address=f"{n} STRICT AVE, SEATTLE, WA 98101",
        mailing_address=mailing, raw_html_hash=uuid.uuid4().hex,
        enrichment_data={"instrument_number": f"20261201{n:06d}", **ed})


def _rows(job_id):
    with SyncSessionLocal() as s:
        return {r.parcel_id: json.loads(r.ed) for r in s.execute(text(
            "SELECT parcel_id, enrichment_data::text AS ed FROM results WHERE job_id = :j"), {"j": job_id})}


@pytest.mark.parametrize("record_type", [t for t in KING_STRICT_TYPES if t != "tax_delinquent"])
def test_only_the_verified_lead_is_delivered_and_billed(county, record_type):
    known, absent, unasked, stale = pins = [_pin() for _ in range(4)]
    county.answer(known, "DOE JANE & JOHN")
    county.answer(absent, None)
    county.answer(stale, "OLD ANN", days=31)
    job = county.run(record_type, [_filing(p, n) for p, n in zip(
        pins, ("DOE JANE", "ROE MARY", "POE ANN", "OLD ANN"), strict=True)])
    assert tuple(_job(job)) == ("done", 1)
    rows = _rows(job)
    assert {r["qualification_policy"] for r in rows.values()} == {"king_strict_v1"}
    held = {p: (rows[p].get("qualification_hold") or {}).get("reasons") for p in pins}
    assert held == {known: None, absent: ["owner_not_on_record"], unasked: ["owner_pending"],
                    stale: ["owner_pending"]}
    assert "DOE JANE" in county.files[-1] and "ROE MARY" not in county.files[-1]
    assert "DOE JANE & JOHN" not in json.dumps(rows[known]["owner_evidence"]), "no owner name is kept here"


@pytest.mark.parametrize("record_type, billed", [("pre_foreclosure", 0), ("trustee_sale", 0),
                                                 ("probate", 1), ("death_certificate", 1)])
def test_a_property_owned_by_somebody_else(county, record_type, billed):
    """A foreclosure of a former owner is no lead; a deceased person's heir on title is."""
    pin = _pin()
    county.answer(pin, "BUYER BRENDA")
    assert tuple(_job(county.run(record_type, [_filing(pin, "DOE JANE")]))) == ("done", billed)


def test_a_company_is_matched_by_its_whole_name(county):
    pin = _pin()
    county.answer(pin, "ACME HOLDINGS, LLC")
    assert _job(county.run("pre_foreclosure", [_filing(pin, "Acme Holdings LLC")])).billed_count == 1


@pytest.mark.parametrize("missing", ["property_address", "mailing_address"])
def test_one_address_is_not_enough(county, missing, monkeypatch):
    from src.scrapers.enrichment import county_gis

    monkeypatch.setattr(county_gis, "batch_enrich_parcels_gis", lambda *a, **k: {})
    from src.scrapers.enrichment import king_county_assessor as assessor

    async def _nothing(*_a, **_k):
        return {}

    monkeypatch.setattr(assessor, "batch_enrich_king_county", _nothing)
    monkeypatch.setattr("src.workers.tasks_helpers.enrich._fill_king_mailing_from_extract", lambda *a, **k: 0)
    pin = _pin()
    county.answer(pin, "DOE JANE")
    record = _filing(pin, "DOE JANE")
    setattr(record, missing, None)
    job = county.run("probate", [record])
    assert tuple(_job(job)) == ("done", 0)
    assert _rows(job)[pin]["delivery_excluded_reason"] == "not_qualified"


def test_with_the_switch_off_nothing_changes(county, monkeypatch):
    monkeypatch.setattr(settings, "KING_STRICT_QUALIFICATION", False)
    pin = _pin()
    job = county.run("probate", [_filing(pin, "DOE JANE")])
    assert tuple(_job(job)) == ("done", 1)
    assert "qualification_policy" not in _rows(job)[pin]


def test_another_county_is_never_under_it(county):
    job = county.run("probate", [_filing(_pin(), "DOE JANE")], county="pierce")
    assert tuple(_job(job)) == ("done", 1)
    assert not evidence.applies("king", "code_violation") and not evidence.applies("king", "divorce")
    assert not evidence.applies("king", "probate", "TX")


def test_a_failed_check_fails_the_run_unbilled(county, monkeypatch):
    def _broken(*_a, **_k):
        raise OSError("unreadable")

    monkeypatch.setattr(evidence, "_write", _broken)
    status, billed = _job(county.run("probate", [_filing(_pin(), "DOE JANE")]))
    assert (status, billed or 0) == ("failed", 0)


def test_a_held_lead_is_delivered_and_billed_once_the_owner_is_known(county, monkeypatch):
    monkeypatch.setattr(late, "_after_delivery", dict)
    pin = _pin()
    job = county.run("probate", [_filing(pin, "DOE JANE")])
    assert _job(job).billed_count == 0
    county.answer(pin, "DOE JANE")
    assert late.deliver_completed_held_rows()["delivered"] == 0, "its own switch is off"
    monkeypatch.setattr(settings, "KING_STRICT_LATE_DELIVERY_ENABLED", True)
    assert late.deliver_completed_held_rows()["delivered"] == 1
    row = _rows(job)[pin]
    assert row["late_delivery"]["policy"] == "king_strict_v1" and "delivery_excluded_reason" not in row
    assert late.deliver_completed_held_rows()["delivered"] == 0


def test_a_run_stamped_before_the_switch_went_off_stays_under_it(county):
    job = county.run("probate", [_filing(_pin(), "DOE JANE")])
    with SyncSessionLocal() as s:
        user = s.execute(text("SELECT user_id::text FROM jobs WHERE id = :j"), {"j": job}).scalar()
        assert evidence.prepare_run(s, job, user, county="king", record_type="probate", enabled=False)
        s.rollback()


# ── what Codex found (2026-12-26) ───────────────────────────────────────────────────────


def _waiting_on(county, monkeypatch, record_type="pre_foreclosure"):
    """A lead held only for its mailing address, whose owner the county already confirmed."""
    monkeypatch.setattr(settings, "KING_STRICT_LATE_DELIVERY_ENABLED", True)
    pin = _pin()
    county.answer(pin, "DOE JANE")
    job = county.run(record_type, [_filing(pin, "DOE JANE", mailing=None)])
    assert tuple(_job(job)) == ("done", 0)
    with SyncSessionLocal() as s:
        s.execute(text("UPDATE results SET mailing_address = 'PO BOX 9, SEATTLE, WA 98101' WHERE job_id = :j"),
                  {"j": job})
        s.commit()
    return pin, job


def test_a_held_lead_whose_answer_expired_is_not_charged(county, monkeypatch):
    pin, _ = _waiting_on(county, monkeypatch)
    with SyncSessionLocal() as s:
        s.execute(text("UPDATE king_parcel_owners SET observed_at = now() - interval '31 days' WHERE parcel_id = :p"),
                  {"p": pin})
        s.commit()
    assert late.deliver_completed_held_rows()["delivered"] == 0
    county.answer(pin, "DOE JANE")
    assert late.deliver_completed_held_rows()["delivered"] == 1, "confirmed again, it is delivered"


def test_a_newer_answer_naming_somebody_else_is_never_missed(county, monkeypatch):
    pin, _ = _waiting_on(county, monkeypatch)
    monkeypatch.setattr(evidence, "refresh_held", lambda _sql: 0)  # its turn in the batch has not come
    county.answer(pin, "BUYER BRENDA")
    assert late.deliver_completed_held_rows()["delivered"] == 0


def test_an_answer_that_arrives_after_the_check_stops_the_charge(county, monkeypatch):
    """The last check is made under the lock, in the charge's own transaction."""
    pin, _ = _waiting_on(county, monkeypatch)
    real = evidence.judge_again

    def then_the_county_changes(ids):
        real(ids)
        county.answer(pin, "BUYER BRENDA")

    monkeypatch.setattr(evidence, "judge_again", then_the_county_changes)
    assert late.deliver_completed_held_rows()["delivered"] == 0


def test_when_the_answers_cannot_be_read_nothing_strict_is_charged(county, monkeypatch):
    _waiting_on(county, monkeypatch)

    def broken(_ids):
        raise RuntimeError("database gone")

    monkeypatch.setattr(evidence, "judge_again", broken)
    assert late.deliver_completed_held_rows()["delivered"] == 0


@pytest.mark.parametrize("strict_on, no_address_on, delivered", [(False, True, 0), (True, False, 1)])
def test_a_no_address_mark_answers_to_the_strict_switch(county, monkeypatch, strict_on, no_address_on, delivered):
    monkeypatch.setattr(settings, "KING_STRICT_LATE_DELIVERY_ENABLED", strict_on)
    monkeypatch.setattr(settings, "NO_ADDRESS_LATE_DELIVERY_ENABLED", no_address_on)
    pin = _pin()
    county.answer(pin, "DOE JANE")
    record = _filing(pin, "DOE JANE", mailing=None)
    situs, record.property_address = record.property_address, None
    job = county.run("probate", [record])
    assert _rows(job)[pin]["delivery_excluded_reason"] == "no_address"
    with SyncSessionLocal() as s:
        s.execute(text("UPDATE results SET property_address = :a, mailing_address = 'PO BOX 9, SEATTLE, WA' "
                       "WHERE job_id = :j"), {"a": situs, "j": job})
        s.commit()
    assert late.deliver_completed_held_rows()["delivered"] == delivered


def test_a_tax_lead_naming_a_former_taxpayer_is_held(county):
    pin = _pin()
    county.answer(pin, "BUYER BRENDA")
    record = _filing(pin, "DOE JANE", source="king_county_delinquent_taxes", delinquent_amount=4210.55,
                     bill_year=date.today().year)
    job = county.run("tax_delinquent", [record])
    assert tuple(_job(job)) == ("done", 0)
    assert _rows(job)[pin]["qualification_hold"]["reasons"] == ["owner_conflict"]


def test_a_lead_held_for_its_property_address_is_still_looked_up(county):
    from src.workers import property_recovery

    pin = _pin()
    county.answer(pin, "DOE JANE")
    record = _filing(pin, "DOE JANE", property_lookup_deferred=True)
    record.property_address = None
    job = county.run("probate", [record])
    with SyncSessionLocal() as s:
        pins = [r.pin for r in s.execute(text(property_recovery._CANDIDATE_PARCELS_SQL),
                                         {"max_attempts": 5, "batch": 10_000})]
    assert _rows(job)[pin]["delivery_excluded_reason"] == "not_qualified" and pin in pins
