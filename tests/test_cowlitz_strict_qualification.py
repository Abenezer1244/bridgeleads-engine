"""Cowlitz strict qualification, cowlitz_strict_v1: every type needs a parcel the Assessor
lists, its deed holder verified as the lead's party, a property address and a mailing address.

Real Postgres and the real scrape task; only network edges are replaced: the recorder, R2 and
the Assessor's parcel layer, which answers in the live layer's shape.
"""
from __future__ import annotations

import json
import random
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from src.api import lead_qualification as lq
from src.api.lead_actionability import withheld_sql
from src.api.lead_qualification import COWLITZ_STRICT_TYPES, POLICY_COWLITZ_STRICT
from src.config import settings
from src.db.models import CountyConnector, Job, NtsNotice, ScraperConfig
from src.db.session import SyncSessionLocal, system_sync_session
from src.scrapers import cowlitz_wa_tax_delinquent as assessor
from src.scrapers.base_scraper import ScrapedRecord
from src.utils.data_exporter import DataExporter
from src.workers import cowlitz_owner_evidence as evidence
from src.workers import tasks
from src.workers.tasks_helpers.dedup import sort_key_for
from tests.test_snohomish_strict_run import (  # noqa: F401 -- autouse teardown
    _cleanup,
    _job,
    _new_user,
)

PIN = "03110"
# Tax rows also pass the tax finalizer, which needs the Treasurer's own fields: covered by
# test_cowlitz_tax_delinquent.py and by the rule tests here.
_RUN_TYPES = [t for t in COWLITZ_STRICT_TYPES if t != "tax_delinquent"]


def _row(**over):
    party = over.get("party_name", "DOE JANE")
    ed = {lq.POLICY_KEY: POLICY_COWLITZ_STRICT, lq.POLICY_RECORD_TYPE_KEY: "probate",
          "owner_evidence": {"source": "cowlitz_assessor", "pin": PIN, "match": "verified",
                             "party_fp": lq.party_fingerprint(party)}, **over.pop("ed", {})}
    return {"party_name": party, "parcel_id": PIN, "property_address": "1 STRICT AVE",
            "mailing_address": "PO BOX 1, KELSO, WA", "enrichment_data": ed, **over}


def _ev(**over):
    return {"owner_evidence": {**_row()["enrichment_data"]["owner_evidence"], **over}}


CASES = [
    (_row(), [], "qualified"),
    (_row(parcel_id=" 03110 "), [], "qualified"),
    (_row(parcel_id="3110"), ["parcel_unresolved"], "not_qualified"),          # the leading zero is lost
    (_row(parcel_id="031100"), ["owner_pending"], "not_qualified"),            # evidence of another parcel
    (_row(parcel_id=None), ["parcel_unresolved"], "not_qualified"),
    (_row(ed=_ev(match="no_parcel")), ["parcel_unresolved"], "not_qualified"),
    (_row(ed={"owner_evidence": None}), ["owner_pending"], "not_qualified"),
    (_row(ed=_ev(match="different")), ["owner_conflict"], "needs_review"),
    (_row(ed=_ev(match="several")), ["owner_conflict"], "needs_review"),
    (_row(ed=_ev(match="absent")), ["owner_not_on_record"], "not_qualified"),
    (_row(ed=_ev(party_fp=lq.party_fingerprint("SOMEBODY ELSE"))), ["owner_pending"], "not_qualified"),
    (_row(ed=_ev(source="king_parcel_owners")), ["owner_pending"], "not_qualified"),
    (_row(party_name=None), ["missing_owner"], "not_qualified"),
    (_row(property_address=None), ["missing_property_address"], "not_qualified"),
    (_row(property_address="UNKNOWN"), ["missing_property_address"], "not_qualified"),
    (_row(mailing_address=""), ["mailing_unresolved"], "enrichment_pending"),
    (_row(mailing_address="", ed={"mailing_recovery_outcome": "none"}), ["mailing_unresolved"], "not_qualified"),
]


@pytest.mark.parametrize("row, reasons, state", CASES)
def test_each_reason_and_its_state(row, reasons, state):
    assert lq.qualification_reasons(row) == reasons
    assert lq.qualification_state(row) == state


def test_the_sql_and_python_rules_agree():
    """The named cases, and 600 random mixes of good and malformed values."""
    rng = random.Random(20261231)
    odd = [None, "", " ", "UNKNOWN", "(enrichment unavailable)", 5, True, [], {}, "\u00a0", "verified"]
    rows = [r for r, _, _ in CASES]
    for _ in range(600):
        row = _row()
        for field, good in (("party_name", ["DOE JANE", "ROE & SONS"]), ("property_address", ["1 A ST"]),
                            ("mailing_address", ["PO BOX 9"]),
                            ("parcel_id", [PIN, "WJ2811002", "wj2811002", "3110", "0311000000", "03110\t"])):
            if rng.random() < 0.35:
                row[field] = rng.choice(good + [v for v in odd if v is None or isinstance(v, str)])
        ev = dict(row["enrichment_data"]["owner_evidence"])
        for field in list(ev):
            if rng.random() < 0.12:
                ev[field] = rng.choice(odd)
        if rng.random() < 0.5:
            ev["party_fp"] = lq.party_fingerprint(row["party_name"])
            ev["pin"] = (row["parcel_id"] or "").strip()
        row["enrichment_data"]["owner_evidence"] = rng.choice([ev, ev, ev, ev, None, [], "x"])
        rows.append(row)
    with SyncSessionLocal() as s:
        got = s.execute(text(
            "SELECT t.n, " + lq.qualified_sql("t") + " AS ok FROM (SELECT x.*, NULL::numeric AS delinquent_amount, "
            "NULL::int AS delinquent_bill_year, NULL::date AS auction_date, NULL::text AS date_recorded "
            "FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(n int, party_name text, parcel_id text, "
            "property_address text, mailing_address text, enrichment_data json)) t ORDER BY t.n"),
            {"rows": json.dumps([{**r, "n": i} for i, r in enumerate(rows)])}).all()
    want = [lq.is_qualified(r) for r in rows]
    assert [(rows[i], w) for i, (r, w) in enumerate(zip(got, want, strict=True)) if r.ok != w] == []
    assert 50 < sum(want) < len(want) - 50, "the mix must hold both answers"


def test_the_deliverable_filing_of_a_group_is_elected():
    good = {**_row(), "id": "b"}
    bad = {**_row(ed={"owner_evidence": None}), "id": "a", "heirs": "MORE COMPLETE"}
    assert min([bad, good], key=sort_key_for("probate")) is good


@pytest.mark.parametrize("holders, party, match", [
    ({"DOE JANE A"}, "DOE JANE", "verified"),
    ({"DOE JOHN & JANE"}, "ROE ANN / DOE JOHN", "verified"),
    ({"ACME HOLDINGS LLC"}, "Acme Holdings, LLC", "verified"),
    ({"DOE FAMILY TRUST"}, "DOE FAMILY TRUST", "verified"),
    ({"DOE JANE LIVING TRUST"}, "DOE JANE", "different"),   # a trust in her name is for review, never assumed
    ({"STATE OF WASHINGTON"}, "DOE JANE", "different"),
    ({"BUYER BRENDA"}, "DOE JANE", "different"),
    ({"DOE MARY"}, "DOE JANE", "different"),          # a surname alone is not the person
    ({"DOE JANE", "BUYER BRENDA"}, "DOE JANE", "several"),
    ({""}, "DOE JANE", "absent"),
    (None, "DOE JANE", "no_parcel"),
])
def test_how_the_deed_holder_is_judged(holders, party, match):
    assert evidence.judge(holders, party) == match


# ── the Assessor's layer ────────────────────────────────────────────────────────────────


def _layer(monkeypatch, answers: dict[str, list[str | None]], **extra):
    asked: list[str] = []

    def get(_url, params=None, **_kw):
        asked.append(params["where"])
        found = [{"attributes": {"PARCNO": p, "DEED_HOLDER_NAME": n}}
                 for p, names in answers.items() if f"'{p}'" in params["where"] for n in names]
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {"features": found, **extra})

    monkeypatch.setattr(assessor, "safe_get", get)
    return asked


def test_every_parcel_asked_gets_its_own_answer(monkeypatch):
    many = [f"{i:05d}" for i in range(250)]
    asked = _layer(monkeypatch, {"00001": ["DOE JANE"], "00002": [None], "00003": ["A", "B", "A"]})
    got = assessor.read_deed_holders(many)
    assert len(asked) == 3 and list(got) == many
    assert (got["00001"], got["00002"], got["00003"], got["00004"]) == ({"DOE JANE"}, {""}, {"A", "B"}, None)
    assert assessor.fetch_deed_holders(["00001", "00002", "00003", "00004"]) == {"00001": "DOE JANE", "00002": ""}


@pytest.mark.parametrize("extra, match", [({"exceededTransferLimit": True}, "cut its answer short"),
                                          ({"error": {"code": 500}}, "did not answer")])
def test_an_incomplete_answer_is_never_a_missing_parcel(monkeypatch, extra, match):
    _layer(monkeypatch, {}, **extra)
    with pytest.raises(RuntimeError, match=match):
        assessor.read_deed_holders(["03110"])


# ── through the real scrape task ────────────────────────────────────────────────────────


def _pin() -> str:
    return "W" + f"{uuid.uuid4().int % 10**8:08d}"


@pytest.fixture
def county(monkeypatch):
    monkeypatch.setattr(settings, "COWLITZ_STRICT_QUALIFICATION", True)
    # Enrichment has nothing to add: each record carries the addresses the test gives it.
    from src.scrapers.enrichment import county_gis

    monkeypatch.setattr(county_gis, "batch_enrich_parcels_gis", lambda *a, **k: {})
    files: list[str] = []
    build = DataExporter.export

    def _export(self, *args, **kwargs):
        path = build(self, *args, **kwargs)
        files.append(Path(path).read_text("utf-8"))
        return path

    monkeypatch.setattr(DataExporter, "export", _export)
    notices: list[str] = []
    # The recorder's row is switched on by an operator, never by a migration: one for the test.
    with system_sync_session() as s:
        connector = CountyConnector(
            id=str(uuid.uuid4()), county="cowlitz", state="WA", record_types=_RUN_TYPES,
            scraper_class="src.scrapers.templates.laserfiche_weblink.LaserficheWebLinkScraper",
            base_url="https://www.cowlitzinfo.net/WLAudPublic/welcome.aspx?dbid=0&repo=CCIMAGES", active=True)
        s.add(connector)
        s.commit()
        connector_id = connector.id

    class County:
        def __init__(self):
            self.files, self.answers = files, {}
            self.asked = _layer(monkeypatch, self.answers)

        def notice(self):
            sale = date.today() + timedelta(days=60)
            n = NtsNotice(id=str(uuid.uuid4()), source="cowlitz_recorder", ts_number=f"REC-{uuid.uuid4().hex[:9]}",
                          auction_date=sale, county="cowlitz", state="WA")
            notices.append(n.id)
            with SyncSessionLocal() as s:
                s.add(n)
                s.commit()
                return {"notice_id": n.id, "ts_number": n.ts_number, "auction_date": sale.isoformat()}

        def user(self):
            with SyncSessionLocal() as s:
                user = _new_user(s, "cowlitz", datetime.now(UTC) - timedelta(days=10))
                s.commit()
                return user.id

        def run(self, record_type, records, *, user=None):
            if record_type == "trustee_sale":
                for record in records:
                    record.enrichment_data.setdefault("nts_source", self.notice())

            async def _portal(*_a, **_k):
                return records

            monkeypatch.setattr(tasks, "_run_scraper", _portal)
            user = user or self.user()
            with SyncSessionLocal() as s:
                config = ScraperConfig(
                    id=str(uuid.uuid4()), user_id=user, name="Cowlitz strict", county="cowlitz", state="WA",
                    record_type=record_type, fields=["party_name"], enrichment=[], active=True,
                    schedule={"frequency": "manual"}, deliver={"format": "csv", "emails": []})
                s.add(config)
                s.flush()
                job = Job(id=str(uuid.uuid4()), user_id=user, scraper_config_id=config.id,
                          status="pending", trigger="manual")
                s.add(job)
                s.commit()
                job_id = job.id
            tasks.run_scrape_job.apply(args=[job_id])
            return job_id

    yield County()
    with system_sync_session() as s:
        s.execute(text("DELETE FROM county_connectors WHERE id = CAST(:i AS uuid)"), {"i": connector_id})
        s.commit()
    with SyncSessionLocal() as s:
        s.execute(text("UPDATE results SET nts_notice_id = NULL WHERE nts_notice_id::text = ANY(:n)"), {"n": notices})
        s.execute(text("DELETE FROM nts_notices WHERE id::text = ANY(:n)"), {"n": notices})
        s.commit()


def _filing(pin, party, **over):
    n = uuid.uuid4().int % 10**6
    rec = ScrapedRecord(
        date_recorded="12/01/2026", party_name=party, parcel_id=pin, property_address=f"{n} STRICT AVE",
        mailing_address="PO BOX 1, KELSO, WA 98626", raw_html_hash=uuid.uuid4().hex, doc_type="Affidavit Lack of Probate",
        enrichment_data={"instrument_number": f"{n}", "source": "laserfiche_weblink"})
    for field, value in over.items():
        setattr(rec, field, value)
    return rec


def _rows(job_id):
    with SyncSessionLocal() as s:
        return {r.parcel_id: json.loads(r.ed) | {"_withheld": r.withheld} for r in s.execute(text(
            f"SELECT r.parcel_id, r.enrichment_data::text AS ed, {withheld_sql('r')} AS withheld "  # noqa: S608
            "FROM results r WHERE r.job_id = :j"), {"j": job_id})}


def _used(user):
    with SyncSessionLocal() as s:
        return s.execute(text("SELECT records_used FROM users WHERE id = :u"), {"u": user}).scalar_one()


@pytest.mark.parametrize("record_type", _RUN_TYPES)
def test_only_the_verified_lead_is_delivered_and_billed(county, record_type):
    pins = [_pin() for _ in range(7)]
    good, sold, blank, unknown, two, no_situs, no_mail = pins
    county.answers.update({good: ["DOE JANE A"], sold: ["BUYER BRENDA"], blank: [None],
                           two: ["DOE JANE", "BUYER BRENDA"], no_situs: ["DOE JANE"], no_mail: ["DOE JANE"]})
    user = county.user()
    job = county.run(record_type, [_filing(p, "DOE JANE") for p in pins[:5]]
                     + [_filing(no_situs, "DOE JANE", property_address=None),
                        _filing(no_mail, "DOE JANE", mailing_address=None)], user=user)
    assert tuple(_job(job)) == ("done", 1) and _used(user) == 1
    rows = _rows(job)
    assert {r["qualification_policy"] for r in rows.values()} == {POLICY_COWLITZ_STRICT}
    held = {p: (rows[p].get("qualification_hold") or {}).get("reasons") for p in pins}
    assert held == {good: None, sold: ["owner_conflict"], blank: ["owner_not_on_record"],
                    unknown: ["parcel_unresolved"], two: ["owner_conflict"],
                    no_situs: ["missing_property_address"], no_mail: ["mailing_unresolved"]}
    assert [p for p in pins if not rows[p]["_withheld"]] == [good]
    exported = county.files[-1]
    assert good in exported and not any(p in exported for p in pins[1:])
    assert "BUYER" not in json.dumps([r["owner_evidence"] for r in rows.values()]), "no owner name is kept"
    with SyncSessionLocal() as s:
        lines = s.execute(text("SELECT message FROM job_logs WHERE job_id = :j AND message LIKE '% held back: %'"),
                           {"j": job}).scalars().all()
    assert len(lines) == 1, lines
    assert lines[0].startswith("6 records held back: not delivered and not billed") and "\u2014" not in lines[0]


def test_with_the_switch_off_nothing_changes_and_the_assessor_is_not_asked(county, monkeypatch):
    monkeypatch.setattr(settings, "COWLITZ_STRICT_QUALIFICATION", False)
    pin = _pin()
    job = county.run("probate", [_filing(pin, "DOE JANE")])
    assert tuple(_job(job)) == ("done", 1) and county.asked == []
    assert "qualification_policy" not in _rows(job)[pin]


@pytest.mark.parametrize("strict", [False, True])
@pytest.mark.parametrize("record_type", ["probate", "pre_foreclosure"])
def test_a_filing_with_no_parcel_is_kept_held_and_never_billed(county, monkeypatch, record_type, strict):
    monkeypatch.setattr(settings, "COWLITZ_STRICT_QUALIFICATION", strict)
    pin, user = _pin(), county.user()
    county.answers[pin] = ["DOE JANE"]
    bare = _filing(None, "ROE MARY", property_address=None, mailing_address=None)
    bare.enrichment_data.update(recording_apn_lookup="unindexed", recording_section="23-9-4W")
    job = county.run(record_type, [_filing(pin, "DOE JANE"), bare], user=user)
    assert tuple(_job(job)) == ("done", 1) and _used(user) == 1
    rows = _rows(job)
    assert rows[None]["_withheld"] and rows[None]["recording_section"] == "23-9-4W"
    assert "ROE MARY" not in county.files[-1]
    with SyncSessionLocal() as s:
        found = s.execute(text("SELECT records_found FROM jobs WHERE id = :j"), {"j": job}).scalar_one()
    assert found == 2, "the held filing is counted in what the run found"


def test_a_lead_billed_before_the_rule_is_unchanged_and_never_billed_again(county, monkeypatch):
    monkeypatch.setattr(settings, "COWLITZ_STRICT_QUALIFICATION", False)
    pin, user = _pin(), county.user()
    record = {"property_address": "7 OLD ST"}
    first = county.run("probate", [_filing(pin, "DOE JANE", **record)], user=user)
    before = _rows(first)
    assert _used(user) == 1
    monkeypatch.setattr(settings, "COWLITZ_STRICT_QUALIFICATION", True)
    for holder in ("BUYER BRENDA", "DOE JANE"):          # held or qualified, it is the same lead
        county.answers[pin] = [holder]
        again = county.run("probate", [_filing(pin, "DOE JANE", **record)], user=user)
        assert (_job(again).status, _job(again).billed_count or 0) == ("done", 0)
    assert _used(user) == 1 and _rows(first) == before and not before[pin]["_withheld"]


def test_a_held_lead_is_delivered_and_billed_once_by_a_later_complete_run(county):
    pin, user = _pin(), county.user()
    county.answers[pin] = ["DOE JANE"]
    record = {"property_address": "9 LATER ST"}
    held = county.run("pre_foreclosure", [_filing(pin, "DOE JANE", mailing_address=None, **record)], user=user)
    assert _job(held).billed_count == 0
    later = county.run("pre_foreclosure", [_filing(pin, "DOE JANE", **record)], user=user)
    assert _job(later).billed_count == 1 and _used(user) == 1
    third = county.run("pre_foreclosure", [_filing(pin, "DOE JANE", **record)], user=user)
    assert (_job(third).billed_count or 0) == 0 and _used(user) == 1


def test_a_copy_of_a_held_lead_is_held_not_already_delivered(county):
    pin, user = _pin(), county.user()
    county.answers[pin] = ["BUYER BRENDA"]
    record = {"property_address": "11 COPY ST"}
    county.run("pre_foreclosure", [_filing(pin, "DOE JANE", **record)], user=user)
    again = county.run("pre_foreclosure", [_filing(pin, "DOE JANE", **record)], user=user)
    assert _used(user) == 0 and _rows(again)[pin]["delivery_excluded_reason"] == "not_qualified"


@pytest.mark.parametrize("enabled", [True, False])
def test_an_assessor_that_does_not_answer(county, monkeypatch, enabled):
    """Under the rule the run fails unbilled; with the switch off it is not asked at all."""
    monkeypatch.setattr(settings, "COWLITZ_STRICT_QUALIFICATION", enabled)

    def _down(*_a, **_k):
        raise OSError("unreachable")

    monkeypatch.setattr(assessor, "safe_get", _down)
    job = _job(county.run("probate", [_filing(_pin(), "DOE JANE")]))
    assert (job.status, job.billed_count or 0) == (("failed", 0) if enabled else ("done", 1))


def test_other_counties_and_types_are_never_under_it():
    assert evidence.applies(" Cowlitz ", "probate", "wa")
    for county_, rtype, state in (("king", "probate", "WA"), ("cowlitz", "probate", "OR"),
                                  ("cowlitz", "divorce", "WA"), ("cowlitz", "code_violation", "WA")):
        assert not evidence.applies(county_, rtype, state)
