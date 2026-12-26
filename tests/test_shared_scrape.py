"""Shared scrapes: one county visit a day per question, and nobody can tell the difference.

Whole-run tests drive the production task on the real test DB and Redis, as in
tests/test_job_degradations_wiring.py. Replaced: the county portal and R2 (external) and,
where a rule must be active, the rule snapshot. Synthetic people only.
"""
from __future__ import annotations

# ruff: noqa: F811 -- make_job is a fixture imported from the wiring tests
import asyncio
import uuid
from datetime import datetime, timedelta

import pytest
from celery.exceptions import SoftTimeLimitExceeded
from sqlalchemy import text

import src.privacy.authorize as authorize_mod
from src.config import settings
from src.db.models import Job, ScraperConfig
from src.db.session import SyncSessionLocal
from src.privacy import keys
from src.privacy.authorize import RuleSnapshotError, build_snapshot
from src.scrapers.base_scraper import ScrapedRecord
from src.workers import shared_scrape, tasks
from src.workers.tasks_helpers import enrich
from tests.test_job_degradations_wiring import _apply, make_job  # noqa: F401 -- fixture
from tests.test_privacy_authorize import _history, _keyring  # noqa: F401 -- autouse keyring

_PARCEL = "1234567890"


class _Scraper:
    pass


@pytest.fixture(autouse=True)
def _on(monkeypatch):
    monkeypatch.setenv("RAILWAY_GIT_COMMIT_SHA", "abc123")
    yield
    with SyncSessionLocal() as s:
        s.execute(text("DELETE FROM shared_scrapes"))
        s.commit()


def _today() -> datetime:
    return datetime.now(shared_scrape._PACIFIC)


def _date(days_ago: int) -> str:
    return (_today() - timedelta(days=days_ago)).strftime("%m/%d/%Y")


def _share(monkeypatch, county="king", **over):
    monkeypatch.setattr(settings, "SHARED_SCRAPE_TYPES", f" wa:{county}:probate ,WA:x:y")
    kw = {"state": "WA", "county": county, "record_type": "probate", "doc_types": None,
          "date_from": _date(90), "date_to": _date(0), "range_mode": "rolling_90",
          "scraper_class": _Scraper} | over
    return shared_scrape.key_for(**kw)


def _rec(**over) -> ScrapedRecord:
    return ScrapedRecord(**{
        "date_recorded": _date(3), "party_name": "DOE JANE", "doc_type": "Probate",
        "parcel_id": _PARCEL, "property_zip": "98101", "property_state": "WA",
        "raw_html_hash": "a" * 32,
        "enrichment_data": {"n": 1.5, "list": [1, None], "u": "é"}} | over)


def _rules(monkeypatch, *states, county="king") -> None:
    anchor = keys.property_anchor_value(_PARCEL, county, "WA")
    snapshot = build_snapshot(_history(list(states), anchor=("property", anchor)))
    monkeypatch.setattr(authorize_mod, "load_rule_snapshot", lambda db: snapshot)


def _count() -> int:
    with SyncSessionLocal() as s:
        return s.execute(text("SELECT count(*) FROM shared_scrapes")).scalar_one()


# ── the question ─────────────────────────────────────────────────────────────

def test_the_same_question_has_the_same_key_and_any_difference_changes_it(monkeypatch):
    base = _share(monkeypatch)
    assert base.key == _share(monkeypatch, state="wa").key
    other = [_share(monkeypatch, doc_types=[]), _share(monkeypatch, doc_types=["nod"]),
             _share(monkeypatch, date_from=_date(30)), _share(monkeypatch, date_to=_date(7)),
             _share(monkeypatch, scraper_class=type("Other", (), {}))]
    monkeypatch.setenv("RAILWAY_GIT_COMMIT_SHA", "def456")
    other.append(_share(monkeypatch))
    assert len({base.key, *(o.key for o in other)}) == 7


def test_no_key_when_off_unlisted_unversioned_or_not_a_rolling_window(monkeypatch):
    assert _share(monkeypatch, record_type="divorce") is None
    assert _share(monkeypatch, range_mode="since_last_run") is None
    monkeypatch.delenv("RAILWAY_GIT_COMMIT_SHA")
    assert _share(monkeypatch) is None
    monkeypatch.setenv("RAILWAY_GIT_COMMIT_SHA", "abc")
    assert _share(monkeypatch)
    assert _share(monkeypatch, range_mode="custom") is None
    assert _share(monkeypatch, date_from=_date(91)) is None
    assert type(settings).model_fields["SHARED_SCRAPE_TYPES"].default == ""


# ── the copy ─────────────────────────────────────────────────────────────────

def test_a_copy_comes_back_exactly_in_order(monkeypatch):
    share = _share(monkeypatch)
    records = [_rec(party_name=n) for n in ("B", "A", "C")]
    assert shared_scrape.load(share) is None
    assert shared_scrape.save(share, records, complete=True)
    assert shared_scrape.load(share) == records
    assert shared_scrape.load(_share(monkeypatch, date_to=_date(7))) is None


# Built when the test runs, not at collection: a date computed before Pacific midnight
# and a share key computed after it would disagree about "today".
@pytest.mark.parametrize("records,complete", [
    (lambda: [_rec()], False),
    (lambda: [], True),
    (lambda: [_rec(), _rec(date_recorded=None)], True),
    (lambda: [_rec(date_recorded="13/45/2026")], True),
    (lambda: [_rec(date_recorded=_date(91))], True),
    (lambda: [_rec(date_recorded=_date(-1))], True),
    (lambda: [_rec(enrichment_data={"d": datetime.now()})], True),   # not JSON
    (lambda: [_rec(enrichment_data={1: "a"})], True),                # JSON, but not the same back
])
def test_a_doubtful_scrape_is_not_kept(monkeypatch, records, complete):
    share = _share(monkeypatch)
    assert shared_scrape.save(share, records(), complete=complete) is False
    assert _count() == 0


def test_the_first_copy_wins_until_it_expires(monkeypatch):
    share = _share(monkeypatch)
    assert shared_scrape.save(share, [_rec(party_name="FIRST")], complete=True)
    assert not shared_scrape.save(share, [_rec(party_name="SECOND")], complete=True)
    with SyncSessionLocal() as s:
        within = s.execute(text(
            "SELECT expires_at <= :m AND expires_at <= now() + interval '12 hours' "
            "FROM shared_scrapes"), {"m": share.midnight}).scalar_one()
        s.execute(text("UPDATE shared_scrapes SET expires_at = now() - interval '1 second'"))
        s.commit()
    assert within
    assert shared_scrape.load(share) is None
    assert shared_scrape.save(share, [_rec(party_name="SECOND")], complete=True)
    assert shared_scrape.load(share)[0].party_name == "SECOND"


def test_a_scrape_that_ends_after_midnight_is_not_kept(monkeypatch):
    from dataclasses import replace

    share = replace(_share(monkeypatch), midnight=_today() - timedelta(seconds=1))
    assert not shared_scrape.save(share, [_rec()], complete=True)


def test_an_unhealthy_source_is_not_kept(monkeypatch, make_job):
    county = _county(make_job())
    share = _share(monkeypatch, county=county)
    with SyncSessionLocal() as s:
        s.execute(text("UPDATE county_connectors SET health_status = 'degraded' "
                       "WHERE county = :c"), {"c": county})
        s.commit()
    assert not shared_scrape.save(share, [_rec()], complete=True)


# ── privacy ──────────────────────────────────────────────────────────────────

def test_a_scrape_naming_a_protected_person_is_not_kept(monkeypatch):
    share = _share(monkeypatch)
    _rules(monkeypatch, "pending", "active")
    assert not shared_scrape.save(share, [_rec(), _rec(party_name="SMITH JOHN")], complete=True)
    assert shared_scrape.save(share, [_rec()], complete=True)   # DOE JANE is someone else


def test_a_new_rule_makes_every_older_copy_unreadable_then_deletes_it(monkeypatch):
    share = _share(monkeypatch)
    assert shared_scrape.save(share, [_rec(party_name="SMITH JOHN")], complete=True)
    shared_scrape.purge_stale()
    assert _count() == 1 and shared_scrape.load(share)
    _rules(monkeypatch, "pending", "active")
    assert shared_scrape.load(share) is None
    shared_scrape.purge_stale()
    assert _count() == 0


def test_the_erasure_tick_deletes_stale_copies_with_sharing_switched_off(monkeypatch):
    from src.workers.privacy_erasure import drive_privacy_erasures

    assert shared_scrape.save(_share(monkeypatch), [_rec()], complete=True)
    with SyncSessionLocal() as s:
        s.execute(text("UPDATE shared_scrapes SET expires_at = now() - interval '1 second'"))
        s.commit()
    monkeypatch.setattr(settings, "SHARED_SCRAPE_TYPES", "")
    drive_privacy_erasures()
    assert _count() == 0


def test_a_rule_that_activates_while_a_save_is_checking_stops_it(monkeypatch):
    share = _share(monkeypatch)
    anchor = keys.property_anchor_value("other", "king", "WA") or keys.property_anchor_value(
        "9999999999", "king", "WA")
    after = build_snapshot(_history(["pending", "active"], anchor=("property", anchor)))
    answers = [build_snapshot(_history(["pending"])), after]
    monkeypatch.setattr(authorize_mod, "load_rule_snapshot", lambda db: answers.pop(0))
    assert not shared_scrape.save(share, [_rec()], complete=True) and answers == []


def test_unreadable_rules_keep_nothing_and_read_nothing(monkeypatch):
    share = _share(monkeypatch)
    assert shared_scrape.save(share, [_rec()], complete=True)

    def _broken(db):
        raise RuleSnapshotError("no")

    monkeypatch.setattr(authorize_mod, "load_rule_snapshot", _broken)
    assert shared_scrape.load(share) is None
    assert not shared_scrape.save(share, [_rec()], complete=True)
    shared_scrape.purge_stale()                      # and the privacy tick goes on
    assert shared_scrape.load(share) is None and _count() == 1
    with SyncSessionLocal() as s:
        s.execute(text("UPDATE shared_scrapes SET expires_at = now() - interval '1 second'"))
        s.commit()
    shared_scrape.purge_stale()
    assert _count() == 0                             # expired: gone all the same


def _activate(s) -> None:
    """A real rule row turning active, as privacy_activate_rule inserts it."""
    request = s.execute(text(
        "INSERT INTO privacy_requests (kind, channel, deadline_at) VALUES "
        "('opt_out', 'web', now() + interval '45 days') RETURNING id")).scalar_one()
    for r in _history(["pending", "active"]):
        s.execute(text(
            "INSERT INTO privacy_suppressions (id, rule_id, request_id, anchor_kind, "
            "anchor_hmac, subject_kind, subject_hmac, scope, key_version, "
            "normalization_version, state, created_at, actor_user_id) VALUES (:id, :rule_id, "
            ":req, :anchor_kind, :anchor_hmac, :subject_kind, :subject_hmac, :scope, "
            ":key_version, :normalization_version, :state, :created_at, gen_random_uuid())"),
            {**r, "req": request})


def test_an_activating_rule_deletes_every_copy_and_locks_saves_out_until_it_commits(monkeypatch):
    share = _share(monkeypatch)
    assert shared_scrape.save(share, [_rec()], complete=True)
    with SyncSessionLocal() as s:
        _activate(s)
        assert s.execute(text("SELECT count(*) FROM shared_scrapes")).scalar_one() == 0
        assert not shared_scrape.save(_share(monkeypatch, date_to=_date(1)),
                                      [_rec()], complete=True)
        s.rollback()                                 # the rule table is append-only
    assert _count() == 1


def test_a_failed_cleanup_never_stops_the_privacy_tick(monkeypatch):
    import src.db.session as db_session
    from src.workers import privacy_erasure

    real, calls = db_session.system_sync_session, []

    def _first_fails():
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("no such table")
        return real()

    monkeypatch.setattr(db_session, "system_sync_session", _first_fails)
    assert "phases" in privacy_erasure.drive_privacy_erasures()


def test_a_save_never_waits_for_the_lock(monkeypatch):
    share = _share(monkeypatch)
    with SyncSessionLocal() as s:
        s.execute(shared_scrape._LOCK_SQL, {"k": shared_scrape._LOCK_KEY})
        assert not shared_scrape.save(share, [_rec()], complete=True)
        s.rollback()
    assert shared_scrape.save(share, [_rec()], complete=True)


def test_a_time_limit_hidden_in_a_rule_error_still_escapes(monkeypatch):
    share = _share(monkeypatch)

    def _limit(db):
        raise RuleSnapshotError("wrapped") from SoftTimeLimitExceeded()

    assert shared_scrape.save(share, [_rec()], complete=True)
    monkeypatch.setattr(authorize_mod, "load_rule_snapshot", _limit)
    for call in (lambda: shared_scrape.load(share),
                 lambda: shared_scrape.save(share, [_rec()], complete=True),
                 shared_scrape.purge_stale):
        with pytest.raises(SoftTimeLimitExceeded):
            call()


def test_the_table_is_closed_to_everyone_but_the_system_role():
    with SyncSessionLocal() as s:
        assert s.execute(text("SELECT relrowsecurity FROM pg_class "
                              "WHERE oid = 'shared_scrapes'::regclass")).scalar_one()
        roles = {r for (r,) in s.execute(text(
            "SELECT rolname FROM pg_roles r WHERE NOT rolsuper AND "
            "has_table_privilege(r.oid, 'shared_scrapes', 'SELECT') "
            "AND NOT pg_has_role(r.oid, 'pg_read_all_data', 'USAGE')"))}
        assert roles <= {"bridgeleads_system"}
        assert {p for (p,) in s.execute(text(
            "SELECT policyname FROM pg_policies WHERE tablename = 'shared_scrapes'"))
            } <= {"shared_scrapes_system"}


# ── the scraper's word ───────────────────────────────────────────────────────

@pytest.mark.parametrize("complete,warnings,expected", [
    (True, (), True), (True, ["one source failed"], False), (False, (), False), ("yes", (), False),
])
def test_only_a_proven_warning_free_scrape_counts_as_complete(
    monkeypatch, complete, warnings, expected,
):
    class Portal:
        on_progress = on_stage = None
        scrape_warnings, scrape_complete = warnings, complete

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return None

        async def scrape(self, *_):
            return []

    monkeypatch.setattr(enrich, "_publish_log", lambda *a, **k: None)
    outcome: dict = {}
    asyncio.run(enrich._run_scraper(Portal, "a", "b", None, "j", outcome=outcome))
    assert outcome == {"complete": expected, "covered_to": None}


_INST_0, _INST_1 = "202608240000", "202608240001"


@pytest.mark.parametrize("marker,pages,failed_details,gis,edit,complete", [
    ("3", 1, 0, {}, None, True),
    ("4", 1, 0, {}, None, False),                                    # a row short
    ("unknown", 1, 0, {}, None, False),
    ("6", 2, 0, {}, None, False),                                    # the same page twice
    ("3", 1, 1, {}, None, False),
    ("3", 1, 0, {"county_unreached": ["x"]}, None, False),
    ("3", 1, 0, {"statewide_unreached": 1}, None, False),
    ("3", 1, 0, {}, ("08/24/2026", "no date"), False),               # unreadable rows
    ("3", 1, 0, {}, ("08/24/2026", "13/24/2026"), False),
    ("3", 1, 0, {}, ("08/24/2026", "02/30/2026", "SMITH JANE", "BIG BANK LLC"), False),
    ("3", 1, 0, {}, ("08/24/2026", "", "SMITH JANE", "BIG BANK LLC"), False),
    ("3", 1, 0, {}, ("[R] QUALITY LOAN SERVICE CORP (+) [E] SMITH JANE", "[E]"), False),
    ("3", 1, 0, {}, (_INST_1, _INST_0, "JANE", "JOHN"), False),      # two leads, one instrument
    ("3", 1, 0, {}, (_INST_1, "none"), False),                       # a lead with none
    ("3", 1, 0, {}, ("SMITH JANE", "BIG BANK LLC"), True),           # no person: our own drop
])
async def test_pierce_vouches_only_for_a_whole_result(
    monkeypatch, marker, pages, failed_details, gis, edit, complete,
):
    from bs4 import BeautifulSoup

    from src.scrapers import pierce_wa_probate as arms
    from tests.test_pierce_arms_small_result_page import _page

    s = arms.PierceWAPreForeclosureScraper()

    async def _none(*_a, **_k):
        return None

    left = [pages]

    async def _more():
        left[0] -= 1
        return left[0] > 0

    async def _soup():
        html = str(_page(3))
        if edit:
            row = html.index(_INST_1)
            head, body = html[:html.rindex("<tr>", 0, row)], html[html.rindex("<tr>", 0, row):]
            end = body.index("</tr>")
            row = body[:end]
            for old, new in zip(edit[::2], edit[1::2], strict=True):
                assert old in row
                row = row.replace(old, new)
            html = head + row + body[end:]
        return BeautifulSoup(html, "html.parser")

    async def _details(records):
        for r in records:
            r.parcel_id = "0123456789"
        s._detail_failures = failed_details

    def _gis(*_a, stats, **_k):
        assert "statewide_unreached" in stats   # seeded: the fallback reports only if asked
        stats.update(gis)
        return {}

    for name in ("_accept_disclaimer", "navigate", "_return_to_first_page", "polite_delay"):
        monkeypatch.setattr(s, name, _none)

    async def _search(*_a):
        s._record_count = marker

    monkeypatch.setattr(s, "_fill_search_form", _search)
    monkeypatch.setattr(s, "get_soup_async", _soup)
    monkeypatch.setattr(s, "_go_to_next_page", _more)
    monkeypatch.setattr(s, "_fetch_parcels_from_detail", _details)
    monkeypatch.setattr(arms, "batch_enrich_parcels_gis", _gis)
    records = await s.scrape("08/01/2026", "08/31/2026")
    assert records and s.scrape_complete is complete


@pytest.mark.parametrize("cells,failures", [
    ("<th>Parcel Id:</th><td>0123456789</td>", 0), ("<th>Parcel Id:</th><td> </td>", 0),
    ("<th>Parcel Id:</th><td>012-345</td>", 1), ("<th>Section:</th><td>4</td>", 1),
    ("<th>Parcel Id:</th>", 1), ("<th hidden>Parcel Id:</th><td></td>", 1),
])
async def test_pierce_counts_a_parcel_it_could_not_read(cells, failures):
    """A blank "Parcel Id:" is an answer; a missing or odd one is not."""
    from playwright.async_api import async_playwright

    from src.scrapers.pierce_wa_probate import PierceWAProbateScraper
    from tests import test_pierce_arms_parcel_pass as arms_page

    html = arms_page._results().replace("<th>Parcel Id:</th><td>0123456789</td>", cells)
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        try:
            s = PierceWAProbateScraper()
            s.page = await browser.new_page()
            await s.page.set_content(html)
            await s._fetch_parcels_from_detail([arms_page._record()])
        finally:
            await browser.close()
    assert s._detail_failures == failures


@pytest.mark.parametrize("status,body,failed", [
    (200, {"features": []}, 0), (500, {}, 1), (200, {"error": {"code": 400}}, 1),
    (200, {"features": [], "exceededTransferLimit": True}, 1), (200, None, 1),
    (200, {}, 1), (200, {"features": None}, 1),
])
def test_a_failed_statewide_lookup_is_reported(monkeypatch, status, body, failed):
    from src.scrapers.enrichment import county_gis

    class Answer:
        status_code = status

        def json(self):
            if body is None:
                raise ValueError("not json")
            return body

    monkeypatch.setattr(county_gis, "safe_get", lambda *a, **k: Answer())
    stats: dict = {}
    county_gis._batch_query_wa_statewide(["0123456789"], "pierce", stats)
    assert stats.get("statewide_unreached", 0) == failed


# ── the whole run ────────────────────────────────────────────────────────────

def _county(job_id: str) -> str:
    with SyncSessionLocal() as s:
        return s.execute(text(
            "SELECT c.county FROM jobs j JOIN scraper_configs c ON c.id = j.scraper_config_id "
            "WHERE j.id = :j"), {"j": job_id}).scalar_one()


def _move(job_id: str, county: str) -> None:
    """Another customer's job, asking about the same county."""
    with SyncSessionLocal() as s:
        job = s.get(Job, job_id)
        s.get(ScraperConfig, job.scraper_config_id).county = county
        s.commit()


def _portal(monkeypatch, visits: list, *, complete=True) -> None:
    seed = uuid.uuid4().hex[:24]

    async def _scrape(*_a, outcome=None, **_k):
        visits.append(1)
        if outcome is not None:
            outcome["complete"] = complete
        return [_rec(party_name=name, parcel_id=parcel, raw_html_hash=f"{seed}{i:08d}",
                     property_address=f"{i} Share Ave, Seattle, WA",
                     mailing_address=f"{i} Share Ave, Seattle, WA")
                for i, (name, parcel) in enumerate(
                    (("DOE JANE", "5555555555"), ("SMITH JOHN", _PARCEL)))]

    monkeypatch.setattr(tasks, "_run_scraper", _scrape)


def _result(job_id: str):
    with SyncSessionLocal() as s:
        job = s.execute(text(
            "SELECT status, records_found, billed_count, breakdown_new, "
            "breakdown_already_delivered FROM jobs WHERE id = :j"), {"j": job_id}).one()
        rows = s.execute(text(
            "SELECT date_recorded, party_name, heirs, legal_description, doc_type, parcel_id, "
            "property_address, mailing_address, property_city, property_state, property_zip, "
            "enrichment_data::text, raw_html_hash, source_fingerprint, dedup_hash, is_duplicate, "
            "property_key, (user_id = (SELECT user_id FROM jobs WHERE id = :j)) AS own "
            "FROM results WHERE job_id = :j ORDER BY raw_html_hash"), {"j": job_id}).all()
    return tuple(job), [tuple(r) for r in rows]


def test_a_second_customer_gets_the_same_leads_and_charge_without_a_visit(
    make_job, redis_client, monkeypatch,
):
    direct, first, second = make_job(), make_job(), make_job()
    county = _county(direct)
    for job in (first, second):
        _move(job, county)
    visits: list = []
    _portal(monkeypatch, visits)
    _apply(direct)                                        # switched off
    assert len(visits) == 1 and _count() == 0
    monkeypatch.setattr(settings, "SHARED_SCRAPE_TYPES", f"WA:{county}:probate")
    _apply(first)
    assert len(visits) == 2 and _count() == 1             # visited, and kept
    _apply(second)
    assert len(visits) == 2                               # no visit
    expected = _result(direct)
    assert expected[0] == ("done", 2, 2, 2, 0) and len(expected[1]) == 2
    assert _result(first) == _result(second) == expected

    again = make_job.again(second)                        # the same customer, again
    _apply(again)
    assert len(visits) == 2
    assert _result(again)[0] == ("done", 2, 0, 0, 2)      # already delivered: not charged


def test_an_incomplete_scrape_is_delivered_but_not_shared(make_job, redis_client, monkeypatch):
    first, second = make_job(), make_job()
    county = _county(first)
    _move(second, county)
    monkeypatch.setattr(settings, "SHARED_SCRAPE_TYPES", f"WA:{county}:probate")
    visits: list = []
    _portal(monkeypatch, visits, complete=False)
    for job in (first, second):
        _apply(job)
        assert _result(job)[0][0] == "done"
    assert len(visits) == 2 and _count() == 0


def test_a_rule_activated_after_the_copy_hides_the_person_from_the_next_customer(
    make_job, redis_client, monkeypatch,
):
    first, second = make_job(), make_job()
    county = _county(first)
    _move(second, county)
    monkeypatch.setattr(settings, "SHARED_SCRAPE_TYPES", f"WA:{county}:probate")
    visits: list = []
    _portal(monkeypatch, visits)
    _apply(first)
    assert _count() == 1
    _rules(monkeypatch, "pending", "active", county=county)
    _apply(second)
    assert len(visits) == 2                               # the old copy was not used
    assert [r[1] for r in _result(second)[1]] == ["DOE JANE"]
