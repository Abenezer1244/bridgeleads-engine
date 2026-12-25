"""An API-started run (jobs.trigger = API_TRIGGER) only scrapes (P3c-2a).

No worker path emails, webhooks or dialer-pushes its leads or buys contact lookups for
them automatically, whatever its scraper's settings say: run completion, late delivery,
the dialer sweep, the skip-trace enqueue and the operator backfill. Each test runs the
production code against the real test DB with a manual-trigger twin as the control.
Tracerfy is never reached (the dispatcher never runs); the email and webhook sends and
the county portal are recorded at their Celery/portal seam, as the existing worker
tests do.
"""
from __future__ import annotations

import importlib.util
import sys
import uuid
from pathlib import Path

import pytest
from celery.exceptions import SoftTimeLimitExceeded
from sqlalchemy import text

import src.privacy.authorize as authorize_mod
import src.workers.webhook_delivery as wd
from src.config import settings
from src.config.constants import API_TRIGGER
from src.db.models import Job, ScraperConfig
from src.db.session import SyncSessionLocal
from src.privacy.authorize import build_snapshot
from src.workers import cv_late_delivery as late
from src.workers import delivery, tasks
from src.workers.scheduler_helpers import dialer
from src.workers.tasks_helpers.enrich import _enqueue_skip_trace_rows
from tests.test_cv_late_delivery import _held, _held_row
from tests.test_job_degradations_wiring import make_job  # noqa: F401 -- fixture
from tests.test_privacy_authorize import _keyring  # noqa: F401 -- autouse keyring
from tests.test_privacy_dialer_push import _job as _dialer_job

_HOOK = "https://hooks.example.test/run-done"


@pytest.fixture
def lookups_on(monkeypatch):
    monkeypatch.setattr(settings, "SKIP_TRACE_ENABLED", True)
    monkeypatch.setattr(settings, "TRACERFY_API_TOKEN", "test-token-not-real")
    monkeypatch.setattr(settings, "CV_LATE_DELIVERY_ENABLED", True, raising=False)


def _as_api(job_id: str) -> None:
    with SyncSessionLocal() as s:
        s.execute(text("UPDATE jobs SET trigger = :t WHERE id = :j"), {"t": API_TRIGGER, "j": job_id})
        s.commit()


# ── run completion (the whole production task) ────────────────────────────────

def _with_side_effects(job_id: str) -> None:
    with SyncSessionLocal() as s:
        cfg_id = s.get(Job, job_id).scraper_config_id
        s.execute(text(
            "UPDATE scraper_configs SET skip_trace_enabled = true, deliver = CAST(:d AS json) "
            "WHERE id = :c"),
            {"c": cfg_id, "d": f'{{"emails": ["owner@test.bridgeleads.io"], '
                               f'"webhook_url": "{_HOOK}", "webhook_secret": "s"}}'})
        s.commit()


def test_an_api_run_completes_without_email_webhook_or_lookups(make_job, lookups_on, monkeypatch):  # noqa: F811
    emails, hooks, lookups = [], [], []
    monkeypatch.setattr(settings, "API_BASE_URL", "https://api.test.bridgeleads.io", raising=False)
    monkeypatch.setattr(delivery.deliver_job_email, "delay", lambda **kw: emails.append(kw))
    monkeypatch.setattr(wd.deliver_job_webhook, "delay", lambda *a, **kw: hooks.append(a))
    real = tasks._enqueue_skip_trace_rows

    def _recorded(db, job, *a, **kw):
        outcome = real(db, job, *a, **kw)
        lookups.append((job.id, outcome))
        return outcome
    monkeypatch.setattr(tasks, "_enqueue_skip_trace_rows", _recorded)

    manual, api = make_job(), make_job()
    for jid in (manual, api):
        _with_side_effects(jid)
    _as_api(api)
    for jid in (manual, api):
        assert tasks.run_scrape_job.apply(args=[jid]).successful()

    with SyncSessionLocal() as s:
        status = dict(s.execute(text("SELECT id::text, status FROM jobs WHERE id IN (:a, :b)"),
                                {"a": manual, "b": api}).all())
        queued = dict(s.execute(text(
            "SELECT job_id::text, count(*) FROM pending_skip_trace_rows "
            "WHERE job_id IN (:a, :b) GROUP BY job_id"), {"a": manual, "b": api}).all())
        logs = [m for (m,) in s.execute(text(
            "SELECT message FROM job_logs WHERE job_id = :j"), {"j": api}).all()]
    assert status == {manual: "done", api: "done"}
    # The control: the same settings make a manual run email, webhook and look up.
    assert [e["job_id"] for e in emails] == [manual] and [h[0] for h in hooks] == [manual]
    assert dict(lookups)[manual] == "done" and queued.get(manual, 0) > 0
    # The API run: none of it.
    assert dict(lookups)[api] == "config_off" and queued.get(api, 0) == 0
    assert any("Started through the API" in m for m in logs)


def test_the_enqueue_refuses_an_api_job_before_anything_else(lookups_on):
    job = Job(id=str(uuid.uuid4()), trigger=API_TRIGGER)
    config = ScraperConfig(skip_trace_enabled=True)
    assert _enqueue_skip_trace_rows(None, job, None, job.id, config) == "config_off"


# ── late delivery ─────────────────────────────────────────────────────────────

async def _late_run(db, user, trigger: str) -> str:
    cfg = ScraperConfig(
        id=str(uuid.uuid4()), user_id=user.id, name="King code violations", county="king",
        state="WA", record_type="code_violation", fields=["party_name", "parcel_id"],
        enrichment=[], schedule={"frequency": "manual"}, skip_trace_enabled=True,
        deliver={"emails": [], "dialer_webhook_url": "https://dialer.example/hook",
                 "dialer_webhook_secret": "s"})
    db.add(cfg)
    await db.commit()
    job_id = str(uuid.uuid4())
    db.add(Job(id=job_id, user_id=user.id, scraper_config_id=cfg.id, status="done",
               trigger=trigger, record_count=0, billed_count=0))
    await db.commit()
    return job_id


async def _late_flags(db, rid):
    return (await db.execute(text(
        "SELECT enrichment_data::jsonb->'late_delivery'->>'contacts', "
        "enrichment_data::jsonb->'late_delivery'->>'dialer', "
        "enrichment_data::jsonb ? 'late_delivery' FROM results WHERE id = :i"),
        {"i": rid})).one()


@pytest.mark.asyncio
async def test_a_late_lead_of_an_api_run_asks_no_contacts_and_no_dialer(db, business_user,
                                                                        lookups_on):
    manual = await _late_run(db, business_user, "manual")
    api = await _late_run(db, business_user, API_TRIGGER)
    situs = {"property_city": "SEATTLE", "property_state": "WA", "property_zip": "98118"}
    m_row = await _held_row(db, business_user, manual, _held(**situs))
    a_row = await _held_row(db, business_user, api, _held(property_address="77 API ST", **situs))

    stats = late.deliver_completed_held_rows()
    assert stats["delivered"] == 2

    contacts, dialer_flag, released = await _late_flags(db, m_row)
    assert released and contacts == "requested" and dialer_flag is not None  # the control
    contacts, dialer_flag, released = await _late_flags(db, a_row)
    assert released and contacts is None and dialer_flag is None
    queued = set((await db.execute(text(
        "SELECT job_id::text FROM pending_skip_trace_rows WHERE job_id IN (:a, :b)"),
        {"a": manual, "b": api})).scalars())
    assert queued == {manual}


@pytest.mark.asyncio
async def test_pending_late_work_of_an_api_run_is_never_picked_up(db, business_user):
    """Flags left by an older worker: the contacts and dialer queues still skip them."""
    from src.db.models import Result
    ids = {}
    for trigger in ("manual", API_TRIGGER):
        job = await _late_run(db, business_user, trigger)
        rid = str(uuid.uuid4())
        db.add(Result(id=rid, job_id=job, user_id=business_user.id, is_duplicate=False,
                      property_address="1 FLAG ST", dedup_hash=uuid.uuid4().hex,
                      enrichment_data={"late_delivery": {
                          "delivered_at": "2026-06-01T12:00:00+00:00",
                          "contacts": late.CONTACTS_PENDING, "dialer": late.DIALER_PENDING}}))
        await db.commit()
        ids[trigger] = job
    contacts = {r.job_id for r in (await db.execute(
        text(late._CONTACTS_PENDING_SQL), {"limit": 1000})).all()}
    dialers = {r.job_id for r in (await db.execute(
        text(late._DIALER_PENDING_SQL), {"limit": 1000})).all()}
    assert ids["manual"] in contacts and ids["manual"] in dialers  # the control
    assert ids[API_TRIGGER] not in contacts and ids[API_TRIGGER] not in dialers


# ── dialer sweep ──────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_the_dialer_sweep_never_picks_an_api_run(db, business_user, monkeypatch):
    sent: list[str] = []
    monkeypatch.setattr(wd.deliver_dialer_push, "delay", lambda job_id, **kw: sent.append(job_id))
    monkeypatch.setattr(authorize_mod, "load_rule_snapshot", lambda db: build_snapshot([]))
    manual, _, _ = await _dialer_job(db, business_user, ("DOE JANE", "9876543210"))
    api, _, _ = await _dialer_job(db, business_user, ("ROE JOHN", "9876543211"))
    _as_api(api)

    dialer._dialer_push_sweep_impl()

    db.expire_all()
    pushed = dict((await db.execute(text(
        "SELECT id::text, dialer_pushed_at IS NOT NULL FROM jobs WHERE id IN (:a, :b)"),
        {"a": manual, "b": api})).all())
    assert pushed == {manual: True, api: False}
    assert manual in sent and api not in sent


# ── operator backfill ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_the_operator_backfill_skips_an_api_run(db, business_user, lookups_on, monkeypatch,
                                                      capsys):
    path = Path(__file__).resolve().parents[1] / "scripts" / "backfill_skip_trace_jobs.py"
    spec = importlib.util.spec_from_file_location("backfill_skip_trace_jobs", path)
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    monkeypatch.setattr(script, "_tracerfy_balance", lambda: 0)  # never reaches Tracerfy
    manual = await _late_run(db, business_user, "manual")
    api = await _late_run(db, business_user, API_TRIGGER)
    monkeypatch.setattr(sys, "argv", ["backfill", "--jobs", f"{manual},{api}"])  # dry run

    assert script.main() == 0
    out = capsys.readouterr().out
    assert f"{api[:8]:10} skipped: started through the API" in out
    assert f"{manual[:8]:10} skipped" not in out and manual[:8] in out


def test_a_run_killed_right_after_done_is_still_delivered_once(make_job, monkeypatch):  # noqa: F811
    """Billed and done, then the worker dies before queueing anything: the sweep does it."""
    emails, hooks = [], []
    monkeypatch.setattr(settings, "API_BASE_URL", "https://api.test.bridgeleads.io", raising=False)
    monkeypatch.setattr(delivery.deliver_job_email, "delay", lambda **kw: emails.append(kw["job_id"]))
    monkeypatch.setattr(wd.deliver_job_webhook, "delay", lambda *a, **kw: hooks.append(a[0]))

    def due(job_id):
        with SyncSessionLocal() as s:
            return s.execute(text("SELECT status, delivery_due_at FROM jobs WHERE id = :j"),
                             {"j": job_id}).one()

    killed, clean, api = make_job(), make_job(), make_job()
    for jid in (killed, clean, api):
        _with_side_effects(jid)
    _as_api(api)
    with monkeypatch.context() as m:
        def die(*args):
            raise SoftTimeLimitExceeded()
        m.setattr(tasks, "_announce_done", die)
        tasks.run_scrape_job.apply(args=[killed])
    assert due(killed).status == "done" and due(killed).delivery_due_at is not None
    for jid in (clean, api):
        assert tasks.run_scrape_job.apply(args=[jid]).successful()
        assert tuple(due(jid)) == ("done", None)
    assert emails == hooks == [clean]

    assert tasks.queue_missed_deliveries() == 0, "its worker may still be at it"
    with SyncSessionLocal() as s:
        s.execute(text("UPDATE jobs SET delivery_due_at = now() WHERE id = :j"), {"j": killed})
        s.commit()
    assert tasks.queue_missed_deliveries() == 1
    assert emails == hooks == [clean, killed]
    assert due(killed).delivery_due_at is None
    assert tasks.queue_missed_deliveries() == 0


def test_a_channel_the_broker_refused_is_queued_later_and_the_other_only_once(make_job, monkeypatch):  # noqa: F811
    emails, hooks = [], []
    monkeypatch.setattr(settings, "API_BASE_URL", "https://api.test.bridgeleads.io", raising=False)
    monkeypatch.setattr(delivery.deliver_job_email, "delay", lambda **kw: emails.append(kw["job_id"]))
    job_id = make_job()
    _with_side_effects(job_id)

    def owed():
        with SyncSessionLocal() as s:
            return s.execute(text("SELECT delivery_channels FROM jobs WHERE id = :j"), {"j": job_id}).scalar()

    def refused(*a, **kw):
        raise ConnectionError("broker down")

    def sweep():
        with SyncSessionLocal() as s:
            s.execute(text("UPDATE jobs SET delivery_due_at = now() WHERE id = :j "
                           "AND delivery_due_at IS NOT NULL"), {"j": job_id})
            s.commit()
        return tasks.queue_missed_deliveries()

    monkeypatch.setattr(wd.deliver_job_webhook, "delay", refused)
    assert tasks.run_scrape_job.apply(args=[job_id]).successful()
    assert (emails, owed()) == ([job_id], ["webhook"])
    assert sweep() == 1 and owed() == ["webhook"]
    monkeypatch.setattr(wd.deliver_job_webhook, "delay", lambda *a, **kw: hooks.append(a[0]))
    assert sweep() == 1
    assert (emails, hooks, owed()) == ([job_id], [job_id], [])
    assert sweep() == 0
    with SyncSessionLocal() as s:
        told = s.execute(text("SELECT count(*) FROM job_logs WHERE job_id = :j "
                              "AND message LIKE 'Webhook queue unavailable%'"), {"j": job_id}).scalar()
    assert told == 1


async def test_a_job_on_another_accounts_scraper_delivers_to_nobody(
        db, starter_user, business_user, monkeypatch):
    """Not reachable through the API; the database does not rule it out."""
    from src.workers.tasks_helpers.status import delivery_snapshot

    cfg = ScraperConfig(id=str(uuid.uuid4()), user_id=business_user.id, name="theirs", county="king",
                        state="WA", record_type="probate", fields=["party_name"], enrichment=[],
                        schedule={"frequency": "manual"}, deliver={"emails": ["them@test.bridgeleads.io"]})
    db.add(cfg)
    await db.commit()
    with SyncSessionLocal() as s:
        assert delivery_snapshot(s, cfg.id, business_user.id)[0]["emails"]
        assert delivery_snapshot(s, cfg.id, starter_user.id) == ({}, 0, "starter")
