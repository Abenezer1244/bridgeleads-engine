"""A batch Tracerfy finished is collected even if its webhook never arrives. Real
Postgres and the real dispatcher entry point; the Tracerfy list and the Celery publish
are replaced, so nothing leaves the process."""
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from src.db.models import SkipTraceQueue
from src.scrapers.enrichment import skip_trace
from src.workers import skip_trace_dispatcher as disp
from src.workers import tracerfy_ingest

CSV = "https://tracerfy.example/x.csv"


@pytest.fixture
def ingested(monkeypatch):
    ids = []
    monkeypatch.setattr(tracerfy_ingest.ingest_tracerfy_batch, "delay",
                        lambda **kw: ids.append(kw["queue_id"]))
    return ids


@pytest.fixture
def tracerfy(monkeypatch):
    """Tracerfy's queue list; counts the calls."""
    state = {"queues": [], "calls": 0}

    def fetch(*a, **k):
        state["calls"] += 1
        if isinstance(state["queues"], Exception):
            raise state["queues"]
        return state["queues"]

    monkeypatch.setattr(skip_trace, "fetch_queues", fetch)
    return state


@pytest.fixture
def alerts(monkeypatch):
    sent = []
    monkeypatch.setattr("src.workers.ops_alerts.send_ops_alert",
                        lambda *a, **k: sent.append(a) or True)
    return sent


async def _queue(db, user, *, minutes, **over) -> int:
    qid = uuid.uuid4().int % 1_000_000_000
    db.add(SkipTraceQueue(tracerfy_queue_id=qid, user_id=user.id, trace_type="normal",
                          status=over.get("status", "pending"), rows_uploaded=1, rows_sent=1,
                          download_url=over.get("download_url"),
                          submitted_at=datetime.now(UTC) - timedelta(minutes=minutes)))
    await db.commit()
    return qid


def _done(qid):
    return {"id": qid, "pending": False, "download_url": CSV}


async def test_a_finished_batch_with_no_webhook_is_ingested(db, starter_user, ingested,
                                                            tracerfy, alerts):
    lost = await _queue(db, starter_user, minutes=31)
    running = await _queue(db, starter_user, minutes=31)
    no_link = await _queue(db, starter_user, minutes=31)
    await _queue(db, starter_user, minutes=31)  # unknown to Tracerfy
    recent = await _queue(db, starter_user, minutes=5)
    done = await _queue(db, starter_user, minutes=31, status="completed")
    tracerfy["queues"] = [
        _done(lost), {"id": running, "pending": True}, _done(recent), _done(done),
        {"id": no_link, "pending": False, "download_url": None}, _done(999_999_999_999),
        "not a queue", _done(["not an id"])]
    disp._recover_completed_queues()
    assert ingested == [lost] and tracerfy["calls"] == 1 and alerts == []


async def test_nothing_overdue_asks_tracerfy_nothing(db, starter_user, ingested, tracerfy):
    await _queue(db, starter_user, minutes=5)
    await _queue(db, starter_user, minutes=90, download_url=CSV)  # the redrive sweep's
    disp._recover_completed_queues()
    assert (ingested, tracerfy["calls"]) == ([], 0)


async def test_tracerfy_down_is_not_fatal_and_a_day_old_batch_pages_ops(
    db, starter_user, ingested, tracerfy, alerts,
):
    await _queue(db, starter_user, minutes=60)
    old = await _queue(db, starter_user, minutes=25 * 60)
    tracerfy["queues"] = skip_trace.TracerfyError("down")
    disp._recover_completed_queues()
    assert ingested == [] and len(alerts) == 1
    assert str(old) in alerts[0][3] and alerts[0][3].startswith("1 Tracerfy")


async def test_a_broker_failure_costs_neither_the_other_batches_nor_the_alert(
    db, starter_user, tracerfy, alerts, monkeypatch,
):
    qids = [await _queue(db, starter_user, minutes=25 * 60) for _ in range(2)]
    tracerfy["queues"] = [_done(q) for q in qids]
    tried = []

    def down(**kw):
        tried.append(kw["queue_id"])
        raise ConnectionError("broker down")

    monkeypatch.setattr(tracerfy_ingest.ingest_tracerfy_batch, "delay", down)
    disp._recover_completed_queues()
    assert sorted(tried) == sorted(qids) and len(alerts) == 1


@pytest.mark.parametrize("tick", ["daily cap", "raises"])
async def test_the_dispatcher_recovers_however_its_tick_ends(
    db, starter_user, ingested, tracerfy, monkeypatch, tick,
):
    from src.config import settings

    qid = await _queue(db, starter_user, minutes=31)
    tracerfy["queues"] = [_done(qid)]
    monkeypatch.setattr(settings, "SKIP_TRACE_ENABLED", True)
    monkeypatch.setattr(settings, "TRACERFY_API_TOKEN", "local-test-only")
    monkeypatch.setattr(disp, "_admit_tick", lambda: True)

    def run():
        if tick == "raises":
            raise RuntimeError("tick failed")
        return {"skipped": "daily_cap"}

    monkeypatch.setattr(disp, "_dispatch_tick", run)
    if tick == "raises":
        with pytest.raises(RuntimeError, match="tick failed"):
            disp.dispatch_pending_skip_trace()
    else:
        assert disp.dispatch_pending_skip_trace() == {"skipped": "daily_cap"}
    assert ingested == [qid]
