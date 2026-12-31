"""The load harness's judges (compare.py, failures.py, verify_db.py) must fail a bad run.

Each test hands a judge one run's rows: a healthy run passes, and the same run with one
defect does not. The rows have the shape run.py records.
"""
from __future__ import annotations

import importlib.util
import json
import os
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg2
import pytest
from sqlalchemy.engine import make_url

from src.db.models import User, UserSession
from src.utils.crypto import blind_index

LOADTEST = Path(__file__).resolve().parents[1] / "scripts" / "loadtest"


def _load(name: str):
    sys.path.insert(0, str(LOADTEST))  # they import their sibling target.py by name
    try:
        spec = importlib.util.spec_from_file_location(f"loadtest_{name}_gates", LOADTEST / f"{name}.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(str(LOADTEST))
    return module


compare, failures, verify_db, run = (_load(n) for n in ("compare", "failures", "verify_db", "run"))


# --- compare.py --thresholds -------------------------------------------------------------

def _rows(op: str, n: int, status, ms: float = 20.0) -> list[dict]:
    return [{"op": op, "status": status, "ms": ms, "t": i * 0.01} for i in range(n)]


def test_probes_answered_before_the_burst_measured_nothing(tmp_path):
    rows = [{**r, "t": r["t"] + 1.0} for r in _rows("signup", 100, 201)] + _rows("health-probe", 20, 200)
    assert _judge(tmp_path, "signup-100", rows)


def _healthy(scenario: str) -> list[dict]:
    rows = _rows("signup", 100, 201) + _rows("health-probe", 20, 200)
    if scenario == "mix":
        rows += _rows("login", 50, 200) + [{**r, "path": "/jobs"} for r in _rows("dashboard", 500, 200)]
    return rows


def _judge(tmp_path, scenario: str, rows: list[dict], ids: list[str] | None = None) -> list[str]:
    ids = ids if ids is not None else [str(uuid.uuid4()) for _ in range(100)]
    result = {"requested": 100, "created_user_ids": ids, "rows": rows}
    result["summary"] = run.summarize(result)
    (tmp_path / f"{scenario}.json").write_text(json.dumps(result))
    s = compare.load(tmp_path)[scenario]
    return [desc for name, desc, ok in compare.THRESHOLDS if name == scenario and not ok(s)]


@pytest.mark.parametrize("scenario", ["signup-100", "mix"])
def test_a_healthy_run_passes_every_threshold(tmp_path, scenario):
    assert _judge(tmp_path, scenario, _healthy(scenario)) == []


@pytest.mark.parametrize("op,status", [
    ("dashboard", 401), ("dashboard", 429), ("login", 401), ("login", 429), ("signup", 429),
    ("dashboard", 500), ("dashboard", "503:auth-busy"), ("dashboard", "EXC:ReadTimeout"), ("health-probe", 404),
])
def test_one_refused_request_fails_the_mix(tmp_path, op, status):
    rows = _healthy("mix")
    next(r for r in rows if r["op"] == op)["status"] = status
    assert _judge(tmp_path, "mix", rows)


def test_fast_health_failures_fail_the_signup_burst(tmp_path):
    rows = _rows("signup", 100, 201) + _rows("health-probe", 20, 503, ms=1.0)
    assert _judge(tmp_path, "signup-100", rows)


@pytest.mark.parametrize("op,keep", [("login", 1), ("login", 0), ("dashboard", 1), ("dashboard", 0),
                                     ("health-probe", 0)])
def test_a_mix_that_did_not_send_its_load_fails(tmp_path, op, keep):
    rows = [r for r in _healthy("mix") if r["op"] != op] + [r for r in _healthy("mix") if r["op"] == op][:keep]
    assert _judge(tmp_path, "mix", rows)


@pytest.mark.parametrize("scenario", ["signup-100", "mix"])
def test_two_signups_returning_one_account_are_not_a_hundred_accounts(tmp_path, scenario):
    ids = [str(uuid.uuid4()) for _ in range(99)]
    assert _judge(tmp_path, scenario, _healthy(scenario), ids + ids[:1])


# --- failures.py verdict -----------------------------------------------------------------

DOWN, UP, END = 10.0, 40.0, 120.0
REFUSED = "503:Authentication service temporarily unavailable. Please try again shortly."
LOCKED = "503:Service temporarily unavailable"
RECON = dict.fromkeys(("acked_missing", "acked_no_session", "duplicates", "login_failed", "retry_mismatch",
                       "refused_but_created"), 0)


def _row(op, t, status=200, ms=50.0):
    row = {"op": op, "t": t, "ms": ms, "status": status}
    if str(status).startswith("5"):
        row.update(has_ref=True, leak=False, retry_after="3")
    return row


def _outage(during, first_good: float = UP) -> list[dict]:
    """One read of each route, a signup, a login and a probe a second; `during` gives the
    rows of each second of the fault, and answers are good again from first_good on."""
    rows = []
    for t in range(int(END)):
        if DOWN <= t < UP:
            rows += during(t)
        elif t < DOWN or t >= first_good:
            rows += [_row(op, t) for op in ("read/jobs", "read/scrapers", "signup", "login", "ready")]
    return rows


def _verdict(name: str, rows: list[dict]) -> dict:
    fault = failures.Fault(name, "", None)
    fault.started = fault.down = DOWN
    fault.ended = UP
    if name == "fault-lock":
        fault.info.update(lock_waiters_max=5, api_lock_timeout_ms=2000)
    return failures.verdict(name, rows, fault, END, dict(RECON))


def _refused(t):
    return [_row("read/jobs", t, REFUSED)]


def test_redis_outage_that_fails_closed_passes():
    assert _verdict("fault-redis", _outage(_refused))["problems"] == []


@pytest.mark.parametrize("status", ["EXC:ReadTimeout", "EXC:ConnectError", 500, 429, LOCKED])
def test_an_answer_that_is_not_the_revocation_refusal_does_not_show_fail_closed(status):
    out = _verdict("fault-redis", _outage(lambda t: [_row("read/jobs", t, status)]))
    assert any("fail-closed not shown" in p for p in out["problems"])


def test_a_read_that_succeeds_with_redis_down_still_fails():
    out = _verdict("fault-redis", _outage(lambda t: _refused(t) + ([_row("read/jobs", t)] if t == 20 else [])))
    assert any("succeeded with Redis down" in p for p in out["problems"])


@pytest.mark.parametrize("late_s,ok", [(59.9, True), (60.04, False), (70.0, False)])
def test_the_first_success_must_come_within_the_recovery_limit(late_s, ok):
    # nothing fails after the fault, so only the time of the first good answer shows the gap
    rows = _outage(_refused, first_good=END)
    rows.append(_row("read/jobs", UP + late_s - 0.05))
    rows += [_row(op, END - 5) for op in ("read/jobs", "signup", "login", "ready")]
    problems = _verdict("fault-redis", rows)["problems"]
    assert problems == [] if ok else any("first read succeeded" in p for p in problems)


def test_logins_still_failing_past_the_limit_are_not_a_recovery():
    # the reads are fine at once and the last 15 s are clean: only the logins show it
    rows = _outage(_refused) + [_row("login", UP + 60.0 + k / 10, LOCKED, 500.0) for k in range(3)]
    assert any("still failing" in p for p in _verdict("fault-redis", rows)["problems"])


def test_a_failure_arriving_just_past_the_recovery_limit_is_not_rounded_away():
    rows = _outage(_refused) + [_row("read/jobs", UP + 60.0, REFUSED, ms=40.0)]
    assert any("still failing" in p for p in _verdict("fault-redis", rows)["problems"])


def _lock_run(jobs) -> dict:
    return _verdict("fault-lock", _outage(lambda t: jobs(t) + [_row("read/scrapers", t)]))


def test_jobs_reads_that_get_the_lock_refusal_pass():
    # the last ones are answered after the release: too young at the release to be judged
    out = _lock_run(lambda t: [_row("read/jobs", t, *((LOCKED, 2400.0) if t < UP - 3 else (200, 3500.0)))])
    assert out["problems"] == []
    assert out["lock"]["jobs_overdue"] == 0


def test_jobs_reads_that_hang_past_the_release_fail():
    # half get the refusal, half wait for the lock to go away: the timeout is not working for them
    out = _lock_run(lambda t: [_row("read/jobs", t, *((LOCKED, 2400.0) if t % 2 else (200, (UP - t) * 1000 + 500)))])
    assert out["lock"]["jobs_overdue"] > 0
    assert any("lock-timeout 503" in p for p in out["problems"])


def test_one_refusal_among_reads_too_young_to_judge_is_not_evidence():
    out = _lock_run(lambda t: [_row("read/jobs", t, LOCKED, 2400.0)] if t == 20 else
                    [_row("read/jobs", t + k / 10, 200, 7000.0) for k in range(9)] if t == 35 else [])
    assert any("lock-timeout 503" in p for p in out["problems"])


# --- verify_db.py ------------------------------------------------------------------------

@pytest.fixture
async def account(db):
    """A signup as the API leaves it: a trial whose quota window is the trial, one session."""
    now = datetime.now(UTC)
    user = User(email=f"{uuid.uuid4().hex}@test.bridgeleads.io", password_hash="x", plan="pro",  # noqa: S106
                records_limit=500, created_at=now, trial_ends_at=now + timedelta(days=7),
                quota_period_end=now + timedelta(days=7))
    user.email_hmac = blind_index(user.email)
    db.add(user)
    await db.flush()
    db.add(UserSession(id=uuid.uuid4().hex, user_id=user.id))
    await db.commit()
    return str(user.id), now


def _verify(created, seeded, start, end) -> list[str]:
    url = make_url(os.environ["TEST_DATABASE_URL_SYNC"]).set(drivername="postgresql")
    conn = psycopg2.connect(url.render_as_string(hide_password=False))
    try:
        with conn, conn.cursor() as cur:
            return verify_db.check(cur, created, seeded, start.isoformat(), end.isoformat())
    finally:
        conn.close()


async def test_verify_db_accepts_an_account_the_run_created(account):
    uid, made = account
    assert _verify([uid], [], made - timedelta(seconds=1), made + timedelta(seconds=1)) == []


@pytest.mark.parametrize("created,seeded", [(2, 0), (1, 1)])
async def test_verify_db_reports_an_account_returned_twice(account, created, seeded):
    uid, made = account
    problems = _verify([uid] * created, [uid] * seeded, made - timedelta(seconds=1), made + timedelta(seconds=1))
    assert len(problems) == 1 and "more than once" in problems[0]


async def test_verify_db_reports_an_account_older_than_the_run(account):
    """A signup answered with somebody's existing, untouched trial."""
    uid, made = account
    problems = _verify([uid], [], made + timedelta(minutes=1), made + timedelta(minutes=2))
    assert len(problems) == 1 and "not during the run" in problems[0]


@pytest.mark.parametrize("name", ["fault-postgres", "fault-exhaust"])
def test_a_database_fault_nobody_read_through_is_not_evidence(name):
    def down(t):
        return [_row("read/jobs", t, "503:Service temporarily unavailable")]

    assert _verdict(name, _outage(down))["verdict"] == "PASS"
    out = _verdict(name, _outage(lambda t: down(t) if t == DOWN else []))
    assert out["verdict"] == "INVALID" and any("while the fault was in effect" in p for p in out["problems"])


def test_two_traffic_signups_answered_with_one_account_fail_the_tier():
    gate = dict(compare.TIER_GATES)["every signup that got a 201 is an account of its own"]
    rows = [{"op": "signup", "status": s} for s in (201, 201, "503:auth-busy")]

    def ok(created, seeded=("s1",)):
        return gate({"rows": rows, "created_user_ids": created, "seeded_user_ids": list(seeded)}, None, None, None)

    assert ok(["a", "b"])
    assert not ok(["a", "a"]) and not ok(["a", "s1"]) and not ok(["a"])
