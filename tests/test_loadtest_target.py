"""The load harness's target adapter (scripts/loadtest/target.py).

It must be impossible to aim the harness at production: no URL argument, one reviewed
staging pin, and a marker that the target's API and database must both show.
"""
from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

import httpx
import pytest
from psycopg2.extensions import parse_dsn
from sqlalchemy import delete
from sqlalchemy.engine import make_url

from src.db.models import CountyConnector

LOADTEST = Path(__file__).resolve().parents[1] / "scripts" / "loadtest"
_spec = importlib.util.spec_from_file_location("loadtest_target", LOADTEST / "target.py")
target = importlib.util.module_from_spec(_spec)
sys.modules["loadtest_target"] = target  # dataclasses look the module up by name
_spec.loader.exec_module(target)

MARKER = f"loadtest-{uuid.uuid4()}"
PIN = {"api": "https://bl-staging.example.test", "marker": MARKER,
       "db": {"host": "db.staging.example.test", "port": 5432, "user": "lt", "dbname": "postgres"}}


@pytest.fixture
def env(monkeypatch):
    for var in target._PG_REROUTE:
        monkeypatch.delenv(var, raising=False)
    for var in ("LOADTEST_BFF_SECRET", "LOADTEST_STAGING_BFF_SECRET", "LOADTEST_STAGING_PG_PASSWORD"):
        monkeypatch.setenv(var, uuid.uuid4().hex)
    monkeypatch.setenv("LOADTEST_STAGING_PG_CA", "ca.pem")
    return monkeypatch


def test_no_staging_target_is_approved_yet(env):
    assert target.STAGING is None  # approving one updates this test in the same review
    with pytest.raises(SystemExit, match="no staging target is approved"):
        target.resolve("staging")


def test_an_approved_pin_resolves_with_its_own_secrets_and_verified_tls(env):
    env.setattr(target, "STAGING", PIN)
    tgt = target.resolve("staging")
    dsn = parse_dsn(tgt.dsn)
    assert (tgt.api, tgt.marker, dsn["host"], dsn["sslmode"]) == (
        PIN["api"], MARKER, PIN["db"]["host"], "verify-full")
    assert tgt.bff_secret == os.environ["LOADTEST_STAGING_BFF_SECRET"]
    assert dsn["password"] not in repr(tgt) and tgt.bff_secret not in repr(tgt)


@pytest.mark.parametrize("api", [
    "https://api.bridgeleads.io", "https://API.BridgeLeads.io", "https://bridgeleads.io",
    "https://staging.bridgeleads.io", "https://api.bridgeleads.io.",
    "http://bl-staging.example.test", "https://bl-staging.example.test/",
    "https://bl-staging.example.test:8443", "https://x@bl-staging.example.test",
    "https://bl-staging.example.test/?u=1", "", "bl-staging.example.test",
])
def test_a_production_or_loose_url_is_refused_even_when_pinned(env, api):
    env.setattr(target, "STAGING", {**PIN, "api": api})
    with pytest.raises(SystemExit, match="refusing"):
        target.resolve("staging")


@pytest.mark.parametrize("change", [
    {"db": {**PIN["db"], "host": "db.bridgeleads.io"}},
    {"db": {**PIN["db"], "host": "db.bridgeleads.io,db.staging.example.test"}},
    {"db": {**PIN["db"], "host": "db.staging.example.test,db.bridgeleads.io"}},
    {"db": {**PIN["db"], "host": "/var/run/postgresql"}},
    {"db": {**PIN["db"], "host": ""}},
    {"marker": "king"}, {"marker": "loadtest-1"},
])
def test_a_production_database_or_weak_marker_is_refused(env, change):
    env.setattr(target, "STAGING", {**PIN, **change})
    with pytest.raises(SystemExit, match="refusing"):
        target.resolve("staging")


@pytest.mark.parametrize("var", target._PG_REROUTE)
@pytest.mark.parametrize("name", ["local", "staging"])
def test_a_libpq_variable_that_reroutes_the_database_is_refused(env, name, var):
    env.setattr(target, "STAGING", PIN)
    env.setenv(var, "elsewhere")
    with pytest.raises(SystemExit, match=var):
        target.resolve(name)


@pytest.mark.parametrize("url", [
    "https://api.bridgeleads.io/auth/register", "http://127.0.0.1:8101/x",
    "https://127.0.0.1:8100/x",
])
async def test_a_client_sends_nothing_to_another_origin(env, url):
    async with target.resolve("local").client(timeout=2) as client:
        with pytest.raises(SystemExit, match="refusing a request"):
            await client.get(url)
        # httpx treats a scheme-less URL as a path on the target
        assert client.build_request("GET", "//api.bridgeleads.io/x").url.host == "127.0.0.1"


def test_a_password_cannot_move_the_local_database():
    password = "x@db.bridgeleads.io:5432/postgres?host=db.bridgeleads.io#"
    dsn = parse_dsn(target.local_app_dsn(password))
    assert (dsn["host"], dsn["port"], dsn["dbname"]) == ("127.0.0.1", "55460", "bl_loadtest")
    assert (dsn["user"], dsn["password"]) == ("bridgeleads_app", password)


@pytest.fixture
async def marker_row(db):
    db.add(CountyConnector(county=MARKER, state="ZZ", record_types=[], scraper_class="none",
                           scraper_mode="manual", base_url="https://loadtest.invalid",
                           health_status="healthy", active=True))
    await db.commit()
    yield
    await db.execute(delete(CountyConnector).where(CountyConnector.county == MARKER))
    await db.commit()


def _test_dsn() -> str:
    url = make_url(os.environ["TEST_DATABASE_URL_SYNC"]).set(drivername="postgresql")
    return url.render_as_string(hide_password=False)


async def test_identity_is_proven_by_the_real_api_and_database(client, marker_row):
    await target.prove_identity(client, _test_dsn(), MARKER)


async def test_a_database_without_the_marker_is_refused(client):
    with pytest.raises(SystemExit, match="database does not hold"):
        await target.prove_identity(client, _test_dsn(), MARKER)


def test_verify_db_refuses_a_database_that_lost_its_marker(env, tmp_path):
    """The run was made on staging; the pinned host now leads to another database."""
    env.setitem(sys.modules, "target", target)
    spec = importlib.util.spec_from_file_location("loadtest_verify_db", LOADTEST / "verify_db.py")
    verify_db = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(verify_db)
    env.setattr(target, "resolve", lambda name: target.Target(name, PIN["api"], _test_dsn(), "x", MARKER))
    now = "2026-01-01T00:00:00+00:00"
    run = tmp_path / "signup-10.json"
    run.write_text(json.dumps({"target": "staging", "target_marker": MARKER, "scenario": "signup-10",
                               "created_user_ids": [], "started_at": now, "ended_at": now}))
    env.setattr(sys, "argv", ["verify_db.py", "--run", str(run)])
    with pytest.raises(SystemExit, match="database does not hold"):
        verify_db.main()


async def test_an_api_on_another_database_is_refused(marker_row):
    """The API answers, but from a database without the marker: production behind an alias."""
    async def other(request):
        return httpx.Response(200, json=[{"county": "king"}])

    async with httpx.AsyncClient(transport=httpx.MockTransport(other), base_url=PIN["api"]) as api:
        with pytest.raises(SystemExit, match="API does not serve"):
            await target.prove_identity(api, _test_dsn(), MARKER)


def _harness(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(  # noqa: S603 - our own interpreter and script
        [sys.executable, "-I", str(LOADTEST / "run.py"), *args], capture_output=True, text=True,
        timeout=60, check=False, env={k: v for k, v in os.environ.items() if not k.startswith("PG")})


@pytest.mark.parametrize("args", [
    ("--target", "staging", "--dry-run"),
    ("--target", "staging", "--scenario", "signup-100", "--out", "never-written"),
    ("--base", "https://api.bridgeleads.io", "--dry-run"),
    ("--target", "production", "--dry-run"),
])
def test_the_command_line_offers_no_way_to_another_target(args):
    ran = _harness(*args)
    assert ran.returncode != 0
    assert "no staging target is approved" in ran.stderr or "usage:" in ran.stderr
    assert not Path("never-written").exists()


def test_a_shard_takes_no_url_from_its_spec(tmp_path):
    spec = tmp_path / "spec.json"
    spec.write_text(json.dumps({"target": "staging", "base": "https://api.bridgeleads.io"}))
    ran = _harness("--shard-child", str(spec))
    assert ran.returncode != 0
    assert "no staging target is approved" in ran.stderr


def test_isolation_and_faults_stay_local():
    env = {**os.environ, "PYTHONPATH": str(LOADTEST)}
    code = ("import run; from types import SimpleNamespace as N\n"
            "run.refuse_local_only(N(scenario='fault-redis'), N(name='staging'))")
    ran = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True,  # noqa: S603
                         text=True, timeout=60, check=False)
    assert "runs on the local stack only" in ran.stderr
