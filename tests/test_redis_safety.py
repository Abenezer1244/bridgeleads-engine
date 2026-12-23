"""The test-Redis guard (tests/_redis_safety.py), on the suite's real Redis.

FLUSHDB runs before every test. These pin what it may reach: a dedicated local
TEST_REDIS_URL, and never the database REDIS_URL names.
"""
from __future__ import annotations

import os
import socket
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlsplit

import pytest

from src.config import settings
from tests._redis_safety import CELERY_REDIRECT_VARS, enforce_test_redis
from tests.conftest import TEST_REDIS_URL

REPO = Path(__file__).resolve().parents[1]
APP = "redis://127.0.0.1:6379/0"
SECRET = "fake-redis-password-for-leak-checks"


@pytest.fixture
def guard_env(monkeypatch):
    """An app REDIS_URL and a good TEST_REDIS_URL. monkeypatch restores the suite's
    own pinned values afterwards, including the REDIS_URL the guard writes."""
    monkeypatch.setenv("REDIS_URL", APP)
    monkeypatch.setenv("TEST_REDIS_URL", "redis://127.0.0.1:6379/15")
    for name in CELERY_REDIRECT_VARS:
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


@pytest.mark.parametrize("url", [
    "redis://127.0.0.1:6379/15", "redis://localhost:6379/1", "redis://[::1]:6379/1",
    f"redis://:{SECRET}@127.0.0.1:6379/15", f"redis://user:{SECRET}@localhost:6379/2",
])
def test_a_dedicated_local_database_is_accepted_and_pinned(guard_env, url):
    guard_env.setenv("TEST_REDIS_URL", url)
    assert enforce_test_redis() == url
    assert os.environ["REDIS_URL"] == url


@pytest.mark.parametrize("url", [
    "",
    "redis://redis.railway.internal:6379/15",       # remote
    "redis://10.0.0.5:6379/15",
    "redis://localhost.evil.example:6379/15",
    "redis://localhost@prod.example:6379/15",       # the host is prod.example
    "redis://prod.example\\@localhost:6379/15#x",
    "redis:///15",                                  # no host
    "redis://127.0.0.1/15",                         # no port
    "redis://127.0.0.1:0/15",
    "redis://127.0.0.1:99999/15",
    "redis://127.0.0.1:6379",                       # no database
    "redis://127.0.0.1:6379/",
    "redis://127.0.0.1:6379/abc",
    "redis://127.0.0.1:6379/1٥",               # a non-ASCII digit
    "redis://127.0.0.1:6379/15?db=0",               # redis-py lets ?db= win
    "redis://127.0.0.1:6379/15?",
    "redis://127.0.0.1:6379/15?host=prod.example",
    "rediss://127.0.0.1:6379/15",
    "unix:///var/run/redis.sock?db=15",
])
def test_anything_but_an_explicit_local_database_is_refused(guard_env, url):
    guard_env.setenv("TEST_REDIS_URL", url)
    with pytest.raises(SystemExit, match="TEST_REDIS_URL"):
        enforce_test_redis()
    assert os.environ["REDIS_URL"] == APP  # nothing was pinned


@pytest.mark.parametrize("ambient", [
    "redis://127.0.0.1:6379/15",
    "redis://localhost:6379/15",             # another name for the same server
    "redis://my-laptop.local:6379/15",       # may resolve to it
    "redis://127.0.0.1:6380/15",             # may be forwarded to it
    "redis://127.0.0.1:6379/015",
    "redis://127.0.0.1:6379/0?db=15",
    "unix:///var/run/redis.sock?db=15",
    f"redis://:{SECRET}@127.0.0.1:6379/15",
])
def test_the_database_redis_url_names_is_refused(guard_env, ambient):
    guard_env.setenv("REDIS_URL", ambient)
    with pytest.raises(SystemExit, match="both name database 15") as refused:
        enforce_test_redis()
    assert SECRET not in str(refused.value)


@pytest.mark.parametrize("ambient", ["redis://127.0.0.1:6379", "redis://127.0.0.1:6379/"])
def test_a_redis_url_without_a_database_means_database_0(guard_env, ambient):
    guard_env.setenv("REDIS_URL", ambient)
    guard_env.setenv("TEST_REDIS_URL", "redis://127.0.0.1:6379/0")
    with pytest.raises(SystemExit, match="both name database 0"):
        enforce_test_redis()


@pytest.mark.parametrize("ambient", [
    None, "", "not-a-url", "redis://127.0.0.1:6379/0?db=x", "redis://127.0.0.1:port/0",
])
def test_a_redis_url_that_cannot_be_compared_is_refused(guard_env, ambient):
    if ambient is None:
        guard_env.delenv("REDIS_URL")
    else:
        guard_env.setenv("REDIS_URL", ambient)
    with pytest.raises(SystemExit, match="cannot be"):
        enforce_test_redis()


@pytest.mark.parametrize("var", CELERY_REDIRECT_VARS)
def test_a_celery_variable_that_reroutes_the_broker_is_refused(guard_env, var):
    guard_env.setenv(var, APP)
    with pytest.raises(SystemExit, match=var):
        enforce_test_redis()


def test_the_app_and_celery_use_the_test_redis():
    from src.workers import app

    assert settings.REDIS_URL == TEST_REDIS_URL
    assert app.conf.broker_url == app.conf.result_backend == TEST_REDIS_URL


_PROBE = """\
import os

import pytest
import redis

from src.config import settings
from tests.conftest import TEST_REDIS_URL

KEY = "redis-safety-probe"


@pytest.fixture(autouse=True, scope="module")
def _seed():
    with redis.from_url(TEST_REDIS_URL) as r:  # module scope: before the per-test flush
        r.set(KEY, "1", ex=120)


def test_flushed():
    with redis.from_url(TEST_REDIS_URL) as r:
        assert r.get(KEY) is None
        r.set(KEY, "1", ex=120)
    settings.REDIS_URL = os.environ["PROBE_APP_URL"]  # must not repoint the next flush


def test_flushed_again():
    with redis.from_url(TEST_REDIS_URL) as r:
        assert r.get(KEY) is None
"""


def _pytest(*args: str, **env: str) -> subprocess.CompletedProcess:
    return subprocess.run(  # noqa: S603 - our own interpreter and arguments
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", *args],
        cwd=REPO, env={**os.environ, **env}, capture_output=True, text=True, timeout=120,
        check=False,
    )


def test_a_real_run_flushes_the_test_database_and_never_contacts_the_applications(tmp_path):
    """The whole conftest path in a fresh pytest. The application's Redis is a socket
    that only listens, so a regression here is caught without a database to lose."""
    probe = tmp_path / "test_probe.py"
    probe.write_text(_PROBE, encoding="utf-8")
    other_db = int(urlsplit(TEST_REDIS_URL).path[1:]) + 1
    with socket.create_server(("127.0.0.1", 0)) as app:
        app_url = f"redis://127.0.0.1:{app.getsockname()[1]}/{other_db}?socket_timeout=1"
        ran = _pytest("-p", "tests.conftest", "-c", "pyproject.toml", str(probe),
                      REDIS_URL=app_url, TEST_REDIS_URL=TEST_REDIS_URL, PROBE_APP_URL=app_url)
        app.setblocking(False)
        with pytest.raises(BlockingIOError):  # nobody ever connected
            app.accept()
    assert ran.returncode == 0, ran.stdout + ran.stderr
    assert "2 passed" in ran.stdout


def test_a_real_run_on_the_applications_database_stops_before_any_test():
    ran = _pytest(__file__, REDIS_URL=TEST_REDIS_URL, TEST_REDIS_URL=TEST_REDIS_URL)
    assert ran.returncode != 0
    assert "TEST REDIS SAFETY ABORT" in ran.stdout + ran.stderr
    assert "passed" not in ran.stdout
