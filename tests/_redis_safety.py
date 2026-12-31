"""Test-Redis safety guard: FLUSHDB can never reach the Redis REDIS_URL names.

conftest.py runs FLUSHDB before every test. It used to run against
``settings.REDIS_URL`` whenever that was a local host, which wiped whatever a
developer's or another session's local app kept there. The suite now flushes ONLY a
dedicated ``TEST_REDIS_URL``, and the app under test is pinned to that same database.

``enforce_test_redis()`` MUST run before any ``src.*`` import, like
``enforce_test_database()``: settings and Celery read ``REDIS_URL`` at import.

Policy (any failure aborts collection BEFORE a fixture can run):
  * ``TEST_REDIS_URL`` is REQUIRED: plain ``redis://``, a local host (no allowlist),
    an explicit port and an explicit database number, and no query string (redis-py
    lets one override the database).
  * ``REDIS_URL`` must be set in the environment too, so there is something to compare
    with. One that lives only in a ``.env`` cannot be checked here, so it is refused.
  * The two must name different database NUMBERS, whatever their hosts and ports: a
    host alias or a forwarded port can make two different URLs reach one server, but
    FLUSHDB only ever clears the database number it is connected to.
  * No ``CELERY_*`` variable that overrides the broker or result backend may be set:
    Celery reads them ahead of the app's own configuration.
"""
from __future__ import annotations

import os
import re

from redis.connection import parse_url

# Hosts are spelled out and the shape is matched whole, so nothing is left for a URL
# parser to interpret. [0-9], not \d: \d also accepts non-ASCII digits.
_TEST_URL = re.compile(
    r"redis://(?:[^/?#@\s]*@)?(?:localhost|127\.0\.0\.1|\[::1\]):([0-9]{1,5})/([0-9]{1,3})"
)
CELERY_REDIRECT_VARS: tuple[str, ...] = (
    "CELERY_BROKER_URL", "CELERY_BROKER_READ_URL", "CELERY_BROKER_WRITE_URL",
    "CELERY_RESULT_BACKEND",
)


def _abort(reason: str) -> None:
    """``SystemExit``, as tests/_db_safety.py: never swallowed by ``except Exception``.
    The reason never contains a URL (it can carry a password)."""
    raise SystemExit(
        "\n"
        "===================== TEST REDIS SAFETY ABORT ======================\n"
        f"{reason}\n\n"
        "The suite runs FLUSHDB before every test, so it needs a Redis database of\n"
        "its own. Set TEST_REDIS_URL to redis://<local host>:<port>/<db>, with a\n"
        "database number other than REDIS_URL's, and keep REDIS_URL set in the\n"
        "environment. See tests/_redis_safety.py.\n"
        "===================================================================\n"
    )


def enforce_test_redis() -> str:
    """Validate ``TEST_REDIS_URL``, pin ``REDIS_URL`` to it and return it."""
    test_url = os.environ.get("TEST_REDIS_URL", "").strip()
    if not test_url:
        _abort("TEST_REDIS_URL is not set.")
    match = _TEST_URL.fullmatch(test_url)
    if not match or not 0 < int(match[1]) < 65536:
        _abort("TEST_REDIS_URL must be exactly redis://<localhost, 127.0.0.1 or [::1]>"
               ":<port>/<db>, with an optional password and no query string.")

    ambient = os.environ.get("REDIS_URL", "").strip()
    if not ambient:
        _abort("REDIS_URL is not set in the environment, so TEST_REDIS_URL cannot be "
               "checked against it (a value in a .env file is not read here).")
    try:
        # redis-py's own parser: the database the app would really use, including a
        # ?db= override and the default of 0.
        target = parse_url(ambient)
    except ValueError:
        _abort("REDIS_URL cannot be parsed, so TEST_REDIS_URL cannot be checked against it.")
    if int(match[2]) == target.get("db", 0):
        _abort(f"TEST_REDIS_URL and REDIS_URL both name database {int(match[2])}: "
               "FLUSHDB could clear the application's Redis.")

    redirects = [v for v in CELERY_REDIRECT_VARS if os.environ.get(v, "").strip()]
    if redirects:
        _abort(f"{redirects} set: Celery would use it instead of the test Redis.")

    os.environ["REDIS_URL"] = test_url
    return test_url
