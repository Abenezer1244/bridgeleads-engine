"""EDGE_ONLY_MODE: requests that skipped Cloudflare are answered, logged or refused."""
import logging
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from src.api.middleware import edge_only
from src.api.middleware.rate_limit import EDGE_SECRET_HEADER
from src.config import settings
from src.config.settings import Settings

EDGE, OLD = "e" * 40, "f" * 40
_LOGGER = "security.edge_only"


@pytest.fixture
def mode(monkeypatch):
    monkeypatch.setattr(settings, "EDGE_SHARED_SECRET", f"{EDGE},{OLD}")

    def _set(value):
        monkeypatch.setattr(settings, "EDGE_ONLY_MODE", value)
    return _set


async def test_off_answers_everyone(client, mode, caplog):
    mode("off")
    with caplog.at_level(logging.WARNING, _LOGGER):
        assert (await client.get("/billing/plans")).status_code == 200
    assert not [r for r in caplog.records if r.name == _LOGGER]


@pytest.mark.parametrize("sent", [
    [], [(EDGE_SECRET_HEADER, "x" * 40)], [(EDGE_SECRET_HEADER, "")],
    [(EDGE_SECRET_HEADER, EDGE), (EDGE_SECRET_HEADER, EDGE)],
    [(EDGE_SECRET_HEADER, f"{EDGE},{OLD}")],
])
async def test_enforce_refuses_what_skipped_cloudflare(client, mode, sent):
    mode("enforce")
    got = await client.get("/billing/plans", headers=sent)
    assert (got.status_code, got.json()) == (403, {"detail": "Forbidden"})
    assert got.headers["x-content-type-options"] == "nosniff"


@pytest.mark.parametrize("secret", [EDGE, OLD])
async def test_enforce_answers_cloudflare_during_a_rotation(client, mode, secret):
    mode("enforce")
    got = await client.get("/billing/plans", headers={EDGE_SECRET_HEADER: secret})
    assert got.status_code == 200


@pytest.mark.parametrize("path,answers", [
    ("/health", True), ("/ready", True), ("/health/", False), ("/ready/x", False),
])
async def test_only_the_two_health_paths_need_no_cloudflare(client, mode, path, answers):
    mode("enforce")
    assert ((await client.get(path)).status_code == 200) is answers


async def test_a_refused_webhook_never_reaches_its_handler(client, mode):
    mode("enforce")
    assert (await client.post("/billing/webhook", content=b"{}")).status_code == 403
    through = await client.post("/billing/webhook", content=b"{}",
                                headers={EDGE_SECRET_HEADER: EDGE})
    assert through.status_code != 403


async def test_the_public_api_keeps_its_error_format(client, mode):
    mode("enforce")
    got = await client.get("/api/v1/runs")
    error = got.json()["error"]
    assert (got.status_code, error["type"], error["code"]) == (403, "permission_error", "forbidden")
    assert error["request_id"] == got.headers["x-request-id"] != ""
    assert got.headers["cache-control"] == "no-store"


async def test_report_answers_and_logs_once_a_minute_without_ids(mode, caplog, monkeypatch):
    mode("report")
    clock = iter([1000.0, 1030.0, 1061.0])
    monkeypatch.setattr(edge_only, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    reached = []

    async def inner(scope, receive, send):
        reached.append(scope["path"])

    gate = edge_only.EdgeOnlyMiddleware(inner)
    for _ in range(3):
        with caplog.at_level(logging.WARNING, _LOGGER):
            await gate({"type": "http", "method": "GET", "path": "/jobs/private-id/download",
                        "query_string": b"token=private", "headers": []}, None, None)
    assert len(reached) == 3
    assert [r.getMessage() for r in caplog.records if r.name == _LOGGER] == [
        "Request without the edge secret (report): GET '/jobs'"] * 2


@pytest.mark.parametrize("secret,ok", [("", False), ("short", False), ("k" * 32, True)])
def test_enforce_without_a_usable_secret_does_not_start(secret, ok):
    values = {"EDGE_ONLY_MODE": "enforce", "EDGE_SHARED_SECRET": secret}
    if ok:
        assert Settings(**values).EDGE_ONLY_MODE == "enforce"
    else:
        with pytest.raises(ValidationError):
            Settings(**values)
