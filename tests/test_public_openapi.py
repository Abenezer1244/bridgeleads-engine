"""The published /api/v1 spec says what the API does (src/api/v1/openapi.py). Real Postgres and Redis."""
from __future__ import annotations

import json
import re
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest
from fastapi import HTTPException
from sqlalchemy import text

import src.api.v1 as v1
from src.api.public_keys import SCOPES
from src.api.v1 import errors, scraper_create, scrapers, webhooks
from src.api.v1.openapi import ERRORS, EVENTS, OPERATIONS, Error, public_openapi
from src.config.constants import WEBHOOK_EVENT_TYPES
from src.utils.webhooks import event_body
from tests.conftest import _mismatch
from tests.test_api_v1 import _bearer, _key, enabled  # noqa: F401 (enabled is a fixture)
from tests.test_webhook_events import (  # noqa: F401 (conn is a fixture)
    _batch_run,
    _config,
    _endpoint,
    _events,
    _job,
    _set,
    _user,
    conn,
)

SPEC = public_openapi()


def _operations():
    for path, methods in SPEC["paths"].items():
        for method, op in methods.items():
            yield method.upper(), path, op


def test_every_code_the_api_can_send_is_documented():
    source = "".join(p.read_text(encoding="utf-8") for p in Path(v1.__path__[0]).glob("*.py")
                     if p.name != "openapi.py")
    raised = {code: int(status) for status, code in
              re.findall(r'V1Error\(\s*(\d{3}),\s*"([a-z_]+)"', source)}
    raised |= {code: status for status, code in webhooks._REFUSED.values()}
    raised |= {"run_refused": None, "scraper_refused": None}  # keep the refusal's own status
    raised |= dict.fromkeys(scraper_create._REFUSALS, 422) | dict.fromkeys(scrapers._REFUSALS, 402)
    raised |= {code: status for status, code in errors._DEFAULT_CODES.items()}
    raised["internal_error"] = 500
    # Names for a bare status; every place that raises one of these names its own code.
    for unnamed in ("unauthorized", "payment_required", "forbidden", "conflict"):
        del raised[unnamed]
    assert {code: status for code, (status, _) in ERRORS.items()} == raised


def test_every_operation_is_described_and_every_reference_resolves():
    ops = list(_operations())
    assert sorted(op["operationId"] for _, _, op in ops) == sorted(OPERATIONS)
    used = {code for _, _, op in ops for r in op["responses"].values()
            for code in r.get("x-error-codes", ())}
    assert set(ERRORS) - used == {"method_not_allowed"}  # belongs to no operation
    for _, path, op in ops:
        assert ("404" in op["responses"]) == ("{" in path), path
        needs_key = any(p["name"] == "Idempotency-Key" for p in op.get("parameters", []))
        assert needs_key == ({"200", "201"} <= set(op["responses"])), path
    raw = json.dumps(SPEC)
    for ref in set(re.findall(r'"\$ref": "#/components/(\w+/\w+)"', raw)):
        kind, name = ref.split("/")
        assert name in SPEC["components"][kind], ref
    assert "src__" not in raw and "HTTPValidationError" not in raw


async def test_each_operation_needs_exactly_the_scope_it_publishes(
        client, db, business_user, enabled):  # noqa: F811
    """A key with every scope but one is refused by the operations that publish that one."""
    seen = set()
    for scope in sorted(SCOPES - {"contacts:read"}):
        auth = _bearer(await _key(db, business_user, SCOPES - {scope}))
        for method, path, op in _operations():
            if op["security"][0]["ApiKey"] != [scope]:
                continue
            url = "/api/v1" + re.sub(r"\{\w+\}", str(uuid.uuid4()), path)
            r = await client.request(method, url, headers=auth)
            err = Error.model_validate(r.json()).error
            assert (r.status_code, err.code) == (403, "insufficient_scope"), (method, path)
            assert scope in err.message
            seen.add(op["operationId"])
    assert seen == set(OPERATIONS) - {"me"}
    r = await client.get("/api/v1/me", headers=_bearer(await _key(db, business_user, ["usage:read"])))
    assert r.status_code == 200, "/me publishes no scope"


def test_a_refusal_without_a_code_of_its_own_is_listed_at_every_status_it_takes():
    for path, refuse, code in (("/scrapers/{scraper_id}/runs", scrapers._v1_refusal, "run_refused"),
                               ("/scrapers", scraper_create._refusal, "scraper_refused")):
        responses = SPEC["paths"][path]["post"]["responses"]
        for status in (400, 402, 409, 422):
            refused = refuse(HTTPException(status, detail="a sentence"))
            listed = responses.get(str(status), responses["default"])["x-error-codes"]
            assert refused.code in listed, (path, status, refused.code)
        assert refuse(HTTPException(409, detail="a sentence")).code == code


async def test_an_error_has_the_published_shape(client, db, business_user, enabled):  # noqa: F811
    auth = _bearer(await _key(db, business_user))
    properties = SPEC["components"]["schemas"]["ErrorBody"]["properties"]
    for r, code in ((await client.get("/api/v1/leads"), "missing_api_key"),
                    (await client.get("/api/v1/leads?limit=0", headers=auth), "invalid_request"),
                    (await client.get("/api/v1/leads?cursor=x", headers=auth), "invalid_cursor")):
        body = r.json()
        assert Error.model_validate(body).error.code == code
        assert body["error"].keys() <= properties.keys()
        assert ("details" in body["error"]) == (code == "invalid_request")
        published = SPEC["paths"]["/leads"]["get"]["responses"][str(r.status_code)]
        assert code in published["x-error-codes"]


def _published(kind: str, data: dict) -> None:
    """The exact bytes sent for a recorded event parse as the published model, nothing extra."""
    body = event_body(kind, datetime.now(UTC), data)
    parsed = EVENTS[kind][0].model_validate_json(body)
    assert parsed.type == kind


def test_recorded_events_have_the_published_shape(conn):  # noqa: F811
    assert set(EVENTS) == {*WEBHOOK_EVENT_TYPES, "webhook.test"}
    uid = _user(conn)
    cid, endpoint = _config(conn, uid), _endpoint(conn, uid)
    for status in ("done", "failed", "cancelled"):
        for dates in ({}, {"date_from": "01/05/2026", "date_to": "02/28/2026"}):
            _set(conn, "jobs", _job(conn, uid, cid, **dates), status=status, record_count=3,
                 finished_at="2026-03-01T00:00:00Z")
    for status in ("done", "partial", "failed"):
        _, run = _batch_run(conn, uid)
        _set(conn, "batch_runs", run, status=status, failed_children='[{"reason": "a"}]')
    conn.execute(text("SELECT set_config('app.current_user_id', :u, true)"), {"u": uid})
    assert conn.execute(text("SELECT public.create_webhook_test(:e)"), {"e": endpoint}).scalar()
    recorded = _events(conn, uid)
    assert {e.type for e in recorded} == set(EVENTS)
    for e in recorded:
        _published(e.type, e.data)


def test_the_spec_is_a_valid_openapi_document():
    from fastapi.openapi.models import OpenAPI, PathItem
    from pydantic import ValidationError

    spec = public_openapi()
    OpenAPI.model_validate(spec)
    for item in spec["paths"].values():  # which the whole model takes as anything
        PathItem.model_validate(item)
    leads = spec["paths"]["/leads"]
    leads["get"]["parameters"].append({"name": "x", "schema": {"type": "string"}})
    with pytest.raises(ValidationError) as broken:
        PathItem.model_validate(leads)
    assert any("parameters" in e["loc"] and "in" in e["loc"] for e in broken.value.errors())


@pytest.mark.parametrize("value, wrong", [
    ({"a": 1}, None), ({"a": None}, None), ({"a": 1, "b": [{"c": "x"}]}, None),
    (None, "body: not object"), ("x", "body: not object"), ([], "body: not object"),
    ({}, "body: ['a']"), ({"a": 1, "z": 1}, "body: ['z']"), ({"a": "1"}, "body.a: not integer"),
    ({"a": True}, "body.a: not integer"), ({"a": 1, "b": {}}, "body.b: not array"),
    ({"a": 1, "b": [{}]}, "body.b[]: ['c']"),
    ({"a": 1, "b": [{"c": "y"}]}, "body.b[].c: not in the published list"),
])
def test_the_answer_check_finds_what_differs(value, wrong):
    schemas = {
        "A": {"type": "object", "required": ["a"], "properties": {
            "a": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
            "b": {"type": "array", "items": {"$ref": "#/components/schemas/B"}}}},
        "B": {"type": "object", "required": ["c"], "properties": {
            "c": {"type": "string", "enum": ["x"]}}}}
    assert _mismatch(value, {"$ref": "#/components/schemas/A"}, schemas) == wrong
