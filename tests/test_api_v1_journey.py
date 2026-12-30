"""One customer, start to finish: a key from the dashboard, then everything through /api/v1,
a signed webhook when the run ends, and the leads it names.

Real Postgres and Redis and a loopback receiver. The scraper itself is the one stand-in: the
run is ended by the same UPDATE the worker makes, and the database's own trigger records it.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import uuid
from datetime import UTC, datetime

from sqlalchemy import update

from src.db.models import Job
from src.workers import webhooks as W
from tests.test_api_keys_routes import _create, _session
from tests.test_api_v1_leads import _row
from tests.test_api_v1_scraper_create import _body, county  # noqa: F401 - fixture
from tests.test_webhook_sending import queued, receiver  # noqa: F401 - fixtures


async def test_from_a_new_key_to_the_leads_a_webhook_names(
        client, db, business_user, county, receiver, queued):  # noqa: F811
    session = await _session(client, business_user)
    made = await _create(client, session, scopes=[
        "leads:read", "scrapers:read", "scrapers:write", "runs:read", "runs:write", "webhooks:write",
        "webhooks:read"])
    assert made.status_code == 201, made.text
    auth = {"Authorization": f"Bearer {made.json()['token']}"}

    async def call(method, path, body=None, want=200):
        headers = auth if method == "GET" else {**auth, "Idempotency-Key": uuid.uuid4().hex}
        r = await client.request(method, f"/api/v1{path}", json=body, headers=headers)
        assert r.status_code == want, r.text
        return r.json()

    hook = await call("POST", "/webhook-endpoints",
                      {"url": receiver.url, "event_types": ["run.completed"]}, 201)
    # Its owner proves they receive there: a test, the code it carried, given back.
    one = f"/webhook-endpoints/{hook['endpoint']['id']}"
    await call("POST", f"{one}/test", want=202)
    await asyncio.to_thread(W.dispatch_webhooks)
    await asyncio.to_thread(W.send_webhook, *queued.pop())
    code = json.loads(receiver.requests.pop()[2])["data"]["verification_code"]
    assert (await call("POST", f"{one}/verify", {"code": code}))["enabled"] is True

    scraper = await call("POST", "/scrapers", _body(county), 201)
    run = await call("POST", f"/scrapers/{scraper['id']}/runs", want=201)
    assert (run["status"], run["lead_count"]) == ("pending", None)

    lead = await _row(db, business_user, run["id"])
    now = datetime.now(UTC)
    await db.execute(update(Job).where(Job.id == run["id"]).values(
        status="done", started_at=now, finished_at=now, record_count=1))
    await db.commit()
    assert (await call("GET", f"/runs/{run['id']}"))["status"] == "done"
    # Nothing has been sent, or even queued, by any request or by the run ending.
    assert receiver.requests == [] and queued == []

    await asyncio.to_thread(W.dispatch_webhooks)
    [message] = queued
    await asyncio.to_thread(W.send_webhook, *message)
    [(_, headers, body)] = receiver.requests
    signed = f"{headers['webhook-id']}.{headers['webhook-timestamp']}.".encode() + body
    key = base64.b64decode(hook["secret"].removeprefix("whsec_"))
    assert headers["webhook-signature"] == "v1," + base64.b64encode(
        hmac.new(key, signed, hashlib.sha256).digest()).decode()
    event = json.loads(body)
    assert event["type"] == "run.completed"
    assert (event["data"]["scraper_id"], event["data"]["new_leads"]) == (scraper["id"], 1)

    told = event["data"]["run_id"]
    assert told == run["id"]
    assert (await call("GET", f"/runs/{told}"))["lead_count"] == 1
    assert [x["id"] for x in (await call("GET", f"/leads?run_id={told}"))["data"]] == [lead]
    sent = (await call("GET", f"{one}/deliveries"))["data"][0]
    assert (sent["status"], sent["event_id"]) == ("delivered", headers["webhook-id"])
