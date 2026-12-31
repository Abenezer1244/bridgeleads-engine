"""Customer webhooks: fan-out, leases, one attempt, retries, endpoint health, retention.

Real Postgres and Redis, and a real HTTP receiver on loopback (the SSRF policy is narrowed
to admit it; the policy itself is tested on its own). Rows are committed, because the code
under test opens its own sessions, and each account is deleted afterwards.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import socket
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from sqlalchemy import event as sa_event
from sqlalchemy import null, select, text
from sqlalchemy.orm import Session

from src.api.middleware.security import _ip_is_blocked
from src.config import settings
from src.db.models import WebhookDelivery, WebhookEndpoint, WebhookEvent
from src.db.session import SyncSessionLocal, sync_engine
from src.utils import pinned_http
from src.utils import webhooks as wh
from src.workers import app
from src.workers import webhooks as W
from tests.test_webhook_events import _script_sql

_REAL_CHECK_URL = wh.check_url


# ── signing and URL policy ───────────────────────────────────────────────────

def test_the_signature_matches_the_standards_published_example():
    # The example in the Standard Webhooks / Svix manual-verification docs.
    assert wh.sign(["whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"], "msg_p5jXN8AQM9LWM0D4loKWxJek",
                   "1614265330", b'{"test": 2432232314}'
                   ) == "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="


def test_secrets_are_random_and_malformed_ones_are_refused():
    a, b = wh.new_secret(), wh.new_secret()
    assert a != b and len(base64.b64decode(a.removeprefix("whsec_"))) == 32
    for bad in ("", "whsec_", "whsec_c2hvcnQ=", a.removeprefix("whsec_"), "whsec_***"):
        with pytest.raises(ValueError):
            wh.sign([bad], "m", "1", b"")


def test_the_body_is_the_same_bytes_whatever_order_the_data_came_back_in():
    at = datetime(2026, 3, 1, 1, tzinfo=UTC)
    one = wh.event_body("run.completed", at, {"b": 1, "a": {"d": "é", "c": None}})
    assert one == wh.event_body("run.completed", at.astimezone(), {"a": {"c": None, "d": "é"}, "b": 1})
    assert one == ('{"data":{"a":{"c":null,"d":"é"},"b":1},"timestamp":"2026-03-01T01:00:00+00:00",'
                   '"type":"run.completed"}').encode()


@pytest.mark.parametrize("url", [
    "http://example.com/h", "https://user:pw@example.com/h", "https://@example.com/h",
    "https://example.com:8443/h", "https://example.com:/h", "https://example.com/h#frag",
    "https://example.com/h#", "https://example.com:99999/h", "https://[bad/h", "https://127.0.0.1/h",
    "https://169.254.169.254/latest", "https://10.0.0.5/h", "https://[::1]/h", "ftp://example.com/h"])
def test_a_url_that_may_not_receive_webhooks(url):
    with pytest.raises(ValueError) as refused:
        wh.check_url(url)
    assert "pw" not in str(refused.value)


# ── fixtures ─────────────────────────────────────────────────────────────────

class _Receiver:
    """A loopback endpoint. ``reply(handler)`` writes the answer; requests are kept."""

    def __init__(self):
        self.requests: list[tuple[str, dict, bytes]] = []
        self.reply = lambda h: self.status(h, 200)
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                outer.requests.append((self.path, dict(self.headers), body))
                outer.reply(self)

            def log_message(self, *_args):
                pass

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.httpd.daemon_threads = True
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}/hook?key=S3NTINEL"

    @staticmethod
    def status(handler, code, **headers):
        handler.send_response(code)
        for k, v in headers.items():
            handler.send_header(k, v)
        handler.send_header("Content-Length", "0")
        handler.end_headers()


@pytest.fixture
def receiver(monkeypatch):
    monkeypatch.setattr(pinned_http._PinnedConnectionMixin, "_is_blocked",
                        staticmethod(lambda a: False if a.is_loopback else _ip_is_blocked(a)))
    monkeypatch.setattr(wh, "check_url", lambda _url: None)
    r = _Receiver()
    yield r
    r.httpd.shutdown()
    r.httpd.server_close()


@pytest.fixture
def queued(monkeypatch):
    """What the dispatcher queued, instead of a broker message per lease."""
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", True)
    out: list[tuple[str, str]] = []
    monkeypatch.setattr(W.send_webhook, "apply_async", lambda args, **_kw: out.append(args))
    return out


@pytest.fixture
def accounts():
    made: list[str] = []

    def make(plan="business", **cols) -> str:
        uid = str(uuid.uuid4())
        with sync_engine.begin() as c:
            c.execute(text(
                           "INSERT INTO users (id, email, email_hmac, password_hash, plan) "
                           "VALUES (:u, :e, :u, 'x', :p)"), {"u": uid, "p": plan, "e": _enc("a@b.test")})
            for col, value in cols.items():
                c.execute(text(f"UPDATE users SET {col} = :v WHERE id = :u"), {"v": value, "u": uid})
        made.append(uid)
        return uid

    yield make
    with sync_engine.begin() as c:
        c.execute(text("DELETE FROM users WHERE id = ANY(CAST(:u AS uuid[]))"), {"u": made})


def _enc(value: str) -> str:
    from src.utils.crypto import encrypt_field
    return encrypt_field(value)


def _add(row):
    with SyncSessionLocal() as s:
        s.add(row)
        s.commit()
        return str(row.id)


def _endpoint(uid, url="https://hooks.example.com/x", **kw) -> str:
    kw = {"event_types": ["run.completed"], "secret": wh.new_secret(),
          "created_at": datetime.now(UTC) - timedelta(days=60),
          "wanted_since": datetime.now(UTC) - timedelta(days=60), **kw}
    kw.setdefault("enabled", True)
    kw.setdefault("verified_at", datetime.now(UTC))
    kw.setdefault("disabled_reason", null())
    kw["wanted_since"] = {t: kw["wanted_since"].isoformat() for t in kw["event_types"]}
    return _add(WebhookEndpoint(user_id=uid, url=url, **kw))


def _event(uid, type="run.completed", **kw) -> str:
    """As the trigger records it: for every endpoint the account has on right now."""
    with SyncSessionLocal() as s:
        kw.setdefault("recipients", s.execute(select(WebhookEndpoint.activation).where(
            WebhookEndpoint.user_id == uid, WebhookEndpoint.enabled)).scalars().all())
    return _add(WebhookEvent(user_id=uid, type=type, source_id=str(uuid.uuid4()),
                             data={"run_id": "r1", "new_leads": 3}, **kw))


def _delivery(uid, endpoint, event=None, **kw) -> str:
    event = event or _event(uid, fanned_out_at=datetime.now(UTC))
    return _add(WebhookDelivery(user_id=uid, endpoint_id=endpoint, event_id=event, **kw))


def _get(model, row_id):
    with SyncSessionLocal() as s:
        return s.get(model, row_id)


def _ours(uid) -> list:
    with sync_engine.connect() as c:
        return c.execute(text("SELECT id::text, endpoint_id::text, status FROM webhook_deliveries "
                              "WHERE user_id = :u"), {"u": uid}).all()


def _send_once(delivery_id) -> None:
    """Lease this delivery as the dispatcher does, then run the sender on it."""
    token = str(uuid.uuid4())
    with sync_engine.begin() as c:
        assert c.execute(text("UPDATE webhook_deliveries SET status = 'sending', claim_token = :t, "
                              "claimed_at = now() WHERE id = :d AND status = 'pending'"),
                         {"t": token, "d": delivery_id}).rowcount == 1
    W.send_webhook(delivery_id, token)


# ── the whole path ───────────────────────────────────────────────────────────

def test_an_event_reaches_its_endpoint_signed_and_a_repeated_message_sends_nothing(
        accounts, receiver, queued):
    uid = accounts()
    old, new = wh.new_secret(), wh.new_secret()
    ep = _endpoint(uid, receiver.url, secret=new, prev_secret=old, failing_since=datetime.now(UTC),
                   prev_secret_expires_at=datetime.now(UTC) + timedelta(hours=1))
    event = _event(uid)
    W.dispatch_webhooks()
    [(delivery, token)] = queued
    W.send_webhook(delivery, token)
    W.send_webhook(delivery, token)
    [(path, headers, body)] = receiver.requests
    assert path == "/hook?key=S3NTINEL" and headers["webhook-id"] == "evt_" + uuid.UUID(event).hex
    assert json.loads(body)["data"] == {"run_id": "r1", "new_leads": 3}
    assert abs(int(headers["webhook-timestamp"]) - time.time()) < 30
    signed = f"{headers['webhook-id']}.{headers['webhook-timestamp']}.".encode() + body
    assert headers["webhook-signature"].split() == [
        "v1," + base64.b64encode(hmac.new(base64.b64decode(s[6:]), signed, hashlib.sha256).digest()).decode()
        for s in (new, old)]
    row = _get(WebhookDelivery, delivery)
    assert (row.status, row.attempts, row.last_status_code, row.last_error) == ("delivered", 1, 200, None)
    assert _get(WebhookEndpoint, ep).failing_since is None  # a success ends the streak
    queued.clear()
    W.dispatch_webhooks()
    assert queued == []


def test_two_copies_of_one_message_at_once_send_once(accounts, receiver, queued):
    uid = accounts()
    _delivery(uid, _endpoint(uid, receiver.url))
    receiver.reply = lambda h: (time.sleep(0.3), receiver.status(h, 200))
    W.dispatch_webhooks()
    [message] = queued
    with ThreadPoolExecutor(4) as pool:
        [f.result(20) for f in [pool.submit(W.send_webhook, *message) for _ in range(4)]]
    assert len(receiver.requests) == 1
    row = _get(WebhookDelivery, message[0])
    assert (row.status, row.attempts) == ("delivered", 1)


def test_an_expired_previous_secret_no_longer_signs(accounts, receiver, queued):
    uid = accounts()
    d = _delivery(uid, _endpoint(uid, receiver.url, prev_secret=wh.new_secret(),
                                 prev_secret_expires_at=datetime.now(UTC) - timedelta(seconds=1)))
    _send_once(d)
    assert len(receiver.requests[0][1]["webhook-signature"].split()) == 1


# ── failures ─────────────────────────────────────────────────────────────────

def _drop(h):
    h.connection.shutdown(socket.SHUT_RDWR)


def _huge_redirect(h):
    h.send_response(302)
    h.send_header("Location", "https://evil.test/?t=S3NTINEL")
    h.send_header("Content-Length", str(10**12))
    h.end_headers()


def _bad_location(h):
    h.wfile.write(b"HTTP/1.1 302 Found\r\nLocation: http://[S3NTINEL\r\nContent-Length: 0\r\n\r\n")


def _bad_headers(h):
    h.wfile.write(b"HTTP/1.1 500 No\r\nX: 1\r\nS3NTINEL broken\r\nContent-Length: 0\r\n\r\n")


def _drip(h):
    for _ in range(100):
        h.wfile.write(b"H")
        time.sleep(0.05)


@pytest.mark.parametrize("reply,code,error", [
    (lambda h: _Receiver.status(h, 500), 500, "http_status"),
    (lambda h: _Receiver.status(h, 404), 404, "http_status"),
    (_huge_redirect, 302, "redirect"), (_bad_location, 302, "redirect"),
    (_bad_headers, 500, "http_status"), (_drop, None, "connection"), (_drip, None, "timeout"),
    ("refused", None, "connection"), ("tls", None, "tls"), ("dns", None, "dns"),
    ("blocked", None, "blocked_address"), ("policy", None, "invalid_url"), ("secret", None, "endpoint_unreadable"),
    ("ciphertext", None, "endpoint_unreadable"),
])
def test_a_failed_attempt_waits_and_never_leaks(
        accounts, receiver, queued, monkeypatch, caplog, reply, code, error):
    if reply != "refused":  # Windows takes 2 s to say so
        monkeypatch.setattr(W, "HTTP_DEADLINE_S", 1)
    uid = accounts()
    url = receiver.url
    if callable(reply):
        receiver.reply = reply
    elif reply == "refused":
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            url = f"http://127.0.0.1:{s.getsockname()[1]}/S3NTINEL"
    elif reply == "tls":
        url = url.replace("http:", "https:")
    elif reply == "dns":
        url = "https://no-such-host.invalid/S3NTINEL"
    elif reply == "blocked":
        url = "http://10.1.2.3/S3NTINEL"
    elif reply == "policy":
        monkeypatch.setattr(wh, "check_url", _REAL_CHECK_URL)
        url = "https://u:S3NTINEL@example.com/"
    ep = _endpoint(uid, url, **({"secret": "S3NTINEL"} if reply == "secret" else {}))
    if reply == "ciphertext":
        monkeypatch.setattr(settings, "PII_ENCRYPTION_STRICT", True)
        with sync_engine.begin() as c:
            c.execute(text("UPDATE webhook_endpoints SET secret = 'not-fernet' WHERE id = :e"), {"e": ep})
    d = _delivery(uid, ep)
    before = datetime.now(UTC)
    with caplog.at_level(logging.DEBUG):
        _send_once(d)
    row = _get(WebhookDelivery, d)
    assert (row.status, row.attempts, row.last_status_code, row.last_error) == ("pending", 1, code, error)
    assert 20 <= (row.next_attempt_at - before).total_seconds() <= 40
    with sync_engine.connect() as c:
        assert c.execute(text("SELECT failing_since IS NOT NULL AND enabled FROM webhook_endpoints "
                              "WHERE id = :e"), {"e": ep}).scalar()
        assert c.execute(text("SELECT last_failed_at IS NOT NULL FROM webhook_endpoints WHERE id = :e"),
                         {"e": ep}).scalar() is (error != "endpoint_unreadable")
    assert caplog.records and "S3NTINEL" not in caplog.text


def test_waits_grow_and_the_eighth_failure_is_the_last(accounts, receiver, queued):
    uid = accounts()
    receiver.reply = lambda h: receiver.status(h, 503)
    d = _delivery(uid, _endpoint(uid, receiver.url))
    waits = []
    for _ in range(W.MAX_ATTEMPTS):
        now = datetime.now(UTC)
        _send_once(d)
        row = _get(WebhookDelivery, d)
        waits.append((row.next_attempt_at - now).total_seconds())
    assert (row.status, row.attempts) == ("exhausted", 8) and len(receiver.requests) == 8
    assert all(0.79 * b <= w <= 1.22 * b for w, b in zip(waits, W.BACKOFF_S, strict=False))
    assert len({r[2] for r in receiver.requests}) == 1  # one body, one id, every time
    assert len({r[1]["webhook-id"] for r in receiver.requests}) == 1


@pytest.mark.parametrize("status,since_days,reason,ends", [
    (410, 0, "gone", "exhausted"), (500, 4, "failing", "cancelled"), (500, 2, None, "pending")])
def test_when_an_endpoint_is_switched_off(accounts, receiver, queued, status, since_days, reason, ends):
    uid = accounts()
    receiver.reply = lambda h: receiver.status(h, status)
    ep = _endpoint(uid, receiver.url, failing_since=datetime.now(UTC) - timedelta(days=since_days))
    d, other = _delivery(uid, ep), _delivery(uid, ep)
    _send_once(d)
    row = _get(WebhookEndpoint, ep)
    assert (row.enabled, row.disabled_reason) == (reason is None, reason)
    assert _get(WebhookDelivery, other).status == ("cancelled" if reason else "sending")
    assert _get(WebhookDelivery, d).status == ends


def test_a_sender_still_out_when_the_endpoint_is_switched_off_leaves_nothing_waiting(
        accounts, receiver, queued):
    uid = accounts()
    ep = _endpoint(uid, receiver.url, failing_since=datetime.now(UTC) - timedelta(days=4))
    ids = [_delivery(uid, ep), _delivery(uid, ep)]
    W.dispatch_webhooks()
    with SyncSessionLocal() as db:
        first, second = (W._begin(db, *message) for message in queued)
        assert [W._settle(db, a, 500, None) for a in (first, second)] == ["cancelled", None]
    assert {_get(WebhookDelivery, d).status for d in ids} == {"cancelled"}


@pytest.mark.parametrize("change", ["enabled = false, disabled_reason = 'gone'", "url = :url"])
def test_an_answer_from_before_a_change_does_not_touch_the_endpoint(accounts, receiver, queued, change):
    uid = accounts()
    ep = _endpoint(uid, receiver.url, failing_since=datetime.now(UTC) - timedelta(days=9))

    def reply(h):
        with sync_engine.begin() as c:
            c.execute(text(f"UPDATE webhook_endpoints SET {change} WHERE id = :e"),
                      {"e": ep, **({"url": _enc("https://new.example.com/")} if ":url" in change else {})})
        receiver.status(h, 200 if "enabled" in change else 410)

    receiver.reply = reply
    _send_once(_delivery(uid, ep))
    row = _get(WebhookEndpoint, ep)
    assert row.failing_since is not None and row.enabled is ("enabled" not in change)


@pytest.mark.parametrize("why,cols,endpoint", [
    ("account_not_eligible", {"plan": "free"}, {}),
    ("account_not_eligible", {"is_active": False}, {}),
    ("account_not_eligible", {"deletion_state": "purging"}, {}),
    ("endpoint_disabled", {}, {"enabled": False}),
    ("not_subscribed", {}, {"event_types": ["run.failed"]})])
def test_what_changed_since_it_was_queued_stops_the_send(accounts, receiver, queued, why, cols, endpoint):
    uid = accounts()
    d = _delivery(uid, _endpoint(uid, receiver.url, **endpoint))
    with sync_engine.begin() as c:
        c.execute(text("ALTER TABLE users DISABLE TRIGGER users_deletion_state_guard_upd"))  # deletion_state is guarded
        for col, value in cols.items():
            c.execute(text(f"UPDATE users SET {col} = :v WHERE id = :u"), {"v": value, "u": uid})
        c.execute(text("ALTER TABLE users ENABLE ALWAYS TRIGGER users_deletion_state_guard_upd"))
    _send_once(d)
    row = _get(WebhookDelivery, d)
    assert (row.status, row.last_error, row.attempts, receiver.requests) == ("cancelled", why, 0, [])


def test_only_accounts_on_the_rollout_list_are_sent_webhooks(accounts, receiver, queued, monkeypatch):
    listed, other = accounts(), accounts()
    late = _delivery(other, _endpoint(other, receiver.url))  # queued before the account was taken off
    monkeypatch.setattr(settings, "PUBLIC_API_ALLOWED_ACCOUNTS", listed)
    _send_once(late)
    assert (_get(WebhookDelivery, late).status, receiver.requests) == ("cancelled", [])
    for uid in (listed, other):
        _endpoint(uid, receiver.url)
        _event(uid)
    W.dispatch_webhooks()
    assert (len(_ours(listed)), len(_ours(other))) == (1, 1)  # the other's is the cancelled one


def test_a_test_event_needs_no_subscription(accounts, receiver, queued):
    uid = accounts()
    _send_once(_delivery(uid, _endpoint(uid, receiver.url),
                         _event(uid, "webhook.test", fanned_out_at=datetime.now(UTC))))
    assert json.loads(receiver.requests[0][2])["type"] == "webhook.test"


@pytest.mark.parametrize("answer,ends", [(200, "delivered"), (500, "exhausted"), (410, "exhausted"), (None, "exhausted")])
def test_a_test_gets_one_attempt_and_no_say_in_the_endpoints_health(accounts, receiver, queued, answer, ends):
    uid = accounts()
    receiver.reply = _drop if answer is None else lambda h: receiver.status(h, answer)
    for since in (None, datetime.now(UTC) - timedelta(days=9)):  # a real failure would switch it off
        ep = _endpoint(uid, receiver.url, failing_since=since)
        d = _delivery(uid, ep, _event(uid, "webhook.test", fanned_out_at=datetime.now(UTC)))
        _send_once(d)
        row, after = _get(WebhookDelivery, d), _get(WebhookEndpoint, ep)
        assert (row.status, row.attempts, row.last_status_code) == (ends, 1, answer)
        assert (after.enabled, after.failing_since) == (True, since)


def test_a_test_whose_sender_died_is_not_sent_twice(accounts, receiver, queued):
    uid = accounts()
    ep = _endpoint(uid, receiver.url)
    lease = {"status": "sending", "claimed_at": datetime.now(UTC) - timedelta(minutes=6)}
    ids = [_delivery(uid, ep, _event(uid, kind, fanned_out_at=datetime.now(UTC)), attempts=attempts,
                     claim_token=str(uuid.uuid4()), **lease)
           for kind, attempts in (("webhook.test", 1), ("webhook.test", 0), ("run.completed", 1))]
    W.dispatch_webhooks()
    assert [_get(WebhookDelivery, d).status for d in ids] == ["exhausted", "sending", "sending"]
    assert {q[0] for q in queued} == set(ids[1:])


# ── leases ───────────────────────────────────────────────────────────────────

def test_an_expired_lease_is_retried_and_its_sender_can_no_longer_store_anything(accounts, receiver, queued):
    uid = accounts()
    ep = _endpoint(uid, receiver.url)
    d, last = _delivery(uid, ep), _delivery(uid, ep)
    W.dispatch_webhooks()
    tokens = dict(queued)
    with SyncSessionLocal() as db:
        stale = W._begin(db, d, tokens[d])
    stale.took = W.HTTP_DEADLINE_S
    with sync_engine.begin() as c:
        c.execute(text("UPDATE webhook_deliveries SET claimed_at = now() - interval '6 minutes' "
                       "WHERE user_id = :u"), {"u": uid})
        c.execute(text("UPDATE webhook_deliveries SET attempts = 8, last_error = 'interrupted' WHERE id = :d"), {"d": last})
    queued.clear()
    W.dispatch_webhooks()
    assert [q[0] for q in queued] == [d] and queued[0][1] != tokens[d]
    assert _get(WebhookDelivery, last).status == "exhausted"
    with SyncSessionLocal() as db:
        assert W._settle(db, stale, 410, None) is None
    assert _get(WebhookDelivery, d).status == "sending" and _get(WebhookEndpoint, ep).enabled
    assert _get(WebhookEndpoint, ep).slow_until is None
    W.send_webhook(*queued[0])
    assert (_get(WebhookDelivery, d).status, _get(WebhookDelivery, d).attempts) == ("delivered", 2)


def test_a_message_that_outlived_its_lease_sends_nothing(accounts, receiver, queued):
    uid = accounts()
    d = _delivery(uid, _endpoint(uid, receiver.url))
    W.dispatch_webhooks()
    with sync_engine.begin() as c:
        c.execute(text("UPDATE webhook_deliveries SET claimed_at = now() - interval '6 minutes' "
                       "WHERE id = :d"), {"d": d})
    with SyncSessionLocal() as db:
        assert W._begin(db, *queued[0]) is None
    assert _get(WebhookDelivery, d).attempts == 0


def test_a_broker_that_is_down_costs_nothing(accounts, queued, monkeypatch):
    uid = accounts()
    ep = _endpoint(uid)
    ids = {_delivery(uid, ep), _delivery(uid, ep)}
    calls = []

    def flaky(args, **_kw):
        calls.append(args)
        if len(calls) == 2:
            raise OSError("redis://:pw@host")

    monkeypatch.setattr(W.send_webhook, "apply_async", flaky)
    W.dispatch_webhooks()
    states = {row[0]: row[2] for row in _ours(uid)}
    assert states == {calls[0][0]: "sending", calls[1][0]: "pending"} and set(states) == ids


def test_caps_hold_with_dispatchers_racing_and_a_freed_slot_is_refilled(accounts, receiver, queued):
    uids = [accounts() for _ in range(4)]
    for uid in uids:
        ep = _endpoint(uid, receiver.url)
        for _ in range(3):
            _delivery(uid, ep)
    with ThreadPoolExecutor(5) as pool:
        [f.result(20) for f in [pool.submit(W.dispatch_webhooks) for _ in range(5)]]
    assert len(queued) == W.MAX_IN_FLIGHT
    with sync_engine.connect() as c:
        per_owner = c.execute(text("SELECT count(*) FROM webhook_deliveries WHERE status = 'sending' "
                                   "GROUP BY user_id")).scalars().all()
    assert per_owner == [1, 1, 1, 1]  # everyone's first before anyone's second
    for message in queued:  # grows as each send refills its slot
        W.send_webhook(*message)
    assert len(receiver.requests) == 12


def test_only_one_dispatcher_leases_at_a_time(accounts, queued):
    """The caps are counted, then used: two counting at once would each fill them."""
    uid = accounts()
    _delivery(uid, _endpoint(uid))
    with sync_engine.connect() as other, other.begin():
        other.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": W._ADMISSION_LOCK})
        W.dispatch_webhooks()
        assert queued == []
    W.dispatch_webhooks()
    assert len(queued) == 1


def test_an_account_with_one_delivery_goes_before_anyones_second(accounts):
    small = accounts()
    mine = _delivery(small, _endpoint(small))
    for uid in [accounts() for _ in range(W.MAX_IN_FLIGHT - 1)]:
        ep = _endpoint(uid)
        for _ in range(3):
            _delivery(uid, ep, next_attempt_at=datetime.now(UTC) - timedelta(days=1))
    with sync_engine.connect() as c:
        for _ in range(8):  # the order within a round is random
            picked = c.execute(W._PICK, {"per_owner": W.MAX_IN_FLIGHT_PER_OWNER,
                                         "total": W.MAX_IN_FLIGHT}).scalars().all()
            assert mine in {str(p) for p in picked} and len(picked) == W.MAX_IN_FLIGHT


def test_a_huge_backlog_neither_blocks_others_nor_slows_the_pick(accounts, queued):
    big, small = accounts(), accounts()
    ep = _endpoint(big)
    with sync_engine.begin() as c:
        c.execute(text("SET LOCAL session_replication_role = replica"))  # bulk rows, no triggers
        c.execute(text("ALTER TABLE webhook_events DISABLE TRIGGER zz_account_deletion_fence"))
        c.execute(text("ALTER TABLE webhook_deliveries DISABLE TRIGGER zz_account_deletion_fence"))
        c.execute(text("""
            WITH e AS (INSERT INTO webhook_events (id, user_id, type, source_id, data, fanned_out_at)
                       SELECT gen_random_uuid(), :u, 'run.completed', gen_random_uuid(), '{}', now()
                         FROM generate_series(1, 100000) RETURNING id)
            INSERT INTO webhook_deliveries (id, user_id, event_id, endpoint_id, next_attempt_at)
            SELECT gen_random_uuid(), :u, id, :ep, now() - interval '1 day' FROM e"""), {"u": big, "ep": ep})
        c.execute(text("ALTER TABLE webhook_events ENABLE ALWAYS TRIGGER zz_account_deletion_fence"))
        c.execute(text("ALTER TABLE webhook_deliveries ENABLE ALWAYS TRIGGER zz_account_deletion_fence"))
        c.execute(text("ANALYZE webhook_deliveries"))
    mine = _delivery(small, _endpoint(small))
    started = time.monotonic()
    W.dispatch_webhooks()
    assert time.monotonic() - started < 0.5
    assert len(queued) == 3 and mine in {q[0] for q in queued}
    W.dispatch_webhooks()
    assert len(queued) == 3  # its two are still out, so the free slot stays free


# ── slow endpoints ───────────────────────────────────────────────────────────

def _soon() -> datetime:
    return datetime.now(UTC) + timedelta(minutes=30)


@pytest.mark.parametrize("answer, event_type", [(200, "run.completed"), (500, "run.completed"),
                                                (200, W.TEST_EVENT)])
def test_a_slow_answer_marks_the_endpoint_and_a_quick_one_clears_it(
        accounts, receiver, queued, monkeypatch, answer, event_type):
    monkeypatch.setattr(W, "SLOW_S", 0.3)
    uid = accounts()
    ep = _endpoint(uid, receiver.url)

    def send():
        _send_once(_delivery(uid, ep, _event(uid, event_type, fanned_out_at=datetime.now(UTC))))
        return _get(WebhookEndpoint, ep).slow_until

    receiver.reply = lambda h: receiver.status(h, answer)
    assert send() is None  # quick, whatever it says
    receiver.reply = lambda h: (time.sleep(0.4), receiver.status(h, answer))
    marked = send()
    assert timedelta(minutes=59) < marked - datetime.now(UTC) <= W.SLOW_FOR
    receiver.reply = lambda h: receiver.status(h, answer)
    assert send() is None


def test_a_server_that_never_answers_is_slow(accounts, receiver, queued, monkeypatch):
    monkeypatch.setattr(W, "SLOW_S", 0.3)
    monkeypatch.setattr(W, "HTTP_DEADLINE_S", 0.5)
    uid = accounts()
    ep = _endpoint(uid, receiver.url)
    receiver.reply = lambda h: time.sleep(1)
    delivery = _delivery(uid, ep)
    _send_once(delivery)
    assert _get(WebhookDelivery, delivery).last_error == "timeout"
    marked = _get(WebhookEndpoint, ep).slow_until
    assert marked > datetime.now(UTC)

    def no_dns(url):
        raise socket.gaierror("no such host")

    monkeypatch.setattr(wh, "check_url", no_dns)
    delivery = _delivery(uid, ep)
    _send_once(delivery)
    assert _get(WebhookDelivery, delivery).last_error == "dns"
    assert _get(WebhookEndpoint, ep).slow_until == marked  # it did not answer quickly


def test_slow_endpoints_share_one_place_and_always_have_it(accounts, queued):
    yesterday = datetime.now(UTC) - timedelta(days=1)
    slow = {_delivery(uid, ep, next_attempt_at=yesterday)
            for uid in [accounts() for _ in range(5)] for ep in [_endpoint(uid, slow_until=_soon())] for _ in range(2)}
    healthy = {_delivery(uid, ep) for uid in [accounts() for _ in range(4)] for ep in [_endpoint(uid)] for _ in range(2)}
    W.dispatch_webhooks()
    first = {q[0] for q in queued}
    assert len(first & slow) == 1 and len(first & healthy) == W.MAX_IN_FLIGHT - 1
    # The healthy ones are done; the slow one is still out, so no other slow one goes.
    with sync_engine.begin() as c:
        c.execute(text("UPDATE webhook_deliveries SET status = 'delivered', delivered_at = now(), claim_token = NULL, claimed_at = NULL "
                       "WHERE id = ANY(CAST(:d AS uuid[]))"), {"d": list(first & healthy)})
    queued.clear()
    W.dispatch_webhooks()
    assert len(queued) == W.MAX_IN_FLIGHT - 1 and {q[0] for q in queued} <= healthy


def test_an_accounts_slow_backlog_does_not_hide_its_other_endpoint(accounts, queued):
    uid, other = accounts(), accounts()
    busy = _delivery(other, _endpoint(other, slow_until=_soon()))
    W.dispatch_webhooks()
    assert [q[0] for q in queued] == [busy]  # the one slow place is taken
    stuck = _endpoint(uid, slow_until=_soon())
    for _ in range(5):
        _delivery(uid, stuck, next_attempt_at=datetime.now(UTC) - timedelta(days=1))
    mine = _delivery(uid, _endpoint(uid))
    queued.clear()
    W.dispatch_webhooks()
    assert [q[0] for q in queued] == [mine]


def test_a_mark_that_ran_out_no_longer_counts(accounts, queued):
    past = datetime.now(UTC) - timedelta(seconds=1)
    ran_out = {_delivery(uid, _endpoint(uid, slow_until=past)) for uid in [accounts() for _ in range(3)]}
    slow = {_delivery(uid, _endpoint(uid, slow_until=_soon())) for uid in [accounts() for _ in range(3)]}
    W.dispatch_webhooks()
    sent = {q[0] for q in queued}
    assert ran_out <= sent and len(sent & slow) == 1


def test_the_slow_place_goes_to_an_accounts_oldest_and_not_to_a_full_account(accounts):
    now = datetime.now(UTC)
    full, other = accounts(), accounts()
    busy = _endpoint(full)
    for _ in range(W.MAX_IN_FLIGHT_PER_OWNER):
        _delivery(full, busy, status="sending", claimed_at=now, claim_token=str(uuid.uuid4()))
    _delivery(full, _endpoint(full, slow_until=_soon()), next_attempt_at=now - timedelta(days=1))
    first = _endpoint(other, slow_until=_soon())
    oldest = _delivery(other, first, next_attempt_at=now - timedelta(hours=2))
    for ep in (first, _endpoint(other, slow_until=_soon())):
        _delivery(other, ep, next_attempt_at=now - timedelta(hours=1))
    with sync_engine.connect() as c:
        for _ in range(8):  # the choice between accounts is random
            picked = c.execute(W._PICK, {"per_owner": W.MAX_IN_FLIGHT_PER_OWNER,
                                         "total": W.MAX_IN_FLIGHT}).scalars().all()
            assert [str(p) for p in picked] == [oldest]


def test_an_accounts_last_place_goes_to_its_slow_endpoint_and_the_next_to_its_healthy_one(accounts, queued):
    """Neither can shut the other out: the slow one holds at most one of the two places."""
    uid, now = accounts(), datetime.now(UTC)
    healthy, stuck = _endpoint(uid), _endpoint(uid, slow_until=_soon())
    out = _delivery(uid, healthy, status="sending", claimed_at=now, claim_token=str(uuid.uuid4()))
    waiting = _delivery(uid, healthy, next_attempt_at=now - timedelta(days=1))
    slow = [_delivery(uid, stuck) for _ in range(2)]
    W.dispatch_webhooks()
    assert len(queued) == 1 and queued[0][0] in slow
    with sync_engine.begin() as c:
        c.execute(text("UPDATE webhook_deliveries SET status = 'delivered', delivered_at = now(), "
                       "claim_token = NULL, claimed_at = NULL WHERE id = :d"), {"d": out})
    queued.clear()
    W.dispatch_webhooks()
    assert [q[0] for q in queued] == [waiting]


# ── fan-out ──────────────────────────────────────────────────────────────────

def test_fan_out_matches_subscriptions_and_settles_everything_else(accounts, queued):
    uid, free = accounts(), accounts("free")
    wanted = _endpoint(uid)
    _endpoint(uid, event_types=["run.failed"])
    _endpoint(uid, enabled=False)
    _endpoint(free)
    events = [_event(uid), _event(uid, "batch.failed"), _event(free)]
    _endpoint(uid)  # made after the events
    W.dispatch_webhooks()
    assert [r[1] for r in _ours(uid)] == [wanted] and _ours(free) == []
    assert all(_get(WebhookEvent, e).fanned_out_at for e in events)


def test_an_endpoint_added_mid_fan_out_misses_nothing(accounts, queued):
    """Added, then an event recorded, right after the dispatcher read the endpoints."""
    uid = accounts()
    first = _endpoint(uid)
    _event(uid)
    late: list[str] = []

    def add(_conn, _cur, statement, *_rest):
        if "FROM webhook_endpoints" in statement and "FOR SHARE" in statement and not late:
            late.append("")
            late[:] = [_endpoint(uid), _event(uid)]

    sa_event.listen(sync_engine, "after_cursor_execute", add)
    try:
        W.dispatch_webhooks()
    finally:
        sa_event.remove(sync_engine, "after_cursor_execute", add)
    W.dispatch_webhooks()
    with sync_engine.connect() as c:
        got = c.execute(text("SELECT endpoint_id::text FROM webhook_deliveries WHERE event_id = :e"),
                        {"e": late[1]}).scalars().all()
    assert sorted(got) == sorted([first, late[0]])


def test_an_unreadable_account_field_stops_nobody(accounts, receiver, queued, monkeypatch):
    monkeypatch.setattr(settings, "PII_ENCRYPTION_STRICT", True)  # as in production
    bad, good = accounts(), accounts()
    for uid in (bad, good):
        _endpoint(uid, receiver.url)
    with sync_engine.begin() as c:
        c.execute(text("UPDATE users SET email = 'not-fernet' WHERE id = :u"),
                  {"u": bad})
    _event(bad)
    _event(good)
    W.dispatch_webhooks()
    [W.send_webhook(*m) for m in list(queued)]
    assert [_ours(u)[0][2] for u in (bad, good)] == ["delivered", "delivered"]


def test_one_owners_fan_out_fault_is_its_own(accounts, queued, monkeypatch):
    bad, good = sorted((accounts(), accounts()))
    for uid in (bad, good):
        _endpoint(uid)
        _event(uid)
    real = W._fan_out_owner
    monkeypatch.setattr(W, "_fan_out_owner", lambda db, o, n: 1 / 0 if str(o) == bad else real(db, o, n))
    W.dispatch_webhooks()
    assert len(_ours(good)) == 1 and _ours(bad) == []


@pytest.mark.parametrize("status,grace,ends,pending,ok", [
    ("active", None, None, "free", False), ("active", None, None, None, True), ("past_due", 1, None, None, True),
    ("past_due", -1, None, None, False), ("unpaid", None, None, None, False),
    ("active", None, -1, None, False), ("active", None, 1, None, True)])
def test_eligibility_reads_every_column_it_needs(accounts, status, grace, ends, pending, ok):
    """A pending downgrade counts once its window ends, and an unpaid or ended account is on no
    plan: every branch of the rules runs on the narrow row, which refuses other columns."""
    now = datetime.now(UTC)
    uid = accounts(pending_plan=pending, entitlement_ends_at=now + timedelta(days=ends) if ends else None,
                   quota_period_end=now - timedelta(hours=1), subscription_status=status,
                   entitlement_grace_ends_at=now + timedelta(days=grace) if grace else None)
    with SyncSessionLocal() as db:
        assert W._owner_ok(W._lock_owner(db, uid)) is ok


def test_a_locked_account_with_a_full_batch_does_not_hide_the_next(accounts, queued):
    busy, other = accounts(), accounts()
    with sync_engine.begin() as c:
        c.execute(text("INSERT INTO webhook_events (id, user_id, type, source_id, data, created_at) "
                       "SELECT gen_random_uuid(), :u, 'run.completed', gen_random_uuid(), '{}', "
                       "now() - interval '1 hour' FROM generate_series(1, :n)"),
                  {"u": busy, "n": W.TICK_EVENTS + 1})
    _endpoint(other)
    _event(other)
    with sync_engine.connect() as c, c.begin():
        c.execute(text("SELECT 1 FROM users WHERE id = :u FOR UPDATE"), {"u": busy})
        W.dispatch_webhooks()
    assert len(_ours(other)) == 1


def _bulk_events(owners, each: int, **at) -> None:
    with sync_engine.begin() as c:
        c.execute(text("ALTER TABLE webhook_events DISABLE TRIGGER zz_account_deletion_fence"))
        c.execute(text("INSERT INTO webhook_events (id, user_id, type, source_id, data, created_at, fanned_out_at) "
                       "SELECT gen_random_uuid(), u, 'run.completed', gen_random_uuid(), '{}', :at, :fanned "
                       "FROM unnest(CAST(:o AS uuid[])) u, generate_series(1, :n)"),
                  {"o": owners, "n": each, "fanned": None, **at})
        c.execute(text("ALTER TABLE webhook_events ENABLE ALWAYS TRIGGER zz_account_deletion_fence"))
        c.execute(text("ANALYZE webhook_events"))


def test_four_huge_unfanned_backlogs_do_not_delay_the_fifth_account(accounts, queued):
    """100,000 older events on four accounts: the fifth's one event goes out on this tick,
    and finding the owners reads the index, not the backlog."""
    big, small = [accounts() for _ in range(4)], accounts()
    _bulk_events(big, 25_000, at=datetime.now(UTC) - timedelta(days=1))
    _endpoint(small)
    _event(small)
    started = time.monotonic()
    W.dispatch_webhooks()
    assert len(_ours(small)) == 1 and time.monotonic() - started < 3
    with sync_engine.connect() as c:
        done = c.execute(text("SELECT count(*) FROM webhook_events WHERE fanned_out_at IS NOT NULL")).scalar()
        plan = "\n".join(c.execute(text("EXPLAIN (ANALYZE, BUFFERS) " + W._WAITING_OWNERS.text),
                                   {"owners": W.OWNER_BATCH}).scalars())
    assert done == W.TICK_EVENTS  # the budget, exactly
    assert "Seq Scan" not in plan and "ix_webhook_events_owner_unfanned" in plan, plan
    assert int(plan.split("shared hit=", 1)[1].split()[0].split("\n")[0]) < 200, plan


@pytest.mark.parametrize("owner,name", [(W, "_fan_out"), (W.send_webhook, "apply_async")])
def test_a_timed_out_dispatcher_stops(accounts, queued, monkeypatch, owner, name):
    uid = accounts()
    _delivery(uid, _endpoint(uid))

    def out_of_time(*_a, **_k):
        raise W.SoftTimeLimitExceeded

    monkeypatch.setattr(owner, name, out_of_time)
    with pytest.raises(W.SoftTimeLimitExceeded):
        W.dispatch_webhooks()
    assert queued == []


def test_an_account_being_deleted_waits_alone(accounts, queued):
    busy, other = sorted((accounts(), accounts()))  # fan-out reaches the locked one first
    for uid in (busy, other):
        _endpoint(uid)
    waiting, done = _event(busy), _event(other)
    with sync_engine.connect() as c, c.begin():
        c.execute(text("SELECT 1 FROM users WHERE id = :u FOR UPDATE"), {"u": busy})
        started = time.monotonic()
        W.dispatch_webhooks()
        assert time.monotonic() - started < 1  # skipped, not waited for
        assert _get(WebhookEvent, waiting).fanned_out_at is None
        assert _get(WebhookEvent, done).fanned_out_at is not None
    W.dispatch_webhooks()
    assert len(_ours(busy)) == 1


def test_a_failed_fan_out_does_not_stop_what_is_due(accounts, queued, monkeypatch):
    uid = accounts()
    d = _delivery(uid, _endpoint(uid))
    monkeypatch.setattr(W, "_fan_out", lambda _db: 1 / 0)
    W.dispatch_webhooks()
    assert [q[0] for q in queued] == [d]


def _wait_until_blocked_by(pid: int) -> None:
    for _ in range(300):
        with sync_engine.connect() as watch:
            if watch.execute(text("SELECT count(*) FROM pg_stat_activity WHERE :p = ANY(pg_blocking_pids(pid))"),
                             {"p": pid}).scalar():
                return
        time.sleep(0.01)
    pytest.fail("nothing ever waited for the other transaction")


def test_an_endpoint_deleted_during_the_send_never_deadlocks(accounts, receiver, queued):
    uid = accounts()
    ep = _endpoint(uid, receiver.url)
    d = _delivery(uid, ep)
    with sync_engine.connect() as c, ThreadPoolExecutor(1) as pool:
        with c.begin():
            pid = c.execute(text("SELECT pg_backend_pid()")).scalar()

            def reply(h):
                c.execute(text("SELECT 1 FROM webhook_endpoints WHERE id = :e FOR UPDATE"), {"e": ep})
                receiver.status(h, 200)

            receiver.reply = reply
            sender = pool.submit(_send_once, d)
            _wait_until_blocked_by(pid)
            c.execute(text("DELETE FROM webhook_endpoints WHERE id = :e"), {"e": ep})
        sender.result(10)
    assert _ours(uid) == [] and len(receiver.requests) == 1


# ── switch, roles, retention, monitoring ─────────────────────────────────────

def test_nothing_is_sent_or_leased_while_the_public_api_is_off(accounts, receiver, queued, monkeypatch):
    monkeypatch.setattr(settings, "PUBLIC_API_ENABLED", False)
    uid = accounts()
    event = _event(uid)
    d = _delivery(uid, _endpoint(uid, receiver.url))
    W.dispatch_webhooks()
    assert queued == [] and _get(WebhookEvent, event).fanned_out_at is None
    _send_once(d)
    assert receiver.requests == [] and _get(WebhookDelivery, d).attempts == 0


def test_the_system_role_can_do_all_of_it_under_forced_rls(receiver):
    with sync_engine.connect() as conn, conn.begin() as trans:
        if conn.execute(text("SELECT count(*) FROM pg_roles WHERE rolname LIKE 'bridgeleads_%' "
                             "AND rolname IN ('bridgeleads_app', 'bridgeleads_system')")).scalar():
            pytest.skip("runtime roles already exist in this cluster")
        for role in ("bridgeleads_app", "bridgeleads_system"):
            conn.execute(text(f"CREATE ROLE {role} NOLOGIN NOBYPASSRLS"))
        conn.execute(text("GRANT USAGE ON SCHEMA public TO bridgeleads_system"))
        conn.execute(text("GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO bridgeleads_system"))
        conn.execute(text("GRANT EXECUTE ON FUNCTION public.account_deletion_owner_state"
                          "(uuid, uuid, boolean) TO bridgeleads_system"))
        conn.execute(text("CREATE POLICY t_users ON users FOR ALL TO bridgeleads_system USING (true)"))
        for sql in _script_sql():
            conn.execute(text(sql))
        for table in ("webhook_endpoints", "webhook_events", "webhook_deliveries"):
            conn.execute(text(f"ALTER TABLE {table} FORCE ROW LEVEL SECURITY"))
        uid = str(uuid.uuid4())
        conn.execute(text("INSERT INTO users (id, email, email_hmac, password_hash, plan) "
                          "VALUES (:u, :e, :u, 'x', 'business')"), {"u": uid, "e": _enc("a@b.test")})
        db = Session(bind=conn, join_transaction_mode="create_savepoint", expire_on_commit=False)
        ep = WebhookEndpoint(user_id=uid, url=receiver.url, event_types=["run.completed"], secret=wh.new_secret(),
                             enabled=True, verified_at=datetime.now(UTC))
        db.add(ep)
        db.commit()
        db.add_all([WebhookEvent(user_id=uid, type="run.completed", source_id=str(uuid.uuid4()), data={},
                                 recipients=[ep.activation])
                    for _ in range(2)])
        db.commit()
        conn.execute(text("SET LOCAL ROLE bridgeleads_system"))
        assert W._fan_out(db) == 2
        first, second = W._lease(db)
        for lease, status in ((first, 200), (second, 410)):
            attempt = W._begin(db, *lease)
            receiver.reply = lambda h, s=status: receiver.status(h, s)
            assert W._settle(db, attempt, *W._post(attempt)) == ("delivered" if status == 200 else "exhausted")
        assert conn.execute(text("SELECT disabled_reason FROM webhook_endpoints")).scalar() == "gone"
        conn.execute(text("RESET ROLE"))
        conn.execute(text("UPDATE webhook_events SET created_at = now() - interval '31 days'"))
        conn.execute(text("UPDATE webhook_deliveries SET status = 'sending', delivered_at = NULL, "
                          "claimed_at = now() - interval '6 minutes', claim_token = gen_random_uuid()"))
        conn.execute(text("UPDATE webhook_deliveries SET attempts = 8, last_error = 'interrupted'"))
        conn.execute(text("SET LOCAL ROLE bridgeleads_system"))
        assert W._lease(db) == []  # recovery: both used their last attempt, twice
        assert conn.execute(text("SELECT DISTINCT status FROM webhook_deliveries")).scalar() == "exhausted"
        assert W._purge_owner(db, uid, 10) == 2
        db.commit()
        db.close()
        trans.rollback()


def test_retention_stays_out_of_an_account_deletion(accounts):
    """Deletion holds the account, removes endpoints (locking their deliveries), then
    events. Retention holding an event and wanting its delivery would deadlock with it."""
    uid = accounts()
    ep, old = _endpoint(uid), datetime.now(UTC) - timedelta(days=31)
    _delivery(uid, ep, _event(uid, created_at=old, fanned_out_at=old), status="exhausted")
    with sync_engine.connect() as c, ThreadPoolExecutor(1) as pool, c.begin():
        c.execute(text("SELECT 1 FROM users WHERE id = :u FOR UPDATE"), {"u": uid})
        c.execute(text("DELETE FROM webhook_endpoints WHERE user_id = :u"), {"u": uid})
        started = time.monotonic()
        assert pool.submit(W.purge_webhook_history).result(5) == 0
        assert time.monotonic() - started < 1  # never reached a row the deletion holds
        c.execute(text("DELETE FROM webhook_events WHERE user_id = :u"), {"u": uid})


def test_retention_reaches_every_account_however_small_its_budget(accounts):
    owners = [accounts() for _ in range(3)]
    old = datetime.now(UTC) - timedelta(days=40)
    _bulk_events(owners, 4, at=old, fanned=old)

    def left() -> list[int]:
        with sync_engine.connect() as c:
            return [c.execute(text("SELECT count(*) FROM webhook_events WHERE user_id = :u"), {"u": u}).scalar()
                    for u in owners]

    assert W.purge_webhook_history(batch=1, budget=3) == 3 and left() == [3, 3, 3]
    assert W.purge_webhook_history(batch=2, budget=100) == 9 and left() == [0, 0, 0]


def test_history_goes_after_thirty_days_unless_still_being_delivered(accounts):
    uid = accounts()
    ep, old, now = _endpoint(uid), datetime.now(UTC) - timedelta(days=31), datetime.now(UTC)
    done = [_event(uid, created_at=old, fanned_out_at=old) for _ in range(3)]
    for e in done:
        _delivery(uid, ep, e, status="exhausted", next_attempt_at=None)
    active, unfanned = _event(uid, created_at=old, fanned_out_at=old), _event(uid, created_at=old)
    _delivery(uid, ep, active)
    recent = _event(uid, fanned_out_at=now)
    assert W.purge_webhook_history(batch=2) == 4  # never fanned out (the API was off) goes too
    with sync_engine.connect() as c:
        left = set(c.execute(text("SELECT id::text FROM webhook_events WHERE user_id = :u"), {"u": uid}).scalars())
    assert unfanned not in left and left == {active, recent} and len(_ours(uid)) == 1


def test_a_backlog_is_measured_and_alerted(accounts, queued):
    from src.workers.ops_metrics import evaluate

    uid = accounts()
    d = _delivery(uid, _endpoint(uid), next_attempt_at=datetime.now(UTC) - timedelta(seconds=700))
    for _ in range(2):  # no worker: leased over and over, still overdue
        with sync_engine.begin() as c:
            c.execute(text("UPDATE webhook_deliveries SET claimed_at = now() - interval '6 minutes' "
                           "WHERE status = 'sending'"))
        W.dispatch_webhooks()
    _event(uid, created_at=datetime.now(UTC) - timedelta(seconds=400))
    ages = W.backlog_ages()
    assert _get(WebhookDelivery, d).status == "sending" and ages["event"] >= 400 and ages["delivery"] >= 700
    assert [a[1] for a in evaluate(0, None, None, None, None, webhooks=ages)] == [
        "webhook_backlog:event", "webhook_backlog:delivery"]
    assert evaluate(0, None, None, None, None, webhooks={"event": 0.0, "delivery": -90.0}) == []


def test_a_lease_is_published_to_the_webhooks_queue(accounts, redis_client):
    from src.workers.ops_metrics import _queue_depths

    uid = accounts()
    _delivery(uid, _endpoint(uid))
    with SyncSessionLocal() as db:
        assert W._lease_and_queue(db) == 1
    depths = _queue_depths()
    assert depths["webhooks"] == 1 and depths["celery"] == 0


def test_sends_go_to_their_own_queue_and_no_default_worker_takes_it():
    from pathlib import Path

    route = app.amqp.router.route({}, "src.workers.webhooks.send_webhook")
    assert route["queue"].name == "webhooks"
    assert app.amqp.router.route({}, "src.workers.webhooks.dispatch_webhooks")["queue"].name == "celery"
    script = (Path(__file__).resolve().parents[1] / "start.sh").read_text(encoding="utf-8")
    default = script.split('QUEUES="${WORKER_QUEUES:-', 1)[1].split("}", 1)[0]
    assert "webhooks" not in default.split(",")


def test_old_idempotency_records_go_whether_or_not_events_do(accounts):
    owners = [accounts(), accounts()]  # neither has an event
    with sync_engine.begin() as c:
        for days in (29, 31, 32):
            c.execute(text("INSERT INTO webhook_requests (user_id, idempotency_key, fingerprint, endpoint_id, created_at) "
                           "SELECT u, :k, 'f', gen_random_uuid(), now() - make_interval(days => :d) "
                           "FROM unnest(CAST(:o AS uuid[])) u"), {"k": f"key-{days}", "d": days, "o": owners})
    assert W.purge_webhook_history() == 0
    with sync_engine.connect() as c:
        left = c.execute(text("SELECT idempotency_key FROM webhook_requests WHERE user_id = ANY(CAST(:o AS uuid[]))"),
                         {"o": owners}).scalars().all()
    assert left == ["key-29", "key-29"]


# ── interruptions and missed events ──────────────────────────────────────────

def test_the_last_attempt_is_not_spent_by_one_dead_sender_but_is_by_two(accounts, queued):
    uid, attempts = accounts(), W.MAX_ATTEMPTS
    d = _delivery(uid, _endpoint(uid))

    def die():  # begun, then the process is gone
        with sync_engine.begin() as c:
            c.execute(text("UPDATE webhook_deliveries SET status = 'sending', claim_token = gen_random_uuid(), "
                           "attempts = :n, claimed_at = now() - interval '6 minutes' WHERE id = :d"),
                      {"d": d, "n": attempts})
        W.dispatch_webhooks()
        return _get(WebhookDelivery, d)

    row = die()
    assert (row.status, row.attempts, [q[0] for q in queued]) == ("sending", attempts - 1, [d])
    row = die()
    assert (row.status, row.attempts, row.last_error) == ("exhausted", attempts, "interrupted")


def test_a_run_that_ended_without_an_event_gets_one(accounts, queued):
    from src.db.models import Job, ScraperConfig

    uid, other = accounts(), accounts()
    now = datetime.now(UTC)

    def ran(owner, minutes_ago, status="done", **kw):
        cid = _add(ScraperConfig(user_id=owner, name="m", county="king", state="WA", record_type="probate",
                                 fields=[], enrichment=[], schedule={}, deliver={}))
        return _add(Job(user_id=owner, scraper_config_id=cid, status=status, trigger="manual",
                        finished_at=now - timedelta(minutes=minutes_ago), **kw))

    # Written before the endpoints exist, so no event: what a timed-out trigger leaves.
    missed, old, failed = ran(uid, 5), ran(uid, 90), ran(uid, 5, "failed")
    before = ran(other, 20)
    ep = _endpoint(uid)  # run.completed only
    late = _endpoint(uid, wanted_since=now - timedelta(minutes=2))  # after the run ended
    back, widened = _endpoint(uid), _endpoint(uid, event_types=["batch.failed"])
    fresh = _add(WebhookEndpoint(user_id=uid, url="https://hooks.example.com/x", event_types=["run.completed"],
                                 secret=wh.new_secret(), enabled=True, verified_at=datetime.now(UTC)))
    with sync_engine.begin() as c:  # both want it only now: 204 promises neither gets it
        for on in ("false", "true"):
            c.execute(text(f"UPDATE webhook_endpoints SET enabled = {on} WHERE id = :e"), {"e": back})
        c.execute(text("UPDATE webhook_endpoints SET event_types = '[\"run.completed\", \"batch.failed\"]' "
                       "WHERE id = ANY(CAST(:e AS uuid[]))"), {"e": [ep, widened]})  # ep had run.completed
    _endpoint(other, wanted_since=now - timedelta(minutes=10))
    assert W.republish_missed_events() == 1 and W.republish_missed_events() == 0
    with sync_engine.connect() as c:
        got = set(c.execute(text("SELECT source_id::text FROM webhook_events WHERE user_id = ANY(CAST(:u AS uuid[]))"),
                            {"u": [uid, other]}).scalars())
    assert got == {missed} and not got & {old, failed, before}
    assert [o[1] for o in _ours(uid)] == [ep] and late and fresh  # already on its way
    W.dispatch_webhooks()
    assert len(queued) == 1
    with sync_engine.begin() as c:  # ep goes off before the trigger looks: nobody left to tell
        c.execute(text("DELETE FROM webhook_events WHERE user_id = :u"), {"u": uid})
        c.execute(text("UPDATE webhook_endpoints SET enabled = false WHERE id = :e"), {"e": ep})
        c.execute(text("SELECT set_config('app.webhook_republish', 'on', true)"))
        c.execute(text("UPDATE jobs SET status = status WHERE id = :j"), {"j": missed})
        assert c.execute(text("SELECT count(*) FROM webhook_events WHERE user_id = :u"), {"u": uid}).scalar() == 0


def test_the_sweeps_limit_counts_runs_not_endpoints_and_takes_the_oldest(accounts, queued, monkeypatch):
    from src.db.models import Job, ScraperConfig

    uid, now = accounts(), datetime.now(UTC)
    cid = _add(ScraperConfig(user_id=uid, name="m", county="king", state="WA", record_type="probate",
                             fields=[], enrichment=[], schedule={}, deliver={}))
    runs = [_add(Job(user_id=uid, scraper_config_id=cid, status="done", trigger="manual",
                     finished_at=now - timedelta(minutes=m))) for m in (5, 9, 15)]
    for _ in range(3):
        _endpoint(uid)
    monkeypatch.setattr(W, "_MISSED", {k: v.replace("LIMIT 200", "LIMIT 2") for k, v in W._MISSED.items()})
    assert W.republish_missed_events() == 2
    with sync_engine.connect() as c:
        assert set(c.execute(text("SELECT source_id::text FROM webhook_events WHERE user_id = :u"),
                             {"u": uid}).scalars()) == set(runs[1:])


def test_retention_spares_an_event_fanned_out_while_it_was_choosing(accounts):
    """Both hold the account FOR KEY SHARE, so a delivery can commit after the choice was
    read. Put there by the same connection: the race itself is inside one statement."""
    uid = accounts()
    ep, old = _endpoint(uid), datetime.now(UTC) - timedelta(days=31)
    late = _event(uid, created_at=old)
    fanned: list[str] = []

    def fan_out(conn, _cur, statement, *_rest):
        if "FROM webhook_events" in statement and "SKIP LOCKED" in statement and not fanned:
            fanned.append(str(uuid.uuid4()))
            conn.execute(text("INSERT INTO webhook_deliveries (id, user_id, event_id, endpoint_id) "
                              "VALUES (:d, :u, :e, :p)"), {"d": fanned[0], "u": uid, "e": late, "p": ep})

    sa_event.listen(sync_engine, "after_cursor_execute", fan_out)
    try:
        with SyncSessionLocal() as db:
            W._purge_owner(db, uid, 10)
            db.commit()
    finally:
        sa_event.remove(sync_engine, "after_cursor_execute", fan_out)
    assert fanned and [r[0] for r in _ours(uid)] == fanned


def test_an_event_past_retention_is_stamped_and_never_sent(accounts, queued):
    """The API was off for longer than that and is back before the daily cleanup."""
    uid = accounts()
    _endpoint(uid)
    old = _event(uid, created_at=datetime.now(UTC) - timedelta(days=31))
    recent = _event(uid, created_at=datetime.now(UTC) - timedelta(days=29))
    W.dispatch_webhooks()
    with sync_engine.connect() as c:
        sent = c.execute(text("SELECT event_id::text FROM webhook_deliveries WHERE user_id = :u"),
                         {"u": uid}).scalars().all()
    assert sent == [recent] and _get(WebhookEvent, old).fanned_out_at is not None
