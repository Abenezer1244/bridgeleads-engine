"""safe_get(deadline=) bounds the whole request, not each receive.

A per-receive read timeout let a server dripping header bytes, or a gzip body whose
receives decode to nothing, hold the King tax scan past its budget. The deadline
guard shuts the connection down at the deadline, wherever the read is blocked.

The servers here are local sockets on loopback; the SSRF policy is narrowed for
loopback only, the way tests/test_scraper_egress_proxy.py does.
"""
from __future__ import annotations

import socket
import sys
import threading
import time

import pytest
import requests

from src.api.middleware.security import _ip_is_blocked
from src.utils import pinned_http, safe_http
from src.utils.pinned_http import DeadlineGuard


@pytest.fixture
def loopback_allowed(monkeypatch):
    monkeypatch.setattr(pinned_http._PinnedConnectionMixin, "_is_blocked",
                        staticmethod(lambda a: False if a.is_loopback else _ip_is_blocked(a)))
    monkeypatch.setattr(safe_http, "validate_scraping_target", lambda *a, **k: None)


def _serve(behaviour) -> tuple[str, threading.Event]:
    """One-connection server on loopback; ``behaviour(conn, stop)`` writes the reply."""
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)
    stop = threading.Event()

    def _run():
        conn, _ = srv.accept()
        conn.recv(65536)
        try:
            behaviour(conn, stop)
        except OSError:
            pass
        finally:
            conn.close()
            srv.close()

    threading.Thread(target=_run, daemon=True).start()
    return f"http://127.0.0.1:{srv.getsockname()[1]}/", stop


def _drip(data: bytes, gap_s: float):
    def _b(conn, stop):
        for i in range(len(data)):
            if stop.wait(gap_s):
                return
            conn.sendall(data[i:i + 1])
        stop.wait(30)
    return _b


def test_dripping_headers_stop_at_the_deadline(loopback_allowed):
    url, stop = _serve(_drip(b"HTTP/1.1 200 OK\r\nX-Slow: " + b"a" * 500, 0.2))
    t0 = time.monotonic()
    with pytest.raises(requests.exceptions.ReadTimeout):
        safe_http.safe_get(url, timeout=5, deadline=t0 + 1.0)
    stop.set()
    assert time.monotonic() - t0 < 2.5


def test_a_gzip_body_that_decodes_to_nothing_stops_at_the_deadline(loopback_allowed):
    head = (b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 100000\r\n\r\n")
    gzip_header = b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\xff"  # decodes to no bytes

    def _b(conn, stop):
        conn.sendall(head)
        _drip(gzip_header * 50, 0.2)(conn, stop)

    url, stop = _serve(_b)
    t0 = time.monotonic()
    with pytest.raises(requests.exceptions.ReadTimeout):
        safe_http.safe_get(url, timeout=5, deadline=t0 + 1.0)
    stop.set()
    assert time.monotonic() - t0 < 2.5


def test_a_prompt_answer_inside_the_deadline_is_returned(loopback_allowed):
    def _b(conn, _stop):
        conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\n[1,2,3]")

    url, _ = _serve(_b)
    resp = safe_http.safe_get(url, timeout=5, deadline=time.monotonic() + 10)
    assert resp.json() == [1, 2, 3]


def test_a_spent_deadline_never_connects(loopback_allowed):
    with pytest.raises(requests.exceptions.ReadTimeout):
        safe_http.safe_get("http://127.0.0.1:9/", timeout=5, deadline=time.monotonic() - 1)


# Winsock does not wake a receive blocked on another handle at shutdown (it wakes on
# the next packet); production and CI run Linux, where it does.
_linux_wake = pytest.mark.skipif(sys.platform == "win32", reason="shutdown wake is a POSIX behaviour")


@_linux_wake
def test_shutdown_reaches_a_socket_whose_original_handle_was_taken_over():
    # TLS wraps by detaching the original socket; the guard's duplicate still ends
    # a receive blocked on the new owner.
    a, b = socket.socketpair()
    guard = DeadlineGuard(time.monotonic() + 60)
    guard.register(a)
    owner = socket.socket(fileno=a.detach())
    owner.settimeout(10)
    got: list[bytes] = []
    reader = threading.Thread(target=lambda: got.append(owner.recv(10)))
    reader.start()
    time.sleep(0.2)
    guard.expire()
    reader.join(5)
    assert not reader.is_alive() and got == [b""]
    guard.__exit__(None, None, None)
    owner.close()
    b.close()


@_linux_wake
def test_a_socket_registered_after_expiry_is_shut_at_once():
    a, b = socket.socketpair()
    guard = DeadlineGuard(time.monotonic() + 60)
    guard.expire()
    guard.register(a)
    a.settimeout(5)
    assert a.recv(10) == b""
    guard.__exit__(None, None, None)
    a.close()
    b.close()


def test_a_slow_dns_lookup_counts_against_the_deadline(monkeypatch):
    def _slow_validate(*_a, **_k):
        time.sleep(5)

    monkeypatch.setattr(safe_http, "validate_scraping_target", _slow_validate)
    t0 = time.monotonic()
    with pytest.raises(requests.exceptions.ReadTimeout):
        safe_http.safe_get("http://example.invalid/", timeout=5, deadline=t0 + 0.5)
    assert time.monotonic() - t0 < 2


def test_a_slow_connect_lookup_counts_against_the_deadline(loopback_allowed, monkeypatch):
    real = socket.getaddrinfo

    def _slow(*a, **k):
        time.sleep(5)
        return real(*a, **k)

    monkeypatch.setattr(pinned_http.socket, "getaddrinfo", _slow)
    t0 = time.monotonic()
    with pytest.raises(requests.exceptions.ReadTimeout):
        safe_http.safe_get("http://127.0.0.1:9/", timeout=5, deadline=t0 + 0.5)
    assert time.monotonic() - t0 < 2


def test_a_redirect_is_not_prepared_so_its_body_is_read_only_under_the_cap(loopback_allowed):
    # requests prepared Response.next for a 3xx by reading the body whole, before the
    # byte cap ran. No redirect is prepared now; the body goes through _read_capped.
    def _b(conn, _stop):
        conn.sendall(b"HTTP/1.1 302 Found\r\nLocation: /x\r\nConnection: close\r\n\r\n"
                     + b"x" * 2000)

    url, _ = _serve(_b)
    with pytest.raises(ValueError, match="exceeded 1000 bytes"):
        safe_http.safe_get(url, timeout=5, max_bytes=1000)
    url, _ = _serve(_b)
    resp = safe_http.safe_get(url, timeout=5)
    assert resp.status_code == 302 and resp.next is None
