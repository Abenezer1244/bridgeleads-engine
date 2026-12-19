"""client_ip() trusts Cloudflare's CF-Connecting-IP only with the edge secret (K1).

A Cloudflare Transform Rule sets X-BL-Edge-Secret on every request for the API
hostname. Without a match the header is client input: it must never pick the
rate-limit key, and the request must fall back to today's peer/XFF logic.
"""
import importlib
import logging

import pytest
from fastapi import HTTPException
from starlette.requests import Request

from src.api.middleware.rate_limit import (
    BFF_CLIENT_IP_HEADER,
    BFF_SECRET_HEADER,
    EDGE_CLIENT_IP_HEADER,
    EDGE_SECRET_HEADER,
    client_ip,
)
from src.config import settings

# The package re-exports a `rate_limit` function, so fetch the module itself.
rate_limit = importlib.import_module("src.api.middleware.rate_limit")

EDGE = "e" * 40
OLD_EDGE = "f" * 40
BFF = "b" * 40
MESH_PEER = "100.64.3.7"  # Railway's edge hop: not a trusted proxy network


def _request(headers: list[tuple[str, str]], peer: str = MESH_PEER) -> Request:
    return Request(
        {
            "type": "http",
            "method": "POST",
            "path": "/auth/login",
            "headers": [(k.lower().encode(), v.encode()) for k, v in headers],
            "client": (peer, 443),
        }
    )


@pytest.fixture
def secrets_set(monkeypatch):
    monkeypatch.setattr(settings, "EDGE_SHARED_SECRET", f"{EDGE},{OLD_EDGE}")
    monkeypatch.setattr(settings, "BFF_SHARED_SECRET", BFF)
    monkeypatch.setattr(rate_limit, "_edge_last_warn", 0.0)


@pytest.mark.parametrize("peer", [MESH_PEER, "10.1.2.3", "203.0.113.50"])
def test_valid_edge_secret_uses_cloudflare_ip_from_any_peer(secrets_set, peer):
    req = _request([(EDGE_SECRET_HEADER, EDGE), (EDGE_CLIENT_IP_HEADER, "198.51.100.7")], peer)
    assert client_ip(req) == "198.51.100.7"


def test_previous_edge_secret_accepted_during_rotation(secrets_set):
    req = _request([(EDGE_SECRET_HEADER, OLD_EDGE), (EDGE_CLIENT_IP_HEADER, "198.51.100.7")])
    assert client_ip(req) == "198.51.100.7"


def test_mixed_case_header_names_match(secrets_set):
    req = _request([("x-bl-EDGE-secret", EDGE), ("cf-connecting-ip", "198.51.100.7")])
    assert client_ip(req) == "198.51.100.7"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("2001:DB8:0:0::1", "2001:db8::1"),
        ("::ffff:198.51.100.7", "198.51.100.7"),
        (" 198.51.100.7 ", "198.51.100.7"),
    ],
)
def test_ip_is_canonicalised(secrets_set, raw, expected):
    req = _request([(EDGE_SECRET_HEADER, EDGE), (EDGE_CLIENT_IP_HEADER, raw)])
    assert client_ip(req) == expected


@pytest.mark.parametrize(
    "headers",
    [
        [(EDGE_CLIENT_IP_HEADER, "198.51.100.7")],
        [(EDGE_SECRET_HEADER, "w" * 40), (EDGE_CLIENT_IP_HEADER, "198.51.100.7")],
        [(EDGE_SECRET_HEADER, ""), (EDGE_CLIENT_IP_HEADER, "198.51.100.7")],
        [(EDGE_SECRET_HEADER, BFF), (EDGE_CLIENT_IP_HEADER, "198.51.100.7")],
        [(EDGE_SECRET_HEADER, "é" * 40), (EDGE_CLIENT_IP_HEADER, "198.51.100.7")],
        [(EDGE_SECRET_HEADER, EDGE), (EDGE_SECRET_HEADER, EDGE), (EDGE_CLIENT_IP_HEADER, "198.51.100.7")],
        [(EDGE_SECRET_HEADER, "w" * 40), (EDGE_SECRET_HEADER, EDGE), (EDGE_CLIENT_IP_HEADER, "198.51.100.7")],
        [(EDGE_SECRET_HEADER, EDGE)],
        [(EDGE_SECRET_HEADER, EDGE), (EDGE_CLIENT_IP_HEADER, "198.51.100.7"), (EDGE_CLIENT_IP_HEADER, "198.51.100.8")],
        [(EDGE_SECRET_HEADER, EDGE), (EDGE_CLIENT_IP_HEADER, "198.51.100.7, 198.51.100.8")],
        [(EDGE_SECRET_HEADER, EDGE), (EDGE_CLIENT_IP_HEADER, "198.51.100.7:443")],
        [(EDGE_SECRET_HEADER, EDGE), (EDGE_CLIENT_IP_HEADER, "fe80::1%eth0")],
        [(EDGE_SECRET_HEADER, EDGE), (EDGE_CLIENT_IP_HEADER, "not-an-ip")],
    ],
)
def test_anything_short_of_one_valid_pair_falls_back(secrets_set, headers):
    # Fallback = today's logic: an untrusted peer is its own key, never a header value.
    assert client_ip(_request(headers)) == MESH_PEER


def test_fallback_still_reads_xff_behind_a_private_proxy(secrets_set, one_hop):
    req = _request(
        [(EDGE_SECRET_HEADER, "w" * 40), (EDGE_CLIENT_IP_HEADER, "198.51.100.7"),
         ("X-Forwarded-For", "203.0.113.9")],
        peer="10.0.0.5",
    )
    assert client_ip(req) == "203.0.113.9"


@pytest.mark.parametrize("configured", ["", "short", "s" * 31])
def test_unusable_configuration_never_trusts_the_header(monkeypatch, configured):
    monkeypatch.setattr(settings, "EDGE_SHARED_SECRET", configured)
    for value in filter(None, [configured, EDGE]):
        req = _request([(EDGE_SECRET_HEADER, value), (EDGE_CLIENT_IP_HEADER, "198.51.100.7")])
        assert client_ip(req) == MESH_PEER


def test_valid_bff_assertion_wins_over_edge(secrets_set):
    # The web app's server calls the API through Cloudflare: CF-Connecting-IP is
    # then Vercel's address, the BFF assertion is the user's.
    req = _request([
        (BFF_SECRET_HEADER, BFF), (BFF_CLIENT_IP_HEADER, "192.0.2.44"),
        (EDGE_SECRET_HEADER, EDGE), (EDGE_CLIENT_IP_HEADER, "198.51.100.7"),
    ])
    assert client_ip(req) == "192.0.2.44"


def test_invalid_bff_assertion_is_still_401_with_a_valid_edge(secrets_set):
    req = _request([
        (BFF_SECRET_HEADER, "x" * 40), (BFF_CLIENT_IP_HEADER, "192.0.2.44"),
        (EDGE_SECRET_HEADER, EDGE), (EDGE_CLIENT_IP_HEADER, "198.51.100.7"),
    ])
    with pytest.raises(HTTPException) as exc:
        client_ip(req)
    assert exc.value.status_code == 401


@pytest.mark.parametrize("raw", ["fe80::1%eth0", "::ffff:192.0.2.44"])
def test_bff_assertion_uses_the_same_canonical_form(secrets_set, raw):
    req = _request([(BFF_SECRET_HEADER, BFF), (BFF_CLIENT_IP_HEADER, raw)])
    if "%" in raw:
        with pytest.raises(HTTPException):
            client_ip(req)
    else:
        assert client_ip(req) == "192.0.2.44"


def test_repeated_calls_agree(secrets_set):
    req = _request([(EDGE_SECRET_HEADER, EDGE), (EDGE_CLIENT_IP_HEADER, "198.51.100.7")])
    assert {client_ip(req) for _ in range(3)} == {"198.51.100.7"}


def test_rejections_log_once_per_interval_and_never_the_values(secrets_set, caplog):
    wrong = "w" * 40
    with caplog.at_level(logging.WARNING):
        for _ in range(5):
            client_ip(_request([(EDGE_SECRET_HEADER, wrong), (EDGE_CLIENT_IP_HEADER, "198.51.100.7")]))
    edge_lines = [r.getMessage() for r in caplog.records if "edge client IP" in r.getMessage()]
    assert len(edge_lines) == 1
    assert all(wrong not in m and EDGE not in m and "198.51.100.7" not in m for m in caplog.messages)


@pytest.mark.parametrize(
    "headers",
    [
        [(BFF_SECRET_HEADER, BFF), (BFF_SECRET_HEADER, BFF), (BFF_CLIENT_IP_HEADER, "192.0.2.44")],
        [(BFF_SECRET_HEADER, BFF), (BFF_CLIENT_IP_HEADER, "192.0.2.44"), (BFF_CLIENT_IP_HEADER, "192.0.2.45")],
    ],
)
def test_duplicated_bff_headers_are_401(secrets_set, headers):
    with pytest.raises(HTTPException) as exc:
        client_ip(_request(headers))
    assert exc.value.status_code == 401


@pytest.fixture
def one_hop(monkeypatch):
    monkeypatch.setattr(rate_limit, "_TRUSTED_PROXY_HOPS", 1)


def test_two_hops_count_across_repeated_headers(secrets_set, monkeypatch):
    monkeypatch.setattr(rate_limit, "_TRUSTED_PROXY_HOPS", 2)
    req = _request(
        [("X-Forwarded-For", "6.6.6.6, 203.0.113.9"), ("X-Forwarded-For", "10.9.9.9")],
        peer="10.0.0.5",
    )
    assert client_ip(req) == "203.0.113.9"


def test_repeated_xff_headers_are_read_as_one_list(secrets_set, one_hop):
    # A client-written header first, the trusted proxy's own entry last.
    req = _request(
        [("X-Forwarded-For", "6.6.6.6"), ("X-Forwarded-For", "203.0.113.9")], peer="10.0.0.5"
    )
    assert client_ip(req) == "203.0.113.9"


@pytest.mark.parametrize("hop", ["not-an-ip", "203.0.113.9:443", "fe80::1%eth0"])
def test_malformed_xff_hop_falls_back_to_the_peer(secrets_set, one_hop, hop):
    req = _request([("X-Forwarded-For", f"198.51.100.1, {hop}")], peer="10.0.0.5")
    assert client_ip(req) == "10.0.0.5"


def test_comma_joined_edge_secret_is_refused(secrets_set):
    req = _request([(EDGE_SECRET_HEADER, f"{EDGE},{EDGE}"), (EDGE_CLIENT_IP_HEADER, "198.51.100.7")])
    assert client_ip(req) == MESH_PEER


def test_exactly_32_char_secret_is_accepted(monkeypatch):
    monkeypatch.setattr(settings, "EDGE_SHARED_SECRET", "k" * 32)
    req = _request([(EDGE_SECRET_HEADER, "k" * 32), (EDGE_CLIENT_IP_HEADER, "198.51.100.7")])
    assert client_ip(req) == "198.51.100.7"


def test_warning_comes_back_after_the_interval(secrets_set, caplog, monkeypatch):
    clock = iter([1000.0, 1001.0, 1061.0])
    monkeypatch.setattr(rate_limit.time, "monotonic", lambda: next(clock))
    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            client_ip(_request([(EDGE_SECRET_HEADER, EDGE), (EDGE_CLIENT_IP_HEADER, "bad")]))
    assert sum("edge client IP" in m for m in caplog.messages) == 2
    assert all(EDGE not in m and "bad" not in m.split(":")[-1] for m in caplog.messages)
