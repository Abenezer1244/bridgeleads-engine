"""Outbound HTTP whose socket goes only to an address the SSRF policy approved.

`validate_outbound_webhook()` resolves a customer's webhook host and rejects a
private/metadata answer, but `requests` then resolves the host AGAIN to connect.
A TTL=0 record can answer public to the check and private to the connect (DNS
rebinding, audit finding F-03). This module removes the second lookup.

urllib3 opens every new TCP connection through ``HTTPConnection._new_conn()``,
and ``HTTPSConnection.connect()`` wraps TLS around that socket afterwards with
``server_hostname=self.host``. Overriding ``_new_conn()`` therefore pins the
socket without touching TLS: SNI, certificate verification against the hostname,
and the Host header all keep using the name the customer configured.

``_new_conn()`` below resolves once, refuses the whole host if ANY answer is
blocked (same rule as ``_assert_resolved_ips_safe``), then connects to the exact
``sockaddr`` it checked, never re-resolving.

A keep-alive connection reused from the pool skips ``_new_conn()``. That is safe:
its socket stays connected to the address that was checked when it was opened,
so a later DNS change cannot move it.
"""
import ipaddress
import logging
import socket
import threading
import time
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.connection import HTTPConnection, HTTPSConnection
from urllib3.connectionpool import HTTPConnectionPool, HTTPSConnectionPool
from urllib3.exceptions import (
    ConnectTimeoutError,
    NameResolutionError,
    NewConnectionError,
)
from urllib3.util.connection import _set_socket_options, allowed_gai_family
from urllib3.util.timeout import _DEFAULT_TIMEOUT

from src.api.middleware.security import _ip_is_blocked

# urllib3 logs the full URL when an answer is malformed (WARNING) and for every request
# (DEBUG). A webhook's URL can hold the customer's credential; nothing here needs either.
logging.getLogger("urllib3.connection").setLevel(logging.ERROR)
logging.getLogger("urllib3.connectionpool").setLevel(logging.INFO)

# The DeadlineGuard active on this thread, if any (requests is synchronous, so the
# connection is opened on the caller's thread).
_active = threading.local()


def _shut(sock: socket.socket) -> None:
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass  # already closed or never connected


def run_within(deadline: float, fn, *args):
    """``fn(*args)`` on a daemon thread; TimeoutError once ``deadline`` passes."""
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError("deadline already passed")
    box: dict = {}

    def _call():
        try:
            box["value"] = fn(*args)
        except BaseException as exc:  # noqa: BLE001 — re-raised on the caller's thread
            box["error"] = exc

    t = threading.Thread(target=_call, daemon=True)
    t.start()
    t.join(max(deadline - time.monotonic(), 0.0))  # thread startup counts too
    if t.is_alive():
        raise TimeoutError("deadline passed while waiting")
    if "error" in box:
        raise box["error"]
    return box["value"]


class DeadlineGuard:
    """Shut a request's connections down at a wall-clock deadline.

    A per-receive read timeout does not bound a request: a server dripping header
    bytes, or a gzip body whose receives decode to nothing, keeps each receive inside
    it. A timer shuts the transport down at the deadline, which wakes any blocked
    receive (headers, TLS handshake or body). Sockets opened while the guard is active
    register a duplicate handle: TLS takes ownership of the original (SSLSocket
    detaches it), and shutdown acts on the connection through either handle. Use with
    a session of its own, so every request opens a fresh connection here."""

    def __init__(self, deadline: float) -> None:
        self.deadline = deadline
        self._lock = threading.Lock()
        self._socks: list[socket.socket] = []
        self._expired = False
        self._timer = threading.Timer(max(deadline - time.monotonic(), 0.0), self.expire)
        self._timer.daemon = True

    def remaining(self) -> float:
        return self.deadline - time.monotonic()

    def within(self, fn, *args):
        """``fn(*args)`` on a helper thread, given up at the deadline (TimeoutError).

        For a call the timer cannot interrupt, such as a DNS lookup; an abandoned one
        finishes on its own under the resolver's own timeouts."""
        return run_within(self.deadline, fn, *args)

    def register(self, sock: socket.socket) -> None:
        dup = sock.dup()
        with self._lock:
            self._socks.append(dup)
            if self._expired:  # opened after the timer fired: latched
                _shut(dup)

    def expire(self) -> None:
        with self._lock:
            self._expired = True
            for dup in self._socks:
                _shut(dup)

    def __enter__(self) -> "DeadlineGuard":
        _active.guard = self
        self._timer.start()
        return self

    def __exit__(self, *_exc) -> None:
        self._timer.cancel()
        _active.guard = None
        with self._lock:  # a callback already running finishes before the handles close
            self._expired = True
            for dup in self._socks:
                dup.close()
            self._socks.clear()


class BlockedDestinationError(NewConnectionError):
    """The host resolved to an address the SSRF policy forbids. Never retry it."""


class _PinnedConnectionMixin:
    # The SSRF policy. A test may narrow it (e.g. to admit loopback for a local
    # server); production code never overrides it.
    _is_blocked = staticmethod(_ip_is_blocked)

    def _new_conn(self) -> socket.socket:
        host = self._dns_host.strip("[]")
        guard = getattr(_active, "guard", None)
        lookup = (socket.getaddrinfo, host, self.port, allowed_gai_family(), socket.SOCK_STREAM)
        try:
            infos = lookup[0](*lookup[1:]) if guard is None else guard.within(*lookup)
        except socket.gaierror as exc:
            raise NameResolutionError(self.host, self, exc) from exc
        except TimeoutError as exc:
            raise ConnectTimeoutError(self, f"Connection to {self.host} reached its deadline") from exc
        if not infos:
            raise NewConnectionError(self, "Failed to establish a new connection: no address")

        for info in infos:
            try:
                addr = ipaddress.ip_address(info[4][0].split("%", 1)[0])
            except ValueError:
                raise BlockedDestinationError(self, "Destination resolved to an invalid address") from None
            if self._is_blocked(addr):
                # Host only, never the address: the caller logs this message.
                raise BlockedDestinationError(self, f"Destination {self.host} resolves to a blocked address")

        err: OSError | None = None
        for family, socktype, proto, _canonname, sockaddr in infos:
            if guard is not None and guard.remaining() <= 0:
                raise ConnectTimeoutError(self, f"Connection to {self.host} reached its deadline")
            sock = None
            try:
                sock = socket.socket(family, socktype, proto)
                _set_socket_options(sock, self.socket_options)
                if self.timeout is not _DEFAULT_TIMEOUT:
                    sock.settimeout(self.timeout)
                if guard is not None:  # the connect may not outlast the deadline
                    left = max(guard.remaining(), 0.001)
                    current = sock.gettimeout()
                    sock.settimeout(left if current is None else min(current, left))
                if self.source_address:
                    sock.bind(self.source_address)
                sock.connect(sockaddr)  # the checked sockaddr, no second lookup
                if guard is not None:
                    guard.register(sock)
                    sock.settimeout(None if self.timeout is _DEFAULT_TIMEOUT else self.timeout)
                return sock
            except OSError as exc:  # TimeoutError included
                if sock is not None:
                    sock.close()
                err = exc
        if isinstance(err, TimeoutError):
            raise ConnectTimeoutError(
                self, f"Connection to {self.host} timed out. (connect timeout={self.timeout})"
            ) from err
        raise NewConnectionError(self, f"Failed to establish a new connection: {err}") from err


class PinnedHTTPConnection(_PinnedConnectionMixin, HTTPConnection):
    pass


class PinnedHTTPSConnection(_PinnedConnectionMixin, HTTPSConnection):
    pass


class _PinnedHTTPPool(HTTPConnectionPool):
    ConnectionCls = PinnedHTTPConnection


class _PinnedHTTPSPool(HTTPSConnectionPool):
    ConnectionCls = PinnedHTTPSConnection


class PinnedAdapter(HTTPAdapter):
    """requests adapter whose pools only ever build pinned connections."""

    pool_classes = {"http": _PinnedHTTPPool, "https": _PinnedHTTPSPool}

    def __init__(self) -> None:
        # max_retries=0: a blocked destination must surface once, not be retried
        # inside urllib3 (it is not retryable anywhere, see is_blocked_destination).
        super().__init__(max_retries=0)

    def init_poolmanager(self, *args, **kwargs) -> None:
        super().init_poolmanager(*args, **kwargs)
        # Before any pool exists: pools are only created on the first request.
        self.poolmanager.pool_classes_by_scheme = dict(self.pool_classes)

    def proxy_manager_for(self, proxy, **proxy_kwargs):
        # Through a proxy the proxy resolves and connects, outside this check.
        raise ValueError("Proxies are not permitted for pinned outbound requests")


class NoRedirectSession(requests.Session):
    """Never prepares a redirect. Its callers pass allow_redirects=False and handle a
    3xx themselves; requests still prepared ``Response.next`` for one, which
    reads the redirect's body whole, outside the byte cap."""

    def resolve_redirects(self, *_args, **_kwargs):
        return iter(())


def pinned_session(adapter_cls: type[PinnedAdapter] = PinnedAdapter,
                   session_cls: type[requests.Session] = requests.Session) -> requests.Session:
    """A Session that resolves and connects locally, to approved addresses only."""
    session = session_cls()
    session.trust_env = False  # an ambient HTTPS_PROXY would bypass the pin
    session.mount("http://", adapter_cls())
    session.mount("https://", adapter_cls())
    return session


def is_blocked_destination(exc: BaseException) -> bool:
    """True if ``exc`` was caused by a BlockedDestinationError at connect time.

    requests wraps it as ConnectionError(MaxRetryError(reason=...)), so walk the
    cause/context chain, ``.reason`` and ``args``, visiting each object once.
    """
    seen: set[int] = set()
    stack: list[object] = [exc]
    while stack:
        cur = stack.pop()
        if not isinstance(cur, BaseException) or id(cur) in seen:
            continue
        seen.add(id(cur))
        if isinstance(cur, BlockedDestinationError):
            return True
        stack.extend((cur.__cause__, cur.__context__, getattr(cur, "reason", None), *cur.args))
    return False


def log_host(url: str | None) -> str:
    """The host of ``url`` for a log line, or "?"; never raises.

    urlparse raises ValueError on a malformed authority (bad IPv6 brackets, a
    fullwidth slash under NFKC) with the raw netloc IN THE MESSAGE. A webhook
    URL, or a receiver's Location header, can carry a credential there, and an
    uncaught exception would put it in Celery's failure log and result backend.
    """
    try:
        return urlparse(url or "").hostname or "?"
    except (ValueError, TypeError):
        return "?"
