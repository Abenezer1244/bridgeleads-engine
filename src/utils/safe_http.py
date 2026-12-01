"""SSRF-safe outbound HTTP for server-side fetches.

Server-side `requests.get` calls that fetch a URL taken from scraped page
content (EagleWeb detail hrefs) or from DB config (county GIS endpoints) are
SSRF vectors. This module centralizes the safe path:

- validate through ``validate_scraping_target(resolve=True)`` so a host that
  resolves to a private/loopback/metadata IP is rejected (DNS-rebinding aware);
- ``allow_redirects=False`` so a 3xx can't bounce the request to an internal
  host after validation;
- optional ``same_origin_as`` pin so session cookies are only ever sent to the
  exact origin (scheme + host + port) that issued them — never a sibling or
  attacker host scraped out of the page.

Lives in utils (not on BridgeScraper) so plain enrichment modules like
``county_gis`` can use it without importing the scraper base class.
"""
import time
from urllib.parse import urljoin, urlparse

import requests

from src.api.middleware.security import _normalize_hostname, validate_scraping_target
from src.utils.pinned_http import (
    DeadlineGuard,
    is_blocked_destination,
    pinned_session,
    run_within,
)

_DEFAULT_PORTS = {"http": 80, "https": 443}

# Pinned (audit #5, S3-08): the socket goes only to an address the SSRF policy
# approved, resolved in the same step, so a DNS answer that changes between
# validate_scraping_target and the connect (rebinding) cannot reach an internal
# host. No proxies, ambient or explicit: a proxy would resolve for us.
class _NoRedirectSession(requests.Session):
    """Never prepares a redirect. Every request here passes allow_redirects=False and
    handles a 3xx itself; requests still prepared ``Response.next`` for one, which
    reads the redirect's body whole, outside the byte cap."""

    def resolve_redirects(self, *_args, **_kwargs):
        return iter(())


_SESSION = pinned_session(session_cls=_NoRedirectSession)


def _get(url: str, session: requests.Session | None = None, **kwargs) -> requests.Response:
    """``_SESSION.get``, with a connect-time SSRF refusal raised as the ValueError
    every caller already handles for a refused target."""
    try:
        return (session or _SESSION).get(url, **kwargs)
    except requests.RequestException as exc:
        if is_blocked_destination(exc):
            raise ValueError("Scraping target not permitted") from None
        raise


def _port_of(parsed) -> int | None:
    return parsed.port if parsed.port is not None else _DEFAULT_PORTS.get(parsed.scheme)


def same_origin(url: str, ref: str) -> bool:
    """True if ``url`` and ``ref`` share scheme + normalized host + port.

    Exact origin match — NOT subdomain-aware. ``portal.county.gov`` cookies
    must never reach ``evil.county.gov``.
    """
    a, b = urlparse(url), urlparse(ref)
    return (
        a.scheme == b.scheme
        and _normalize_hostname(a.hostname or "") == _normalize_hostname(b.hostname or "")
        and _port_of(a) == _port_of(b)
    )


# Byte budget for an in-memory response body. County portals and GIS endpoints
# return HTML/JSON measured in KB to low MB; this bounds a hostile or malformed
# source streaming an endless body, or a decompression bomb, into worker memory.
# Deliberately NOT applied to bulk county files — those go through
# safe_download_to_file(), which already streams to disk under its own cap
# (_stream_capped). Overridable per call for a known-large endpoint.
_MAX_RESPONSE_BYTES = 16 * 1024 * 1024


def _read_capped(resp: requests.Response, max_bytes: int,
                 deadline: float | None = None) -> requests.Response:
    """Materialize a streamed response under a byte budget.

    Reads via iter_content and stores the result on the Response, so callers
    keep using .text / .json() / .content exactly as before — the cap is
    invisible until it trips, at which point the connection is closed and a
    ValueError is raised rather than letting the body exhaust memory.

    Checks the advertised Content-Length first as a cheap reject, but does NOT
    trust it: a hostile server can understate or omit it, so the streamed read
    is the authoritative limit.
    """
    declared = resp.headers.get("Content-Length")
    if declared and declared.isdigit() and int(declared) > max_bytes:
        resp.close()
        raise ValueError(
            f"Response body too large: Content-Length {declared} exceeds {max_bytes}"
        )

    chunks: list[bytes] = []
    total = 0
    # With a deadline, one network receive at a time so a body that keeps dripping
    # bytes inside the read timeout cannot hold the caller past it.
    source = (resp.iter_content(chunk_size=64 * 1024) if deadline is None
              else _deadline_chunks(resp, 64 * 1024, deadline))
    try:
        for chunk in source:
            if not chunk:
                continue
            total += len(chunk)
            if total > max_bytes:
                raise ValueError(
                    f"Response body exceeded {max_bytes} bytes while streaming"
                )
            chunks.append(chunk)
    finally:
        if total > max_bytes:
            resp.close()

    resp._content = b"".join(chunks)  # noqa: SLF001 — the supported way to back .text/.json()
    resp._content_consumed = True  # noqa: SLF001
    return resp


def safe_get(
    url: str,
    *,
    same_origin_as: str | None = None,
    require_allowlisted: bool = False,
    params: dict | None = None,
    cookies: dict | None = None,
    headers: dict | None = None,
    timeout: int = 10,
    max_bytes: int = _MAX_RESPONSE_BYTES,
    deadline: float | None = None,
) -> requests.Response:
    """SSRF-guarded ``requests.get``. Raises ``ValueError`` if not permitted.

    ``deadline`` (a ``time.monotonic()`` value) bounds the body read's wall time;
    past it the read stops with ``requests.exceptions.ReadTimeout``.

    Args:
        url: absolute URL to fetch (resolve relative hrefs before calling).
        same_origin_as: if set, ``url`` must be the same origin or the call is
            refused — use this whenever ``cookies`` carry an authenticated
            session so they can't leak cross-origin.
        require_allowlisted: pass True to also require the host be on the
            scrape allowlist; default False (block private/metadata IPs and
            resolve, but allow any public host — for GIS/3rd-party endpoints).
    """
    if deadline is None:
        validate_scraping_target(url, require_allowlisted=require_allowlisted, resolve=True)
    else:  # its DNS lookup counts against the deadline too
        try:
            run_within(deadline, lambda: validate_scraping_target(
                url, require_allowlisted=require_allowlisted, resolve=True))
        except TimeoutError as exc:
            raise _past_deadline() from exc
    if same_origin_as is not None and not same_origin(url, same_origin_as):
        raise ValueError("Refusing to send request to a different origin")
    kwargs = {
        "params": params,
        "cookies": cookies,
        "headers": headers,
        "timeout": timeout,
        "allow_redirects": False,  # a 3xx must not bounce us to an internal host
        "stream": True,  # so _read_capped can abort before the body exhausts memory
    }
    if deadline is None:
        return _read_capped(_get(url, **kwargs), max_bytes)
    return _get_by_deadline(url, deadline, max_bytes, kwargs)


def _past_deadline() -> requests.exceptions.ReadTimeout:
    return requests.exceptions.ReadTimeout("request exceeded its deadline")


def _get_by_deadline(url: str, deadline: float, max_bytes: int, kwargs: dict) -> requests.Response:
    """The whole request (connect, TLS, headers, body) within ``deadline``.

    A fresh pinned session so the connection is opened under the guard, which shuts
    it down at the deadline. A transport failure past the deadline is a ReadTimeout,
    the transient error the callers already retry; SSRF and size-cap ValueErrors pass
    through unchanged."""
    if time.monotonic() >= deadline:
        raise _past_deadline()
    session = pinned_session(session_cls=_NoRedirectSession)
    try:
        with DeadlineGuard(deadline):
            try:
                resp = _read_capped(_get(url, session=session, **kwargs), max_bytes, deadline)
            except ValueError:
                raise
            except (requests.RequestException, OSError) as exc:
                if time.monotonic() >= deadline:
                    raise _past_deadline() from exc
                raise
        if time.monotonic() > deadline:
            raise _past_deadline()
        return resp
    finally:
        session.close()


_REDIRECT_CODES = (301, 302, 303, 307, 308)


def safe_get_following(
    url: str,
    *,
    require_allowlisted: bool = False,
    require_https: bool = False,
    headers: dict | None = None,
    timeout: int = 10,
    max_redirects: int = 5,
    max_bytes: int = _MAX_RESPONSE_BYTES,
) -> requests.Response:
    """Like ``safe_get`` but follows redirects, re-validating EVERY hop.

    For trusted-but-redirecting endpoints (e.g. a CDN that 302s to the actual
    object). `requests`' own redirect-following would jump to a `Location`
    without re-checking it — letting a validated public URL bounce to an
    internal/metadata host. Here each hop (initial URL AND every `Location`)
    is validated with `resolve=True`, so a redirect to a blocked target is
    refused. Caps the hop count. Raises `ValueError` on a blocked hop or too
    many redirects.
    """
    current = url
    for _ in range(max_redirects + 1):
        # require_https blocks a scheme downgrade (e.g. an HTTPS URL that 302s
        # to plaintext http://) which would leak a signed URL and allow MITM.
        if require_https and urlparse(current).scheme != "https":
            raise ValueError("HTTPS required for this fetch")
        validate_scraping_target(current, require_allowlisted=require_allowlisted, resolve=True)
        resp = _get(
            current, headers=headers, timeout=timeout, allow_redirects=False, stream=True
        )
        if resp.status_code in _REDIRECT_CODES:
            location = resp.headers.get("Location")
            if not location:
                return _read_capped(resp, max_bytes)
            # A redirect body is never used — close it rather than reading, so a
            # hostile 302 with a huge body cannot be used to burn worker memory
            # across every hop of the redirect chain.
            resp.close()
            current = urljoin(current, location)  # resolve relative Location
            continue
        return _read_capped(resp, max_bytes)
    raise ValueError("Too many redirects")


def safe_download_to_file(
    url: str,
    dest_path: str,
    *,
    max_bytes: int,
    require_allowlisted: bool = False,
    require_https: bool = True,
    follow_redirects: bool = True,
    headers: dict | None = None,
    timeout: int = 30,
    max_redirects: int = 5,
    chunk_size: int = 65536,
    deadline_s: float | None = None,
) -> int:
    """Stream a server-side download to ``dest_path`` with an SSRF guard and a
    hard byte cap. Returns the number of bytes written.

    Unlike ``safe_get`` / ``safe_get_following`` (which materialize the whole
    body in a ``requests.Response`` in RAM), this writes chunks straight to disk
    and ABORTS once the running total exceeds ``max_bytes`` — so a multi-hundred-MB
    or hostile response can't OOM a memory-constrained worker. Every hop (initial
    URL AND each redirect ``Location``) is re-validated with ``resolve=True``, so
    a validated public URL can't bounce to an internal/metadata host.

    Args:
        url: absolute URL to fetch.
        dest_path: file path to stream bytes into (caller owns creation/cleanup).
        max_bytes: hard ceiling; a response exceeding this raises ``ValueError``
            (pass ``Settings.MAX_DOWNLOAD_BYTES``).
        require_allowlisted: also require each hop's host be on the scrape allowlist.
        require_https: refuse a plaintext/scheme-downgraded hop (default True).
        follow_redirects: if False, any 3xx raises instead of being followed.
        deadline_s: optional limit on the whole download's wall time. ``timeout`` only
            bounds each wait for bytes, so a slow drip could otherwise run far past it;
            the check runs between chunks (so it can overrun by one ``timeout`` at most).

    Raises:
        ValueError: blocked hop, scheme downgrade, disallowed/too-many redirects,
            non-200 status, declared-or-streamed size over ``max_bytes``, or an
            empty body. The caller is responsible for removing a partial file.
    """
    if max_bytes <= 0:
        raise ValueError("max_bytes must be positive")

    import time as _time

    deadline = None if deadline_s is None else _time.monotonic() + deadline_s
    current = url
    resp = None
    for _ in range(max_redirects + 1):
        if require_https and urlparse(current).scheme != "https":
            raise ValueError("HTTPS required for this download")
        validate_scraping_target(current, require_allowlisted=require_allowlisted, resolve=True)
        resp = _get(
            current,
            headers=headers,
            timeout=timeout,
            stream=True,
            allow_redirects=False,
        )
        if resp.status_code in _REDIRECT_CODES:
            location = resp.headers.get("Location")
            resp.close()  # release the pooled connection before the next hop
            if not location:
                raise ValueError("Redirect response carried no Location header")
            if not follow_redirects:
                raise ValueError("Refusing to follow a redirect for this download")
            current = urljoin(current, location)
            continue
        break
    else:
        raise ValueError("Too many redirects")

    try:
        if resp.status_code != 200:
            raise ValueError(f"Download failed: HTTP {resp.status_code}")

        # Early reject when the server declares an oversized body (saves bandwidth);
        # the streaming cap below still enforces the limit for chunked/unknown sizes.
        declared = resp.headers.get("Content-Length")
        if declared and declared.isdigit() and int(declared) > max_bytes:
            raise ValueError(
                f"Download too large: declared {declared} bytes > cap {max_bytes}"
            )

        chunks = (resp.iter_content(chunk_size) if deadline is None
                  else _read1_chunks(resp, chunk_size))
        total = _stream_capped(chunks, dest_path, max_bytes, deadline)
    finally:
        resp.close()

    if total == 0:
        raise ValueError("Download produced an empty file")
    return total


def _deadline_chunks(resp, chunk_size: int, deadline: float):
    """_read1_chunks under a wall deadline, checked after every receive AND at end of
    body (a terminating chunk sent late still overruns). Raises the same requests
    exceptions iter_content would, so callers' retry rules are unchanged."""
    import urllib3.exceptions

    def _past() -> None:
        if time.monotonic() > deadline:
            resp.close()
            raise requests.exceptions.ReadTimeout("response body exceeded its deadline")

    try:
        for chunk in _read1_chunks(resp, chunk_size):
            _past()
            yield chunk
    except urllib3.exceptions.ReadTimeoutError as exc:
        raise requests.exceptions.ConnectionError(exc) from exc  # as iter_content does
    except urllib3.exceptions.ProtocolError as exc:
        raise requests.exceptions.ChunkedEncodingError(exc) from exc
    except urllib3.exceptions.DecodeError as exc:
        raise requests.exceptions.ContentDecodingError(exc) from exc
    except urllib3.exceptions.SSLError as exc:
        raise requests.exceptions.SSLError(exc) from exc
    _past()


def _read1_chunks(resp, chunk_size: int):
    """Yield what each single network read returns (urllib3 ``read1``). With a deadline,
    ``iter_content`` is not enough: it waits for a full chunk, so a server dripping bytes
    inside the read timeout could hold it far past the deadline (Codex). ``read1`` returns
    after one receive, so the deadline is checked after every one."""
    while True:
        data = resp.raw.read1(chunk_size, decode_content=True)
        if not data:
            return
        yield data


def _stream_capped(chunks, dest_path: str, max_bytes: int, deadline: float | None = None) -> int:
    """Write an iterable of byte chunks to ``dest_path``, aborting past ``max_bytes``.

    Pure (no network/SSRF) so the size-cap behaviour is unit-testable directly.
    Raises ``ValueError`` the moment the running total exceeds ``max_bytes`` — the
    partial file is left on disk for the caller to clean up.
    """
    import time as _time

    total = 0
    with open(dest_path, "wb") as fh:
        for chunk in chunks:
            if deadline is not None and _time.monotonic() > deadline:
                raise ValueError("Download exceeded its time limit")
            if not chunk:
                continue
            total += len(chunk)
            if total > max_bytes:
                raise ValueError(f"Download exceeded size cap of {max_bytes} bytes")
            fh.write(chunk)
    return total
