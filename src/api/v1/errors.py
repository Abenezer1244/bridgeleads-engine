"""The /api/v1 response contract: one error envelope, a server request id, no-store.

Every v1 response, success or error, carries ``X-Request-Id`` and ``Cache-Control:
no-store`` (``PublicApiEdge``). Every v1 error body is::

    {"error": {"type": ..., "code": ..., "message": ..., "request_id": ...}}

plus ``details`` (field locations and safe messages, never the rejected values) on a
422. The request id is generated here, never taken from the client, and is the id
logged and sent to error tracking with an unexpected failure.

Layout: ``PublicApiDispatch`` (main.py, the dashboard app's innermost middleware)
hands every request under the /api/v1 prefix to ``PublicApiEdge`` before the dashboard
router or its exception handlers see it; a route mount would miss paths its regex does
not match (a decoded newline). ``PublicApiEdge`` (request id, headers, the feature flag)
wraps the v1 FastAPI app, whose ``CatchAll`` middleware answers an unexpected exception
once, so it never reaches the dashboard app's own 500 handler.
"""

from __future__ import annotations

import logging
import time
import uuid
from contextlib import asynccontextmanager

import sentry_sdk
from fastapi import Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.datastructures import MutableHeaders
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.cors import CORSMiddleware
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from src.api.errors import is_database_lock_contention, is_database_unavailable
from src.api.middleware.database_unavailable import (
    LOCK_RETRY_AFTER_SECONDS,
    RETRY_AFTER_SECONDS,
)
from src.config import settings
from src.utils.error_tracking import tag_request_ref
from src.utils.ops_counters import mark

_logger = logging.getLogger("api.v1")

PREFIX = "/api/v1"

_TYPES = {
    400: "invalid_request_error", 401: "authentication_error", 402: "billing_error",
    403: "permission_error", 404: "not_found_error", 405: "invalid_request_error",
    409: "conflict_error", 422: "invalid_request_error", 429: "rate_limit_error",
}
_DEFAULT_CODES = {
    400: "bad_request", 401: "unauthorized", 402: "payment_required", 403: "forbidden",
    404: "not_found", 405: "method_not_allowed", 409: "conflict", 422: "invalid_request",
    429: "rate_limited", 503: "service_unavailable",
}
_DEFAULT_MESSAGES = {
    404: "Not found.", 405: "Method not allowed.", 429: "Too many requests.",
    503: "Service temporarily unavailable. Retry later.",
}
# Headers an error keeps from the exception that raised it.
_KEPT_HEADERS = ("retry-after", "www-authenticate", "allow")
# Safe sentences per pydantic error type. A validator's own `msg` can quote the value it
# rejected, so it is never sent; an unlisted type gets the generic sentence.
_FIELD_MESSAGES = {
    "missing": "Field required.",
    "extra_forbidden": "Unknown field.",
    "json_invalid": "Malformed JSON.",
    "int_parsing": "Must be an integer.",
    "int_type": "Must be an integer.",
    "bool_parsing": "Must be true or false.",
    "string_type": "Must be a string.",
    "string_too_short": "Too short.",
    "string_too_long": "Too long.",
    "too_short": "Too few items.",
    "too_long": "Too many items.",
    "greater_than": "Too small.",
    "greater_than_equal": "Too small.",
    "less_than": "Too large.",
    "less_than_equal": "Too large.",
    "literal_error": "Not an allowed value.",
    "enum": "Not an allowed value.",
    "uuid_parsing": "Must be a UUID.",
    "uuid_type": "Must be a UUID.",
    "datetime_parsing": "Must be an ISO 8601 date-time.",
    "datetime_from_date_parsing": "Must be an ISO 8601 date-time.",
    "date_parsing": "Must be an ISO 8601 date.",
    "date_from_datetime_parsing": "Must be an ISO 8601 date.",
}


class V1Error(StarletteHTTPException):
    """A v1 refusal with its stable machine ``code``."""

    def __init__(self, status_code: int, code: str, message: str,
                 headers: dict[str, str] | None = None) -> None:
        super().__init__(status_code=status_code, detail=message, headers=headers)
        self.code = code


# Reads that scan an account's history are bounded per statement; shortcut: a per-
# statement cap, not a request deadline. Upgrade with indexed stored columns (todo.md).
STATEMENT_TIMEOUT_MS = 10_000


@asynccontextmanager
async def statement_deadline(db: AsyncSession, timeout_ms: int | None = None):
    """Cap every statement of this transaction; a statement that runs out is a 503
    query_timeout (Retry-After 5), never a 500. Other database errors pass through."""
    ms = STATEMENT_TIMEOUT_MS if timeout_ms is None else timeout_ms
    await db.execute(text(f"SET LOCAL statement_timeout = {int(ms)}"))
    try:
        yield
    except DBAPIError as exc:
        if getattr(exc.orig, "sqlstate", None) != "57014":  # query_canceled
            raise
        mark(query_timeout=True)
        # The 5xx handler shows its generic text; the code tells the client what happened.
        raise V1Error(503, "query_timeout", "Service unavailable.",
                      headers={"Retry-After": "5"}) from None


def _type(status: int) -> str:
    return _TYPES.get(status, "api_error" if status >= 500 else "invalid_request_error")


def request_id_of(scope: Scope) -> str:
    return scope.get("state", {}).get("request_id", "")


def envelope(scope: Scope, status: int, code: str, message: str, *,
             details: list | None = None,
             headers: dict[str, str] | None = None) -> JSONResponse:
    body: dict = {"type": _type(status), "code": code, "message": message,
                  "request_id": request_id_of(scope)}
    if details is not None:
        body["details"] = details
    return JSONResponse(status_code=status, content={"error": body}, headers=headers)


async def http_error(request: Request, exc: StarletteHTTPException) -> JSONResponse:
    status = exc.status_code
    code = getattr(exc, "code", None) or _DEFAULT_CODES.get(
        status, "internal_error" if status >= 500 else "error")
    if status >= 500:  # never a detail an internal path chose for a 5xx
        message = _DEFAULT_MESSAGES.get(status, "Internal error.")
    elif isinstance(exc, V1Error) or (isinstance(exc.detail, str) and status not in (404, 405)):
        message = exc.detail
    else:
        message = _DEFAULT_MESSAGES.get(status, "Request refused.")
    kept = {k: v for k, v in (exc.headers or {}).items() if k.lower() in _KEPT_HEADERS}
    return envelope(request.scope, status, code, message, headers=kept or None)


async def validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
    details = [{"loc": list(e.get("loc", ())), "type": e.get("type"),
                "message": _FIELD_MESSAGES.get(e.get("type"), "Invalid value.")}
               for e in exc.errors()]
    return envelope(request.scope, 422, "invalid_request", "The request is not valid.",
                    details=details)


def _report(exc: Exception, scope: Scope, what: str) -> None:
    rid = request_id_of(scope)
    route = getattr(scope.get("route"), "path", "<unmatched>")
    tag_request_ref(rid)
    sentry_sdk.capture_exception(exc)
    _logger.error("v1 %s request_id=%s method=%s route=%s", what, rid, scope.get("method"),
                  route, exc_info=exc)


class CatchAll:
    """Innermost v1 middleware: an exception that escapes the routes is reported and
    answered here, once, and never re-raised. Re-raising would carry it into the
    dashboard app's 500 handler, which logs and reports it again under a second
    reference. After the response started nothing more can be sent: the failure is
    reported and the response is left as it is (an unfinished one is cut off)."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        started = False

        async def _send(message: Message) -> None:
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
            await send(message)

        try:
            await self.app(scope, receive, _send)
        except Exception as exc:
            if started:
                _report(exc, scope, "error after the response started")
                return
            lock = is_database_lock_contention(exc)
            if lock or is_database_unavailable(exc):
                rid = request_id_of(scope)
                route = getattr(scope.get("route"), "path", "<unmatched>")
                _logger.error("v1 database %s request_id=%s method=%s route=%s",
                              "lock wait" if lock else "unavailable", rid,
                              scope.get("method"), route, exc_info=exc)
                retry = LOCK_RETRY_AFTER_SECONDS if lock else RETRY_AFTER_SECONDS
                response = envelope(scope, 503, "service_unavailable", _DEFAULT_MESSAGES[503],
                                    headers={"Retry-After": str(retry)})
            else:
                _report(exc, scope, "unhandled error")
                response = envelope(scope, 500, "internal_error", "Internal error.")
            await response(scope, receive, send)


MAX_BODY_BYTES = 64 * 1024  # the largest real one, a scraper, is under 2 KB


class PublicApiEdge:
    """Outermost v1 layer: a fresh request id per request, X-Request-Id and no-store on
    every response, a cap on the body, and the PUBLIC_API_ENABLED switch (off: a 404 for every path and
    method, before any route, auth or SQL)."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        rid = uuid.uuid4().hex[:12]
        scope.setdefault("state", {})["request_id"] = rid

        async def _send(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                headers["X-Request-Id"] = rid
                headers["Cache-Control"] = "no-store"
            await send(message)

        if not settings.PUBLIC_API_ENABLED:
            await envelope(scope, 404, "not_found", "Not found.")(scope, receive, _send)
            return
        # Read before the app does, which parses a body before it knows who sent it.
        body, more = b"", True
        while more:
            message = await receive()
            if message["type"] != "http.request":
                return  # gone before it finished asking
            body, more = body + message.get("body", b""), message.get("more_body", False)
            if len(body) > MAX_BODY_BYTES:
                await envelope(scope, 400, "bad_request", "The request body is larger than "
                               f"{MAX_BODY_BYTES // 1024} KB.")(scope, receive, _send)
                return
        waiting = [{"type": "http.request", "body": body, "more_body": False}]

        async def _receive() -> Message:
            return waiting.pop() if waiting else await receive()

        began = time.monotonic()
        try:
            await self.app(scope, _receive, _send)
        finally:  # counted by OpsCounterMiddleware; the route's name, never the path asked for
            mark(v1_op=getattr(scope.get("route"), "name", None) or "unmatched",
                 v1_ms=int((time.monotonic() - began) * 1000))


def is_public_api_path(scope: Scope) -> bool:
    path = scope.get("path", "")
    root = scope.get("root_path", "")
    if root and path.startswith(root):
        path = path[len(root):]
    return path == PREFIX or path.startswith(PREFIX + "/")


class PublicApiDispatch:
    """The dashboard app's innermost middleware: a request under the /api/v1 prefix goes
    to the public API whatever follows the prefix, before the dashboard router (and its
    exception handlers) can answer it."""

    def __init__(self, app: ASGIApp, public_api: ASGIApp) -> None:
        self.app = app
        self.public_api = public_api

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and is_public_api_path(scope):
            child = dict(scope)
            root = scope.get("root_path", "")
            # A server that already stripped its root from `path` gets only the prefix.
            child["root_path"] = (root if scope["path"].startswith(root) else "") + PREFIX
            await self.public_api(child, receive, send)
            return
        await self.app(scope, receive, send)


class CorsExceptPublicApi:
    """The dashboard's CORS, everywhere but /api/v1: the public API is server to server,
    so no browser origin is allowed and a preflight reaches the v1 edge like any request."""

    def __init__(self, app: ASGIApp, **cors) -> None:
        self.app = app
        self.cors = CORSMiddleware(app, **cors)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and is_public_api_path(scope):
            await self.app(scope, receive, send)
        else:
            await self.cors(scope, receive, send)
