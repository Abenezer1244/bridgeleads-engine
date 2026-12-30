"""Accept API requests only with the edge proxy's secret (settings.EDGE_ONLY_MODE).

The secret is the one the rate limiter already checks (rate_limit.EDGE_SECRET_HEADER).
"""

from __future__ import annotations

import logging
import time
import uuid

from fastapi.responses import JSONResponse
from starlette.datastructures import Headers
from starlette.types import ASGIApp, Receive, Scope, Send

from src.api.middleware.rate_limit import EDGE_SECRET_HEADER, edge_secret_accepted
from src.api.v1.errors import envelope, is_public_api_path
from src.config import settings

_logger = logging.getLogger("security.edge_only")

# The platform's health check asks the container itself.
_ALWAYS_ANSWERED = frozenset({"/health", "/ready"})
_LOG_INTERVAL_S = 60.0


class EdgeOnlyMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app
        self._last_log = float("-inf")

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        mode = settings.EDGE_ONLY_MODE
        if (mode == "off" or scope["type"] != "http" or scope["path"] in _ALWAYS_ANSWERED
                or edge_secret_accepted(Headers(scope=scope).getlist(EDGE_SECRET_HEADER))):
            await self.app(scope, receive, send)
            return
        self._log(scope, mode)
        if mode == "report":
            await self.app(scope, receive, send)
            return
        await _refusal(scope)(scope, receive, send)

    def _log(self, scope: Scope, mode: str) -> None:
        """At most one line a minute per process: a flood must not fill the log. The path
        is cut to its first segment, because later ones can hold ids and tokens."""
        now = time.monotonic()
        if now - self._last_log >= _LOG_INTERVAL_S:
            self._last_log = now
            _logger.warning("Request without the edge secret (%s): %s %r", mode,
                            scope["method"], "/" + scope["path"].split("/")[1][:40])


def _refusal(scope: Scope) -> JSONResponse:
    if not is_public_api_path(scope):
        return JSONResponse({"detail": "Forbidden"}, status_code=403)
    # The public API's own contract (src/api/v1/errors.py), whose layer is further in.
    rid = uuid.uuid4().hex[:12]
    scope.setdefault("state", {})["request_id"] = rid
    return envelope(scope, 403, "forbidden", "Forbidden.",
                    headers={"X-Request-Id": rid, "Cache-Control": "no-store"})
