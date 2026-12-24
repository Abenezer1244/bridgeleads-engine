"""Sending files and streams without holding memory, slots or connections for a slow client.

Used by the lead downloads (routes/jobs.py, routes/batches.py) and the job log stream.
"""

import asyncio
import contextlib
import logging
import tempfile
import threading
from collections.abc import Iterator

from fastapi import HTTPException, status
from fastapi.responses import StreamingResponse

_logger = logging.getLogger("api.download_spool")

# The built CSV waits in a temporary file while it is sent: in memory up to this size, on
# disk past it.
_SPOOL_BYTES = 2 * 1024 * 1024
_SEND_BYTES = 64 * 1024
# All files waiting in this process together: slow clients may fill this, never the disk.
_SPOOL_TOTAL_BYTES = 512 * 1024 * 1024


class DownloadSpool:
    """A temporary file counted against _SPOOL_TOTAL_BYTES until it is closed."""

    _lock = threading.RLock()  # writes run in worker threads; re-entrant for __del__
    total = 0

    def __init__(self):
        self.file = tempfile.SpooledTemporaryFile(max_size=_SPOOL_BYTES)
        self._size = 0

    def write(self, data: bytes) -> None:
        with self._lock:
            if DownloadSpool.total + len(data) > _SPOOL_TOTAL_BYTES:
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Too many downloads in progress. Please try again shortly.",
                    headers={"Retry-After": "30"},
                )
            DownloadSpool.total += len(data)
            self._size += len(data)
        self.file.write(data)

    def chunks(self) -> Iterator[bytes]:
        return iter(lambda: self.file.read(_SEND_BYTES), b"")

    def close(self) -> None:
        try:
            self.file.close()
        finally:
            with self._lock:
                DownloadSpool.total -= self._size
                self._size = 0

    __del__ = close  # a response that is built but never sent (the session's commit failed)


class ClosingStreamingResponse(StreamingResponse):
    """A StreamingResponse that always runs `on_close` when the response ends,
    however it ends. Starlette can return without closing the body iterator when
    a send fails, and an iterator that never started has no `finally` to run; the
    temporary file of leads would then wait for garbage collection. `on_close` must
    be idempotent.

    `seconds` cuts the whole response after that long, a send blocked on a client that
    stopped reading included, unless the body gives it more with `extend`. The cut is
    not an application error: the server closes the unfinished connection.
    """

    def __init__(self, *args, on_close, seconds: float | None = None, **kwargs):
        super().__init__(*args, **kwargs)
        self._on_close = on_close
        self._timeout = None if seconds is None else asyncio.timeout(seconds)

    def extend(self, seconds: float) -> None:
        """Cut it `seconds` from now instead."""
        self._timeout.reschedule(asyncio.get_running_loop().time() + seconds)

    async def __call__(self, scope, receive, send):
        try:
            async with self._timeout or contextlib.nullcontext():
                await super().__call__(scope, receive, send)
        except TimeoutError:
            if self._timeout is None or not self._timeout.expired():
                raise
            _logger.info("response cut: the client stopped reading")
        finally:
            await self._on_close()
