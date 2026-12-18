"""Publish Celery messages without blocking the API event loop (Phase 2b).

`.delay()` / `.apply_async()` are synchronous: on the loop, a slow or stalled broker
stops every request in the process. Standard library only: `src.api` imports every
router at import time, so anything else here risks a cycle.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import threading
from collections.abc import Callable

PUBLISH_BOUND_S = 3.0
_THREADS = 4
_MAX_OUTSTANDING = 64  # running + queued; past it a publish is refused at once
_slots = threading.BoundedSemaphore(_MAX_OUTSTANDING)
_pool = concurrent.futures.ThreadPoolExecutor(_THREADS, thread_name_prefix="task-publish")
# publish_durable only. Not asyncio's default executor: a broker stall would also hold
# the threads its DNS lookups run on.
_durable_pool = concurrent.futures.ThreadPoolExecutor(2, thread_name_prefix="task-publish-durable")


class PublishBusyError(Exception):
    """The publisher is full. The message was definitely NOT submitted."""


async def publish(fn: Callable[[], object]) -> None:
    """Run ``fn`` (a lambda around one ``.delay`` / ``.apply_async``) on the publish pool.

    Raises PublishBusyError (never submitted), TimeoutError after PUBLISH_BOUND_S, or
    whatever the broker raised. The last two are AMBIGUOUS: the message may still be
    delivered. Pass plain values into ``fn``, never ORM objects: it runs on a thread.
    """
    if not _slots.acquire(blocking=False):
        raise PublishBusyError
    abandoned = threading.Event()

    def run() -> None:
        try:
            # A call whose request gave up while it was queued is skipped. It keeps its
            # slot until here, so a stall can never queue more than _MAX_OUTSTANDING.
            if not abandoned.is_set():
                fn()
        finally:
            _slots.release()

    try:
        future = _pool.submit(run)
    except BaseException:
        _slots.release()
        raise
    try:
        async with asyncio.timeout(PUBLISH_BOUND_S):
            await _uncancelled(future)  # cancelling would free nothing but the waiter
    except (TimeoutError, asyncio.CancelledError):
        abandoned.set()
        raise


async def publish_durable(fn: Callable[[], object]) -> None:
    """publish() for a message nothing else recovers: never refused, never abandoned.

    Handed to its thread before the first await, so a request cancelled right after its
    commit still publishes. Waits out the broker's own retries; raises what it raised.
    """
    await _uncancelled(_durable_pool.submit(fn))


async def _uncancelled(future: concurrent.futures.Future) -> None:
    """Wait for ``future``; cancelling the wait leaves the call itself alone."""
    waiter = asyncio.wrap_future(future)
    # A call outliving its request may fail with nobody left to read the exception.
    waiter.add_done_callback(lambda f: f.cancelled() or f.exception())
    await asyncio.shield(waiter)
