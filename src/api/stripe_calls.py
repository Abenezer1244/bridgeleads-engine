"""Run Stripe's blocking SDK without stopping the event loop.

stripe-python is synchronous: one slow answer (STRIPE_TIMEOUT_SECONDS per attempt)
used to stop every request this process was serving, not just the billing one.
"""

import asyncio
import contextvars
import functools
import time
from collections.abc import AsyncIterator, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager

import anyio
import anyio.lowlevel
from fastapi import HTTPException, status

# Each admitted request holds a database connection while it waits on Stripe, and the
# session pooler's connections are finite: so each kind is capped, per process.
_USER_SLOTS = 6
_WEBHOOK_SLOTS = 4
_WEBHOOK_WAIT_S = 15.0
_in_use = {"user": 0, "webhook": 0}

# One thread per slot, plus one for the public founding-offer lookup: a request that
# holds a lock never queues for a thread.
_pool = ThreadPoolExecutor(_USER_SLOTS + _WEBHOOK_SLOTS + 1, thread_name_prefix="stripe")


async def off_loop[T](fn: Callable[[], T]) -> T:
    """Run ``fn`` on a Stripe thread. No database session or ORM row goes in with it."""
    ctx = contextvars.copy_context()
    return await asyncio.get_running_loop().run_in_executor(_pool, ctx.run, fn)


def _busy() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Billing is temporarily unavailable. Please try again later.",
        headers={"Retry-After": "30"},
    )


@asynccontextmanager
async def _slot(kind: str, limit: int, wait_s: float) -> AsyncIterator[None]:
    # Polled, not a Semaphore: that binds to one event loop, and there is no await
    # between the check and the increment.
    deadline = time.monotonic() + wait_s
    while _in_use[kind] >= limit:
        if time.monotonic() >= deadline:
            raise _busy()
        await asyncio.sleep(0.1)
    _in_use[kind] += 1
    try:
        yield
    finally:
        _in_use[kind] -= 1


def user_slot():
    """Refuses at once (503) when full: the caller already holds a connection. Taken after
    sign-in and the rate limit, so nobody can hold one for a request that is refused."""
    return _slot("user", _USER_SLOTS, 0)


def webhook_slot():
    """Waits: call it before the first SQL. A refusal costs Stripe's retry delay."""
    return _slot("webhook", _WEBHOOK_SLOTS, _WEBHOOK_WAIT_S)


def finishes_once_started(slot):
    """Hold one ``slot()``, and once started run to the end even if cancelled.

    Unwinding closes the database session and with it the advisory and row locks. A
    Stripe call cannot be cancelled, so unwinding at once would let a second request
    past those locks while the first was still changing the subscription, and would
    skip the steps that undo a Checkout Session.
    """

    def decorate(handler):
        async def run(*args, **kwargs):
            async with slot():
                return await handler(*args, **kwargs)

        @functools.wraps(handler)
        async def wrapper(*args, **kwargs):
            task = asyncio.create_task(run(*args, **kwargs))
            cancelled = None
            # The scope hides anyio's cancellation, which is otherwise redelivered on
            # every pass of the event loop.
            with anyio.CancelScope(shield=True):
                while not task.done():
                    try:
                        await asyncio.wait({task})
                    except asyncio.CancelledError as exc:
                        cancelled = exc
            try:
                # One the scope hid is raised here, where the caller can still catch it.
                await anyio.lowlevel.checkpoint_if_cancelled()
            except asyncio.CancelledError as exc:
                cancelled = exc
            if cancelled is not None:
                if not task.cancelled():
                    task.exception()  # read, so it is not logged as never retrieved
                raise cancelled
            return task.result()

        return wrapper

    return decorate
