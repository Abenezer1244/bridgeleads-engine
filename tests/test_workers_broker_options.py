"""Broker options (pre-launch D7): with acks_late, Redis redelivers an unacked task
once the visibility timeout passes, even while the first worker still runs it."""
from __future__ import annotations

from src.config import settings
from src.config.constants import SCRAPE_TRANSIENT_BACKOFF_SECONDS
from src.workers import app


def test_visibility_outlasts_every_task_reserved_with_the_longest_retry_wait():
    app.loader.import_default_modules()  # register every task module in `include`
    opts = app.conf.broker_transport_options
    longest_wait = max(SCRAPE_TRANSIENT_BACKOFF_SECONDS) + 60  # backoff + enqueue jitter
    limits = {
        name: task.time_limit or app.conf.task_time_limit
        for name, task in app.tasks.items()
        if not name.startswith("celery.")
    }
    assert limits, "no tasks registered"
    worst = max(limits, key=limits.get)
    # The full 600 s margin, not merely "longer".
    assert opts["visibility_timeout"] >= limits[worst] + longest_wait + 600, worst


def test_broker_and_result_backend_sockets_are_bounded():
    t = settings.BROKER_SOCKET_TIMEOUT_S
    opts = app.conf.broker_transport_options
    assert opts["socket_timeout"] == opts["socket_connect_timeout"] == t
    assert app.conf.redis_socket_timeout == app.conf.redis_socket_connect_timeout == t
    # What kombu and the result backend actually hand to redis-py.
    with app.connection_for_write() as conn:
        params = conn.default_channel._connparams()
    assert params["socket_timeout"] == params["socket_connect_timeout"] == t
    backend = app.backend.connparams
    assert backend["socket_timeout"] == backend["socket_connect_timeout"] == t
