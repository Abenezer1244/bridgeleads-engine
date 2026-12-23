"""Phase 5: rate alerts from the API's response counters, and Celery queue depth.

Beat runs ``check_ops_metrics`` every 5 minutes on the ``celery`` queue. It reads the
per-minute hashes the API writes (src/utils/ops_counters.py) and alerts through
send_ops_alert, so dedup is the existing per-(route, kind, key) cooldown, and every alert
leaves an audit_events row (best effort).

Severity: P1 goes to e-mail AND the incident webhook (OPS_ALERT_WEBHOOK_URL, which opens an
incident); P2 goes to e-mail only. The severity is the cooldown key, so a P2 never mutes a
later P1. Each worker process also keeps its own 30-minute minimum per alert, because the
Redis cooldown sends anyway when Redis is down, which is exactly when this check repeats.

Windows are whole minutes ending at least a minute ago (the API flushes every 15 s). With
5-minute ticks a minute can fall in two windows or, with beat jitter, in none: accepted for
rate alerts. Stalled jobs are not checked here: watchdog_stuck_jobs already re-queues
unstarted jobs after 10 minutes and alerts on permanent failure.
Thresholds are initial values, tuned from real traffic later (docs/loadtest/MONITORING.md).
"""
from __future__ import annotations

import time

from src.config import settings
from src.utils import ops_counters
from src.utils.logger import setup_logger

_logger = setup_logger("worker.ops_metrics")

_WINDOW_MIN = 5
_LONG_WINDOW_MIN = 60
_LOCAL_MIN_INTERVAL_S = 1800

MIN_REQUESTS = 50  # below this a 5xx ratio is noise
P1_5XX_RATIO = 0.05
P2_5XX_RATIO = 0.02
SPIKE_429_COUNT = 300  # in 5 min, AND
SPIKE_429_RATIO = 0.10  # of all requests
SIGNUP_MIN = 10  # real attempts (auth-busy refusals excluded)
P1_SIGNUP_FAIL_RATIO = 0.20
SLOW_SIGNUP_MIN_FAILS = 3  # 60-min rule, for low traffic: at least this many failures, AND
SLOW_SIGNUP_FAIL_RATIO = 0.50
BUSY_SIGNUP_RATIO = 0.50  # auth-busy refusals / all signups, with >= SIGNUP_MIN signups
SILENT_AFTER_S = 900  # no flush from this API process (or any) for this long
FORGET_AFTER_S = 7200  # a process silent this long is dropped from the freshness hash
QUEUE_DEPTH_MAX = 500  # ready messages per Celery queue
QUEUES = ("celery", "scrape-priority", "scrape", "enrichment", "webhooks")
WEBHOOK_WAIT_MAX_S = {"event": 300, "delivery": 600}  # src/workers/webhooks.backlog_ages

_local_last: dict[tuple[str, str], float] = {}


def window_end(now_s: float) -> int:
    """The newest minute bucket to read: complete, and at least a minute old."""
    return int(now_s // 60) - 2


def _sum(r, minutes: range) -> dict[str, int]:
    pipe = r.pipeline(transaction=False)
    for m in minutes:
        pipe.hgetall(ops_counters.MINUTE_KEY.format(m))
    out: dict[str, int] = {}
    for h in pipe.execute():
        for f, v in h.items():
            f = f.decode() if isinstance(f, bytes) else f
            out[f] = out.get(f, 0) + int(v)
    return out


def _queue_depths(queues=QUEUES) -> dict[str, int]:
    from src.workers import app

    with app.connection_for_read() as conn:
        ch = conn.default_channel
        # _size sums the queue's priority sub-lists with kombu's own key naming and prefix
        # (kombu 5.x; tests/test_ops_metrics.py checks a priority message is counted)
        return {q: int(ch._size(q)) for q in queues}


def evaluate(now_s: float, short: dict[str, int] | None, long: dict[str, int] | None,
             fresh: dict[str, float] | None,
             depths: dict[str, int] | None,
             webhooks: dict[str, float] | None = None) -> list[tuple[str, str, str, str]]:
    """The alerts these readings call for, as (severity, kind, subject, body). Pure.
    None for a reading means it could not be taken (that alert is raised by the caller)."""
    alerts = []
    if fresh is not None:
        newest = max(fresh.values(), default=None)
        if newest is None or now_s - newest > SILENT_AFTER_S:
            age = "never" if newest is None else f"{int(now_s - newest)} s ago"
            alerts.append(("P2", "metrics_silent", "API metrics pipeline silent",
                           f"No API process has flushed its response counters to Redis since: "
                           f"{age}. Every rate alert is blind until it resumes. Check the API "
                           "is up and can reach Redis."))
        else:
            stale = sorted(p for p, ts in fresh.items() if SILENT_AFTER_S < now_s - ts <= FORGET_AFTER_S)
            if stale:
                alerts.append(("P2", "metrics_process_stale",
                               f"{len(stale)} API process(es) stopped flushing metrics",
                               f"Processes {', '.join(stale)} have not flushed counters for over "
                               f"{SILENT_AFTER_S // 60} min while others did, and did not shut "
                               "down cleanly: crashed, wedged, or cut off from Redis. Their "
                               "traffic is missing from the rates."))
    if short is not None:
        total, five = short.get("total", 0), short.get("5xx", 0)
        if total >= MIN_REQUESTS:
            ratio = five / total
            sev = "P1" if ratio > P1_5XX_RATIO else "P2" if ratio > P2_5XX_RATIO else None
            if sev:
                alerts.append((sev, "metrics_5xx", f"API 5xx rate {ratio:.1%} over 5 min",
                               f"{five} of {total} responses were 5xx in the last {_WINDOW_MIN} "
                               f"min (503: {short.get('503', 0)})."))
        c429 = short.get("429", 0)
        if c429 >= SPIKE_429_COUNT and total and c429 / total > SPIKE_429_RATIO:
            alerts.append(("P2", "metrics_429", f"Rate-limit spike: {c429} 429s in 5 min",
                           f"{c429} of {total} responses were 429 in the last {_WINDOW_MIN} min."))
        signups, busy = short.get("signup", 0), short.get("signup_busy", 0)
        real, fails = signups - busy, short.get("signup_5xx", 0)
        p1_signup = real >= SIGNUP_MIN and fails / real > P1_SIGNUP_FAIL_RATIO
        if p1_signup:
            alerts.append(("P1", "metrics_signup", f"Signups failing: {fails} of {real} in 5 min",
                           f"{fails} of {real} signup attempts answered 5xx in the last "
                           f"{_WINDOW_MIN} min ({busy} auth-busy refusals, which the website "
                           "retries, not counted)."))
        if signups >= SIGNUP_MIN and busy / signups > BUSY_SIGNUP_RATIO:
            alerts.append(("P2", "metrics_signup_busy",
                           f"Signup capacity: {busy} of {signups} refused busy",
                           f"{busy} of {signups} signups were refused 'auth-busy' (password-hash "
                           f"slots full) in the last {_WINDOW_MIN} min. The website retries them; "
                           "sustained, it means more API capacity (SIGNUP_HASH_SLOTS / replicas)."))
        if long is not None and not p1_signup:  # the hour catches slow failures at any volume
            l_real = long.get("signup", 0) - long.get("signup_busy", 0)
            l_fails = long.get("signup_5xx", 0)
            if l_fails >= SLOW_SIGNUP_MIN_FAILS and l_real and l_fails / l_real > SLOW_SIGNUP_FAIL_RATIO:
                alerts.append(("P2", "metrics_signup",
                               f"Signups failing: {l_fails} of {l_real} in 60 min",
                               f"{l_fails} of {l_real} signup attempts answered 5xx in the last "
                               f"{_LONG_WINDOW_MIN} min (auth-busy refusals not counted)."))
    for q, depth in (depths or {}).items():
        if depth > QUEUE_DEPTH_MAX:
            alerts.append(("P2", f"queue_depth:{q}", f"Celery queue '{q}' backlog: {depth}",
                           f"{depth} messages are waiting in '{q}' (threshold {QUEUE_DEPTH_MAX}). "
                           "Workers for it may be down or too few."))
    for what, age in (webhooks or {}).items():
        if age > WEBHOOK_WAIT_MAX_S[what]:
            alerts.append(("P2", f"webhook_backlog:{what}", f"Webhook {what} waiting {int(age // 60)} min",
                           f"The oldest webhook {what} has waited {int(age)} s. Check beat, and that a "
                           "worker consumes the 'webhooks' queue."))
    return alerts


def _read_counters(now_s: float):
    import redis as sync_redis

    end = window_end(now_s)
    r = sync_redis.from_url(settings.REDIS_URL, **settings.redis_kwargs())
    try:
        short = _sum(r, range(end - _WINDOW_MIN + 1, end + 1))
        long = _sum(r, range(end - _LONG_WINDOW_MIN + 1, end + 1))
        fresh = {}
        for p, ts in r.hgetall(ops_counters.FRESH_KEY).items():
            p = p.decode() if isinstance(p, bytes) else p
            if now_s - float(ts) > FORGET_AFTER_S:
                r.hdel(ops_counters.FRESH_KEY, p)  # long gone: stop reporting it
            else:
                fresh[p] = float(ts)
    finally:
        r.close()
    return short, long, fresh


def _send(sev: str, kind: str, subject: str, body: str, now_s: float) -> None:
    from src.workers.ops_alerts import send_ops_alert

    last = _local_last.get((kind, sev))
    if last is not None and now_s - last < _LOCAL_MIN_INTERVAL_S:
        return  # this process sent it recently (the Redis cooldown may be down too)
    _local_last[(kind, sev)] = now_s
    send_ops_alert(kind, sev, f"[{sev}] {subject}", body, webhook=sev == "P1")


def check_ops_metrics() -> list[tuple[str, str, str, str]]:
    """Read the counters and queues, send what evaluate() calls for. Never raises: each
    reading that fails becomes its own alert and the others are still judged."""
    now_s = time.time()
    alerts: list[tuple[str, str, str, str]] = []
    try:
        short, long, fresh = _read_counters(now_s)
    except Exception as exc:  # noqa: BLE001 - the store itself is the incident
        _logger.error("ops metrics: counters unreadable: %s", type(exc).__name__)
        short = long = fresh = None
        alerts.append(("P2", "metrics_store", "API metrics unreadable",
                       f"The ops metrics check could not read Redis ({type(exc).__name__}). "
                       "Rate alerts are blind until it can."))
    try:
        depths = _queue_depths()
    except Exception as exc:  # noqa: BLE001 - judge the rest anyway
        _logger.error("ops metrics: queue depth unreadable: %s", type(exc).__name__)
        depths = None
        alerts.append(("P2", "queue_depth_unreadable", "Celery queue depth unreadable",
                       f"The ops metrics check could not read the broker ({type(exc).__name__})."))
    webhooks = None
    if settings.PUBLIC_API_ENABLED:
        try:
            from src.workers.webhooks import backlog_ages

            webhooks = backlog_ages()
        except Exception as exc:  # noqa: BLE001 - judge the rest anyway
            _logger.error("ops metrics: webhook backlog unreadable: %s", type(exc).__name__)
            alerts.append(("P2", "webhook_backlog_unreadable", "Webhook backlog unreadable",
                           f"The ops metrics check could not read it ({type(exc).__name__})."))
    alerts += evaluate(now_s, short, long, fresh, depths, webhooks)
    for sev, kind, subject, body in alerts:
        try:
            _send(sev, kind, subject, body, now_s)
        except Exception as exc:  # noqa: BLE001 - send_ops_alert never raises; belt and braces
            _logger.error("ops metrics: send failed [%s]: %s", kind, type(exc).__name__)
    _logger.info("ops metrics: %s, queues %s, %d alert(s)", short, depths, len(alerts))
    return alerts
