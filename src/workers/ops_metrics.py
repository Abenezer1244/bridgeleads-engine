"""Phase 5: rate alerts from the API's response counters, and Celery queue depth.

Beat runs ``check_ops_metrics`` every 5 minutes on the ``celery`` queue. It reads the
per-minute hashes the API writes (src/utils/ops_counters.py) and alerts through
send_ops_alert, so dedup is the existing per-(route, kind, key) cooldown, and every alert
leaves an audit_events row (best effort).

Severity: P1 goes to e-mail AND the incident webhook (OPS_ALERT_WEBHOOK_URL, which opens an
incident); P2 goes to e-mail only. The severity is the cooldown key, so a P2 never mutes a
later P1. Each worker process also keeps its own 30-minute minimum per alert, because the
Redis cooldown sends anyway when Redis is down, which is exactly when this check repeats.
A failed route starts no such silence: the next check tries it again.

Windows are whole minutes ending at least a minute ago (the API flushes every 15 s). Every
check judges every run of 5 minutes in the past hour, so a
check that expired in the queue, counters that arrived late and an alert that could not be
delivered are all made good by a later check. Per kind it reports the newest window of the
worst severity. The look-back is best effort (an hour) and leans on the cooldown being
longer than that (OPS_ALERT_COOLDOWN_SECONDS, 6 h) not to repeat itself. Stalled jobs are not checked here: watchdog_stuck_jobs already re-queues
unstarted jobs after 10 minutes and alerts on permanent failure.
Thresholds are initial values, tuned from real traffic later (docs/loadtest/MONITORING.md).
"""
from __future__ import annotations

import time
from datetime import UTC, datetime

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
V1_MIN_REQUESTS = 20  # the public API has far less traffic than the site, so also ...
V1_MIN_5XX = {"P1": 5, "P2": 3}  # ... at least this many failures
V1_401_COUNT, V1_401_RATIO = 100, 0.50  # in 5 min: a broken client, or someone guessing keys
V1_SLOW_RATIO = 0.10
OP_MIN_5XX, OP_5XX_RATIO = 3, 0.50  # one operation over an hour: broken even at low traffic
WEBHOOK_MIN_ATTEMPTS, WEBHOOK_FAIL_RATIO = 20, 0.50  # over an hour, AND
WEBHOOK_FAILING_ACCOUNTS = 3  # this many began failing in it: one dead receiver is its owner's
WEBHOOK_NONE_MIN = 5  # attempts in an hour with not one delivered, over two or more endpoints
WEBHOOK_WAIT_MAX_S = {"event": 300, "delivery": 600}  # src/workers/webhooks.backlog_ages

_local_last: dict[tuple[str, str], float] = {}


def window_end(now_s: float) -> int:
    """The newest minute bucket to read: complete, and at least a minute old."""
    return int(now_s // 60) - 2


def _sum(by_minute: dict[int, dict], minutes: range) -> dict[str, int]:
    out: dict[str, int] = {}
    for m in minutes:
        for f, v in by_minute.get(m, {}).items():
            f = f.decode() if isinstance(f, bytes) else f
            try:
                out[f] = out.get(f, 0) + int(v)
            except ValueError:  # one bad field must not blind every rate
                _logger.error("ops metrics: counter %s is not a number", f)
    return out


def _window(end: int) -> range:
    return range(end - _WINDOW_MIN + 1, end + 1)


def _past_ends(end: int) -> range:
    """The last minute of every earlier 5-minute window in the hour to ``end``, newest first.
    Every one, not one per 5 minutes: what a check finds must not depend on when it ran, or
    an alert that failed to send could be gone at the next check."""
    return range(end - 1, end - _LONG_WINDOW_MIN + _WINDOW_MIN - 1, -1)


def _severity_5xx(total: int, five: int) -> str | None:
    if total < MIN_REQUESTS:
        return None
    return "P1" if five / total > P1_5XX_RATIO else "P2" if five / total > P2_5XX_RATIO else None


def _spike_429(total: int, c429: int) -> bool:
    return c429 >= SPIKE_429_COUNT and total > 0 and c429 / total > SPIKE_429_RATIO


def _operations(counts: dict[str, int]) -> dict[str, dict[str, int]]:
    """{operation: {n, ms, 4xx, 5xx}} from the v1:<operation>:<what> counters"""
    out: dict[str, dict[str, int]] = {}
    for field, value in counts.items():
        prefix, _, rest = field.partition(":")
        op, _, what = rest.partition(":")
        if prefix == "v1" and what:
            out.setdefault(op, {})[what] = value
    return out


def _public_api(short: dict[str, int], span: str) -> list[tuple[str, str, str, str]]:
    alerts = []
    total, five = short.get("v1", 0), short.get("v1_5xx", 0)
    if total >= V1_MIN_REQUESTS:
        ratio = five / total
        sev = ("P1" if ratio > P1_5XX_RATIO and five >= V1_MIN_5XX["P1"] else
               "P2" if ratio > P2_5XX_RATIO and five >= V1_MIN_5XX["P2"] else None)
        if sev:
            alerts.append((sev, "v1_5xx", f"Public API 5xx rate {ratio:.1%} over {span}",
                           f"{five} of {total} public API responses were 5xx over {span} "
                           f"(query timeouts: {short.get('v1_query_timeout', 0)})."))
    c429, c401, slow = (short.get(f, 0) for f in ("v1_429", "v1_401", "v1_slow"))
    if _spike_429(total, c429):
        alerts.append(("P2", "v1_429", f"Public API rate-limit spike: {c429} 429s in {span}",
                       f"{c429} of {total} public API responses were 429 over {span}."))
    if c401 >= V1_401_COUNT and total and c401 / total > V1_401_RATIO:
        alerts.append(("P2", "v1_401", f"Public API: {c401} refused keys in {span}",
                       f"{c401} of {total} public API requests had no valid key over {span}: a "
                       "client using an old key, or someone guessing."))
    if total >= MIN_REQUESTS and slow / total > V1_SLOW_RATIO:
        alerts.append(("P2", "v1_slow", f"Public API slow: {slow} of {total} over {span}",
                       f"{slow} of {total} public API requests took {ops_counters.SLOW_MS / 1000:g} s "
                       f"or more over {span}. The check's log line has the mean per operation."))
    return alerts


def _public_api_hour(long: dict[str, int], hooks: dict[str, int] | None) -> list[tuple[str, str, str, str]]:
    alerts = []
    broken = [f"{op}: {o.get('5xx', 0)} of {o.get('n', 0)}" for op, o in sorted(_operations(long).items())
              if op != "unmatched" and o.get("5xx", 0) >= OP_MIN_5XX and o.get("n", 0) > 0 and o["5xx"] / o["n"] > OP_5XX_RATIO]
    if broken:
        alerts.append(("P2", "v1_operation", f"Public API operation failing: {broken[0]} in 60 min",
                       "Most requests to these public API operations answered 5xx in the last "
                       f"{_LONG_WINDOW_MIN} min. " + "; ".join(broken) + "."))
    if long.get("wh_unreadable"):
        alerts.append(("P2", "webhook_unreadable", "Webhook endpoint secrets unreadable",
                       f"{long['wh_unreadable']} webhook attempt(s) in the last hour failed because the "
                       "stored URL or signing secret could not be read. Check the worker's encryption keys."))
    sent, ok = long.get("wh", 0), long.get("wh_ok", 0)
    failing = (hooks or {}).get("failing_endpoints", 0)
    if sent >= WEBHOOK_NONE_MIN and not ok and failing >= 2:
        # With few customers the rule below never has enough accounts, and after an hour none is new.
        alerts.append(("P1", "webhook_none_delivered", "No webhook delivered in the last hour",
                       f"All {sent} webhook attempts of the last hour failed, to {failing} failing endpoints. "
                       "Check the webhooks worker's network, DNS and TLS."))
        return alerts
    started = (hooks or {}).get("newly_failing_accounts", 0)
    if (sent >= WEBHOOK_MIN_ATTEMPTS and (sent - ok) / sent > WEBHOOK_FAIL_RATIO
            and started >= WEBHOOK_FAILING_ACCOUNTS):
        alerts.append(("P2", "webhook_failing", f"Webhooks failing for {started} accounts",
                       f"{sent - ok} of {sent} webhook attempts failed in the last hour, and endpoints of "
                       f"{started} accounts began failing in it. Check the webhooks worker's network and DNS."))
    return alerts


def _log_public_api(long: dict[str, int], hooks: dict[str, int] | None, now_s: float) -> None:
    """The hour in one line each. Skipped with nothing to say."""
    until = f"{datetime.fromtimestamp((window_end(now_s) + 1) * 60, UTC):%H:%M} UTC"
    if long.get("v1"):
        ops = "; ".join(
            f"{op} n={o.get('n', 0)} mean={o.get('ms', 0) // max(1, o.get('n', 0))}ms "
            f"4xx={o.get('4xx', 0)} 5xx={o.get('5xx', 0)}" for op, o in sorted(_operations(long).items()))
        _logger.info("public API, hour to %s: %s | %s", until, " ".join(
            f"{f}={long.get(f, 0)}" for f in ("v1", "v1_5xx", "v1_401", "v1_429", "v1_slow", "v1_query_timeout")), ops)
    if long.get("wh") or long.get("wh_dead") or any((hooks or {}).values()):
        n = long.get("wh_first_n", 0)
        _logger.info("webhooks, hour to %s: %s first_attempt_mean=%s %s", until, " ".join(
            f"{f}={long.get(f, 0)}" for f in ("wh", "wh_ok", "wh_retry", "wh_dead", "wh_unreadable")),
            f"{long.get('wh_first_ms', 0) // n}ms" if n else "none",
            " ".join(f"{k}={v}" for k, v in hooks.items()) if hooks is not None else "database=unread")


def _span(end: int) -> str:
    start, stop = (datetime.fromtimestamp(m * 60, UTC) for m in (end - _WINDOW_MIN + 1, end + 1))
    return f"{start:%H:%M}-{stop:%H:%M} UTC"


def _queue_depths(queues=QUEUES) -> dict[str, int]:
    from src.workers import app

    with app.connection_for_read() as conn:
        ch = conn.default_channel
        # _size sums the queue's priority sub-lists with kombu's own key naming and prefix
        # (kombu 5.x; tests/test_ops_metrics.py checks a priority message is counted)
        return {q: int(ch._size(q)) for q in queues}


def evaluate(now_s: float, short: dict[str, int] | None, long: dict[str, int] | None,
             fresh: dict[str, float] | None, depths: dict[str, int] | None,
             span: str = "5 min", *,
             webhooks: dict[str, float] | None = None,
             hooks: dict[str, int] | None = None) -> list[tuple[str, str, str, str]]:
    """The alerts these readings call for, as (severity, kind, subject, body). Pure.
    None for a reading means it was not taken: nothing is judged from it. ``span`` names
    the short window in the text."""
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
        total, five, c429 = (short.get(f, 0) for f in ("total", "5xx", "429"))
        v1 = _public_api(short, span)
        # A public API incident is reported once, as its own: the site's rule stays quiet when the
        # rest of the traffic is healthy and the API's alert is at least as severe. Judged per
        # window, so one that starts below V1_MIN_REQUESTS can send both: better than neither.
        own = {kind: v1_sev for v1_sev, kind, _, _ in v1}
        rest = total - short.get("v1", 0)
        sev = _severity_5xx(total, five)
        if sev and not (own.get("v1_5xx", "P3") <= sev
                        and _severity_5xx(rest, five - short.get("v1_5xx", 0)) is None):
            alerts.append((sev, "metrics_5xx", f"API 5xx rate {five / total:.1%} over {span}",
                           f"{five} of {total} responses were 5xx over {span} "
                           f"(503: {short.get('503', 0)})."))
        if _spike_429(total, c429) and not (
                "v1_429" in own and not _spike_429(rest, c429 - short.get("v1_429", 0))):
            alerts.append(("P2", "metrics_429", f"Rate-limit spike: {c429} 429s in {span}",
                           f"{c429} of {total} responses were 429 over {span}."))
        alerts += v1
        signups, busy = short.get("signup", 0), short.get("signup_busy", 0)
        real, fails = signups - busy, short.get("signup_5xx", 0)
        p1_signup = real >= SIGNUP_MIN and fails / real > P1_SIGNUP_FAIL_RATIO
        if p1_signup:
            alerts.append(("P1", "metrics_signup", f"Signups failing: {fails} of {real} in {span}",
                           f"{fails} of {real} signup attempts answered 5xx over "
                           f"{span} ({busy} auth-busy refusals, which the website "
                           "retries, not counted)."))
        if signups >= SIGNUP_MIN and busy / signups > BUSY_SIGNUP_RATIO:
            alerts.append(("P2", "metrics_signup_busy",
                           f"Signup capacity: {busy} of {signups} refused busy in {span}",
                           f"{busy} of {signups} signups were refused 'auth-busy' (password-hash "
                           f"slots full) over {span}. The website retries them; "
                           "sustained, it means more API capacity (SIGNUP_HASH_SLOTS / replicas)."))
        if long is not None and not p1_signup:  # the hour catches slow failures at any volume
            l_real = long.get("signup", 0) - long.get("signup_busy", 0)
            l_fails = long.get("signup_5xx", 0)
            if l_fails >= SLOW_SIGNUP_MIN_FAILS and l_real and l_fails / l_real > SLOW_SIGNUP_FAIL_RATIO:
                alerts.append(("P2", "metrics_signup",
                               f"Signups failing: {l_fails} of {l_real} in 60 min",
                               f"{l_fails} of {l_real} signup attempts answered 5xx in the last "
                               f"{_LONG_WINDOW_MIN} min (auth-busy refusals not counted)."))
    if long is not None:
        alerts += _public_api_hour(long, hooks)
    if long is not None and long.get("lost"):
        alerts.append(("P2", "metrics_data_loss", "API metrics incomplete",
                       f"API processes could not reach Redis for over {ops_counters._KEEP_MINUTES} "
                       f"min and dropped counters ({long['lost']} batch(es) or minute(s)). "
                       "Failures from that time may have raised no alert: check the API logs."))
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
    """(newest 5 min, last hour, freshness, the hour minute by minute)"""
    import redis as sync_redis

    end = window_end(now_s)
    r = sync_redis.from_url(settings.REDIS_URL, **settings.redis_kwargs())
    try:
        hour = range(end - _LONG_WINDOW_MIN + 1, end + 1)
        pipe = r.pipeline(transaction=False)
        for m in hour:
            pipe.hgetall(ops_counters.MINUTE_KEY.format(m))
        by_minute = dict(zip(hour, pipe.execute(), strict=True))
        fresh = {}
        for p, ts in r.hgetall(ops_counters.FRESH_KEY).items():
            p = p.decode() if isinstance(p, bytes) else p
            if now_s - float(ts) > FORGET_AFTER_S:
                r.hdel(ops_counters.FRESH_KEY, p)  # long gone: stop reporting it
            else:
                fresh[p] = float(ts)
    finally:
        r.close()
    return _sum(by_minute, _window(end)), _sum(by_minute, hour), fresh, by_minute


def _send(sev: str, kind: str, subject: str, body: str, now_s: float) -> None:
    from src.workers.ops_alerts import _send_and_record

    last = _local_last.get((kind, sev))
    if last is not None and now_s - last < _LOCAL_MIN_INTERVAL_S:
        return  # this process sent it recently (the Redis cooldown may be down too)
    results = _send_and_record(kind, sev, f"[{sev}] {subject}", body, webhook=sev == "P1")
    # shortcut: one silence for both routes, so with the Redis cooldown ALSO failing a P1 whose
    # webhook keeps failing re-sends its e-mail every check; split it per route if that happens
    if "fail" not in results.values():
        _local_last[(kind, sev)] = now_s


def check_ops_metrics() -> list[tuple[str, str, str, str]]:
    """Read the counters and queues, send what evaluate() calls for. Never raises: each
    reading that fails becomes its own alert and the others are still judged."""
    now_s = time.time()
    alerts: list[tuple[str, str, str, str]] = []
    try:
        short, long, fresh, by_minute = _read_counters(now_s)
    except Exception as exc:  # noqa: BLE001 - the store itself is the incident
        _logger.error("ops metrics: counters unreadable: %s", type(exc).__name__)
        short = long = fresh = by_minute = None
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
    webhooks = hooks = None
    if settings.PUBLIC_API_ENABLED:
        try:
            from src.workers.webhooks import backlog_ages, last_hour

            webhooks = backlog_ages()
            hooks = last_hour(datetime.fromtimestamp((window_end(now_s) + 1) * 60, UTC))
        except Exception as exc:  # noqa: BLE001 - judge the rest anyway
            _logger.error("ops metrics: webhook backlog unreadable: %s", type(exc).__name__)
            alerts.append(("P2", "webhook_backlog_unreadable", "Webhook backlog unreadable",
                           f"The ops metrics check could not read it ({type(exc).__name__})."))
    end = window_end(now_s)
    found = evaluate(now_s, short, long, fresh, depths, _span(end), webhooks=webhooks,
                     hooks=hooks)
    if by_minute is not None:
        for e in _past_ends(end):
            found += evaluate(now_s, _sum(by_minute, _window(e)), None, None, None, _span(e))
    worst: dict[str, tuple[str, str, str, str]] = {}  # per kind; the newest window comes first
    for a in found:
        if a[1] not in worst or a[0] < worst[a[1]][0]:  # "P1" < "P2"
            worst[a[1]] = a
    alerts += worst.values()
    for sev, kind, subject, body in alerts:
        try:
            _send(sev, kind, subject, body, now_s)
        except Exception as exc:  # noqa: BLE001 - it never raises; belt and braces
            _logger.error("ops metrics: send failed [%s]: %s", kind, type(exc).__name__)
    site = None if short is None else {f: v for f, v in short.items() if not f.startswith(("v1", "wh"))}
    _logger.info("ops metrics: %s, queues %s, %d alert(s)", site, depths, len(alerts))
    if long is not None and settings.PUBLIC_API_ENABLED:
        _log_public_api(long, hooks, now_s)
    return alerts
