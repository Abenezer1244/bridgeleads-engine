import ssl

from celery import Celery
from kombu import Exchange, Queue

from src.config import settings
from src.config.constants import RUN_SCRAPE_TIME_LIMIT_S, SCRAPE_TRANSIENT_BACKOFF_SECONDS
from src.config.stripe_client import configure_stripe

# Every Stripe call a worker makes (skip-trace metering, trial expiry) gets the
# bounded timeout and retry budget, not the SDK's 80s x 3 attempts.
configure_stripe()

app = Celery(
    "bridgeleads",
    broker=settings.REDIS_URL,
    backend=settings.REDIS_URL,
    include=[
        "src.workers.tasks",
        "src.workers.scheduler",
        "src.workers.skip_trace_dispatcher",
        "src.workers.webhook_delivery",
        # Customer webhooks (Public API): two BEAT tasks and the sender.
        "src.workers.webhooks",
        "src.workers.tracerfy_ingest",
        # Piece 2 batch scrape: the worker MUST import this or `dispatch_batch_run`
        # (enqueued by POST /batches) is an unregistered task and gets dropped —
        # the batch then sits at `pending` forever (caught in prod E2E test).
        "src.workers.batch_tasks",
        # NTS Tier 1: the beat crawler that fills nts_notices (trustee-sale auction
        # data). Must be imported here or the scheduled task is unregistered.
        "src.workers.nts_crawler",
        # NTS Tier 1: the matcher beat that attaches auction data onto leads.
        "src.workers.nts_matcher_task",
        # Duplicate-signup notice: send_duplicate_signup_email is .delay()-ed from
        # POST /auth/register. Must be imported here or the task is unregistered
        # and the enqueue is silently dropped.
        "src.workers.onboarding_emails",
        # Lead delivery email: deliver_job_email is .delay()-ed from run_scrape_job
        # and the batch finalizer. Must be imported here or the task is
        # unregistered and the enqueue is silently dropped (same trap as above).
        "src.workers.delivery",
        # Deferred-mailing recovery: recover_deferred_mailing is a BEAT task. Beat
        # publishes a task NAME; if no worker has imported the module the message
        # is discarded as unregistered and the sweep never runs — it would look
        # perfectly healthy in tests (which import the module themselves) while
        # doing nothing at all in production. Third time this trap has been hit
        # here; see batch_tasks and nts_crawler above (Codex).
        "src.workers.mailing_recovery",
        # Deferred King tax owner-name recovery: a BEAT task, same trap as above.
        "src.workers.owner_recovery",
        # Ends King lookups no sweep ever answered: a BEAT task, same trap as above.
        "src.workers.king_lookup_deadline",
        # Asotin per-parcel tax crawl (pacs_tax_status): a BEAT task, same trap.
        "src.workers.pacs_tax_crawler",
        # King code-violation owner-name recovery: a BEAT task, same trap as above.
        "src.workers.cv_owner_recovery",
        # Deferred King property-address recovery: a BEAT task, same trap as above.
        "src.workers.property_recovery",
        # Tacoma code-violation owner naming (Pierce ATIP): a BEAT task, same trap as above.
        "src.workers.pierce_cv_owner_recovery",
        # Late delivery of held code violations a sweep completed: a BEAT task, same trap.
        "src.workers.cv_late_delivery",
        # Snohomish shadow owner evidence: queued by tasks.py after each Snohomish run.
        "src.workers.snohomish_owner_evidence",
        # Contact-lookup action worker (Phase 1b-2): lookup_contacts is published by
        # the confirm endpoint and re-published by the action reconciler. Same trap.
        "src.workers.contact_lookup_action",
        # Database latency canary: a BEAT task, same trap as above.
        "src.workers.db_canary",
        # Per-run data-quality sweep: a BEAT task, same trap as above. It shipped once
        # without this line (#436), and beat's ticks were dropped as unregistered;
        # tests/test_beat_schedule.py now fails for any beat task missing from here.
        "src.workers.data_quality",
        # King code-violation mailing recovery (locate + extract mailing for rows the
        # job's budget never reached): a BEAT task, same trap as above.
        "src.workers.cv_mailing_recovery",
        # Privacy enforcer sweep (Phase 6 P5): a BEAT task, same trap as above.
        "src.workers.privacy_enforcer",
        # Privacy erasure driver (Phase 6 P6): a BEAT task, same trap as above.
        "src.workers.privacy_erasure",
        # Phase 6 P8: the web-form email outbox and the daily deadline alert (beat).
        "src.workers.privacy_requests",
        # P9 foundation: the California DROP list pull (beat; dormant unless enabled).
        "src.workers.privacy_drop",
    ],
)

# Upstash Redis uses TLS (rediss://) — kombu needs explicit SSL config.
#
# SECURITY (M1): VERIFY the broker certificate. This transport carries every
# task payload (scrape results, skip-trace data, dialer pushes), so an
# unverified TLS link is a MITM surface. Upstash presents a publicly-trusted
# cert, so CERT_REQUIRED + certifi's CA bundle validates it. Mirrors
# settings.redis_kwargs() and honors the same REDIS_SSL_CERT_REQS escape hatch.
#
# Why the ssl.* INT constants here, but the STRING form in redis_kwargs(): the
# Celery/Kombu broker+backend path uses SYNC redis-py (kombu builds a
# redis.SSLConnection) which takes the ssl module constants. The direct app
# client uses redis.asyncio.from_url, whose RedisSSLContext crashes on the int
# ("no attribute cert_reqs") and needs the string — that asymmetry is real, do
# not unify the two forms. (kombu 5.4 / redis-py 5.2.1.)
if settings.REDIS_URL.startswith("rediss://"):
    try:
        import certifi
        _ca_default = certifi.where()
    except Exception:
        _ca_default = ""
    if settings.REDIS_SSL_CERT_REQS == "none":
        import logging
        logging.getLogger("worker.bootstrap").warning(
            "REDIS broker TLS cert verification is DISABLED "
            "(REDIS_SSL_CERT_REQS=none) — MITM protection off on the broker."
        )
        _ssl_opts = {"ssl_cert_reqs": ssl.CERT_NONE}
    else:
        _ssl_opts = {"ssl_cert_reqs": ssl.CERT_REQUIRED}
        _ca = settings.REDIS_SSL_CA_CERTS or _ca_default
        if _ca:
            _ssl_opts["ssl_ca_certs"] = _ca
    app.conf.broker_use_ssl = _ssl_opts
    app.conf.redis_backend_use_ssl = _ssl_opts

# ─── Task queues ─────────────────────────────────────────────────────────────
# Separate queues let you scale scrape workers and enrichment workers
# independently. "celery" is the default queue for scheduler/beat tasks.
_default = Exchange("default", type="direct")

app.conf.task_queues = (
    Queue("celery", _default, routing_key="celery"),
    Queue("scrape-priority", _default, routing_key="scrape-priority"),
    Queue("scrape", _default, routing_key="scrape"),
    Queue("enrichment", _default, routing_key="enrichment"),
    # Customer endpoints decide how long these take, so they never share a worker with the
    # beat tasks: run one with WORKER_QUEUES=webhooks before enabling PUBLIC_API_ENABLED.
    Queue("webhooks", _default, routing_key="webhooks"),
)
app.conf.task_default_queue = "celery"

# Route tasks to their queues (default routing — can be overridden per-call)
app.conf.task_routes = {
    "src.workers.tasks.run_scrape_job": {"queue": "scrape"},
    "src.workers.scheduler.*": {"queue": "celery"},
    "src.workers.skip_trace_dispatcher.*": {"queue": "celery"},
    "src.workers.webhook_delivery.*": {"queue": "celery"},
    "src.workers.tracerfy_ingest.*": {"queue": "enrichment"},
    "src.workers.webhooks.send_webhook": {"queue": "webhooks"},
}

app.conf.update(
    task_acks_late=True,
    worker_prefetch_multiplier=1,
    task_soft_time_limit=3300,   # 55 min — warn worker before hard kill
    task_time_limit=3600,        # 60 min — hard kill
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,
    # H13 (full-SaaS review): recycle worker processes after every
    # 25 completed tasks. Playwright sometimes leaves orphaned
    # Chromium processes when a task is hard-killed at time_limit,
    # or when one of the close() calls in base_scraper.__aexit__
    # fails silently. Recycling the worker process reclaims those
    # file handles + RAM and prevents a slow memory creep that
    # ends in OOM on long-running Railway deploys.
    worker_max_tasks_per_child=25,
    # Nothing reads task results. Storing them made every API publish also SUBSCRIBE
    # on the result backend (one connection per publishing thread, never read).
    task_ignore_result=True,
)

# With acks_late, Redis hands an unacked task to another worker once the visibility
# timeout passes, even while the first one still runs it. The clock starts at
# delivery, so it must outlast the longest wait plus run: a scrape retry reserved
# with its countdown (largest backoff + 60 s jitter) and then run to the hard limit,
# plus margin. Every worker and beat must share this value (one Redis DB, one
# unacked set). Cost: a task lost with its worker is redelivered only after it.
VISIBILITY_TIMEOUT_S = RUN_SCRAPE_TIME_LIMIT_S + max(SCRAPE_TRANSIENT_BACKOFF_SECONDS) + 60 + 600
app.conf.broker_transport_options = {
    "visibility_timeout": VISIBILITY_TIMEOUT_S,
    "socket_timeout": settings.BROKER_SOCKET_TIMEOUT_S,
    "socket_connect_timeout": settings.BROKER_SOCKET_TIMEOUT_S,
}
app.conf.redis_socket_timeout = settings.BROKER_SOCKET_TIMEOUT_S
app.conf.redis_socket_connect_timeout = settings.BROKER_SOCKET_TIMEOUT_S


# ─── SSRF allowlist bootstrap ────────────────────────────────────────────────
# Load every active county connector's base_url hostname into the
# SSRF allowlist when a worker boots. Connectors seeded via Alembic
# migration or scripts never pass through the API route that calls
# validate_scraping_target(), so without this hook the scrape worker
# would throw "Scraping target not in approved domain list" on the
# first scrape of any connector seeded outside the API. See Sprint
# 6.3 Phase 3 audit in docs/compliance/connector-audit-2026-04-10.md
from celery.signals import (  # noqa: E402
    after_setup_logger,
    after_setup_task_logger,
    beat_init,
    celeryd_init,
    heartbeat_sent,
    worker_process_init,
    worker_ready,
)


# P0-03: error tracking per process role, never at import (the API imports this
# package to enqueue tasks). celeryd_init runs in the worker parent BEFORE the pool
# forks, so every prefork child inherits the client; beat_init runs in the beat
# service. Both are no-ops unless SENTRY_DSN is set (src/utils/error_tracking.py).
@celeryd_init.connect
def _init_worker_error_tracking(**_kwargs) -> None:
    from src.utils.error_tracking import init_error_tracking

    init_error_tracking("worker")


@beat_init.connect
def _init_beat_error_tracking(**_kwargs) -> None:
    from src.utils.error_tracking import capture_beat_errors, init_error_tracking

    if init_error_tracking("beat"):
        capture_beat_errors()


# P0-04: Celery builds its own log handlers (root, task, multiprocessing) and
# never runs main.py's install_global_redaction(), so worker and beat logs went
# out unscrubbed. Both signals fire for `celery worker` and `celery beat`, and
# forked pool children inherit the filtered handlers. They are skipped if a
# `setup_logging` receiver ever takes over logging: that receiver must then
# call install_global_redaction() itself.
@after_setup_logger.connect
@after_setup_task_logger.connect
def _install_log_redaction(logger=None, **_kwargs) -> None:
    from celery.utils.log import get_multiprocessing_logger

    from src.utils.logger import install_global_redaction

    extra = [lg for lg in (logger, get_multiprocessing_logger()) if lg is not None]
    install_global_redaction(*extra)


@worker_process_init.connect
def _reset_inherited_db_pool(**_kwargs) -> None:
    """Drop the parent's pooled DB connections in every new prefork child.

    The parent opens TLS connections to the pooler (``worker_ready`` registers connector
    domains from the DB), and a child forked after that (every
    ``--max-tasks-per-child`` recycle) inherits them in ``sync_engine``'s pool. Two
    processes on one TLS stream corrupt it: "SSL error: wrong version number" in
    dispatch_scheduled_jobs, 2026-10-31. ``close=False`` leaves the sockets to the
    parent; the child opens its own. The async and heartbeat engines use NullPool.
    """
    from src.db.session import sync_engine

    sync_engine.dispose(close=False)


@worker_ready.connect
def _warm_snohomish_owner_index(sender=None, **_kwargs) -> None:
    """Warm this container's Snohomish owner index in the background.

    Each worker replica has its own /tmp, so each container builds its own copy once
    (its pool processes share it). The run path only reads a published index, so a cold
    container would otherwise answer "owner unavailable" until its first Snohomish run's
    backfill. Best-effort and non-blocking: boot never waits on the county download."""
    import logging

    try:
        from src.scrapers.enrichment.snohomish_owner_roll import warm_in_background

        warm_in_background()
    except Exception as exc:  # noqa: BLE001 -- defensive; never block worker boot
        logging.getLogger("worker.bootstrap").warning(
            "Snohomish owner index warm not started: %s", type(exc).__name__
        )


@heartbeat_sent.connect
def _reap_finished_children(sender=None, **_kwargs) -> None:
    """Reap the finished owner-index warm process (and any other finished
    multiprocessing child) from the worker parent, so it never lingers as a zombie.
    Fires every few seconds in the parent; cheap when there is nothing to reap."""
    import multiprocessing

    try:
        multiprocessing.active_children()
    except Exception:  # noqa: BLE001,S110 -- best-effort housekeeping on the heartbeat
        pass


@worker_ready.connect
def _bootstrap_ssrf_allowlist(sender=None, **_kwargs) -> None:
    """Register all active connector domains with the SSRF allowlist.

    Runs once per worker process at startup. Failures are logged and
    swallowed so a transient DB issue does not block worker boot.
    Also runs the RLS advisory check so worker logs make the
    multi-tenant isolation posture visible alongside the API logs.
    """
    import logging

    # BACKLOG §4: API_BASE_URL is required so delivery emails mint revocable app
    # download-token links; there is no storage-presign fallback in any
    # environment. _delivery_download_url() hard-fails the delivery if it is
    # missing; surface the misconfig at BOOT — before the first delivery job — so
    # env drift is caught immediately rather than per-job.
    if not settings.API_BASE_URL:
        logging.getLogger("worker.bootstrap").error(
            "API_BASE_URL is UNSET — delivery emails/webhooks will FAIL. Set "
            "API_BASE_URL on the worker service."
        )

    # Fail fast at boot if field encryption is misconfigured (production/strict with
    # no FIELD_ENCRYPTION_KEY): build the Fernet now so a missing key breaks worker
    # startup rather than silently encrypting PII under the SECRET_KEY-derived
    # fallback (incident 2026-06 stranded 61 users.email). _build_fernet() raises.
    from src.utils.crypto import _instance
    _instance()

    try:
        from src.api.middleware import register_connector_domains_from_db
        register_connector_domains_from_db()
    except Exception as exc:  # noqa: BLE001 — defensive
        logging.getLogger("worker.bootstrap").warning(
            "Connector domain registration skipped at worker boot: %s", exc
        )
    try:
        from src.db.session import check_rls_role_status
        check_rls_role_status()
    except RuntimeError:
        # REDTEAM HIGH T2 (Codex convergence P1): production fail-closed. A
        # BYPASSRLS/superuser runtime role makes the 025 WITH CHECK policies
        # (and all RLS) inert. check_rls_role_status raises ONLY in that
        # production case — let it propagate so the WORKER refuses to boot too
        # (the API lifespan already does), instead of silently running
        # tenant-unsafe with RLS effectively off. The previous bare
        # `except Exception` swallowed exactly this guard.
        raise
    except Exception as exc:  # noqa: BLE001 — other (advisory) errors must not wedge boot
        logging.getLogger("worker.bootstrap").warning(
            "RLS advisory check skipped at worker boot: %s", exc
        )

    # RLS cutover Phase 2b: warm the public sample cache so /scrapers/sample is
    # not empty after a deploy (it now reads the precomputed public_sample_cache
    # instead of live-querying tenant tables). Best-effort enqueue — the task is
    # an idempotent singleton upsert, so duplicate runs across workers are
    # harmless. The hourly beat task keeps it fresh thereafter.
    try:
        from src.workers.scheduler import refresh_public_sample_cache
        refresh_public_sample_cache.delay()
    except Exception as exc:  # noqa: BLE001 — never wedge boot on a cache warm
        logging.getLogger("worker.bootstrap").warning(
            "public_sample_cache warm enqueue skipped at worker boot: %s", exc
        )
