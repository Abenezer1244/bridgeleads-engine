from collections.abc import AsyncGenerator, Iterator
from contextlib import contextmanager
from urllib.parse import parse_qs, urlsplit

from sqlalchemy import create_engine, event, make_url, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import NullPool

from src.config import settings

# ─── DB transport security (M5) ───────────────────────────────────────────────
# Supabase issues plain connection strings with NO sslmode, so libpq defaults to
# 'prefer' (encrypt if offered, else SILENTLY plaintext) and asyncpg defaults to
# no SSL. For any non-local host we force 'require' (encrypt; no cert verification
# so Supabase's cert chain can't break the connection). If the URL already pins
# an encrypted mode we leave it alone; if it pins a plaintext-capable mode in
# production we fail fast rather than ship an unencrypted DB link.
#   NOTE: Alembic builds its own engine (alembic/env.py) and is NOT covered here
#   — apply the same policy there if it ever connects to prod over an untrusted
#   network (follow-up; migrations run from Railway, same network as the app).
_LOCAL_DB_HOSTS = {"localhost", "127.0.0.1", "::1", ""}
_PLAINTEXT_SSLMODES = {"disable", "allow", "prefer"}   # permit an unencrypted link
_ENCRYPTED_SSLMODES = {"require", "verify-ca", "verify-full"}


def _ssl_connect_args(url: str, *, async_driver: bool) -> dict:
    """Return connect_args that force TLS on a non-local Postgres connection."""
    parts = urlsplit(url)
    if (parts.hostname or "") in _LOCAL_DB_HOSTS:
        return {}  # local dev / CI Postgres — no TLS forced
    q = {k.lower(): v[-1].lower() for k, v in parse_qs(parts.query).items()}
    existing = q.get("sslmode") or q.get("ssl")
    if existing in _ENCRYPTED_SSLMODES:
        return {}  # URL already guarantees encryption — respect it
    if existing in _PLAINTEXT_SSLMODES:
        if settings.ENVIRONMENT.strip().lower() == "production":
            raise RuntimeError(
                f"Refusing to start: a DB URL pins sslmode={existing} "
                "(plaintext-capable) in production. Use sslmode=require or drop it."
            )
        return {}  # non-prod: respect the explicit choice
    # No SSL specified → force encryption (asyncpg takes `ssl`, psycopg2 `sslmode`).
    return {"ssl": "require"} if async_driver else {"sslmode": "require"}


# ─── Async engine — FastAPI / async routes ────────────────────────────────────
# Supabase port 6543 = pgbouncer (breaks asyncpg prepared statements).
# Force port 5432 (direct connection) for asyncpg compatibility.
_async_url = settings.DATABASE_URL.replace(":6543/", ":5432/")

# Seconds asyncpg may spend opening one connection (DNS, TCP, TLS, auth); its own
# default is 60, which let a stalled pooler pin a request for a minute.
_CONNECT_TIMEOUT_S = 10


def api_pool_args(per_process: int, wait_s: float) -> dict:
    """Pool settings for the API engine (D4).

    0: NullPool, a connection per session and nothing bounds how many are open.
    N: at most N per process (session mode holds one server connection per client,
    so this bounds the API's share of the pooler); a request waits up to ``wait_s``
    for one, then the checkout TimeoutError answers 503 (DatabaseUnavailableMiddleware).
    Size N so that replicas x 2 (deploy overlap) x (N + 1, the /ready probe) fits the
    Supavisor session pool, with headroom for other session-mode clients."""
    if per_process <= 0:
        return {"poolclass": NullPool}
    return {"pool_size": per_process, "max_overflow": 0, "pool_timeout": wait_s,
            "pool_pre_ping": True, "pool_recycle": 300}


# Postgres prints a ms-unit setting in the largest unit that divides it exactly.
_PG_MS_UNITS = {"ms": 1, "s": 1000, "min": 60_000, "h": 3_600_000, "d": 86_400_000}


def _pg_ms(shown: str) -> int:
    """'2s' -> 2000, '2500ms' -> 2500, '0' -> 0 (Postgres's display of a ms setting)."""
    digits = shown.rstrip("abcdefghijklmnopqrstuvwxyz")
    return int(digits) * _PG_MS_UNITS.get(shown[len(digits):] or "ms", 0) if digits else -1


def install_lock_timeout(engine, ms: int, init_timeout_s: float = _CONNECT_TIMEOUT_S) -> None:
    """Bound each lock wait on ``engine``'s connections to ``ms`` (0: leave unchanged).

    Set on each new physical connection, not as a startup parameter: Supavisor
    builds its own upstream startup options and need not forward lock_timeout.
    Session level (is_local false), outside any transaction, so no rollback undoes
    it. The value Postgres reports back is checked: a connection that did not take
    the bound fails here, rather than being used unbounded. The query has its own
    timeout: asyncpg's connect timeout ends with the handshake, and a pooler that
    accepted the connection and then stalled would otherwise hold it for ever."""
    if ms <= 0:
        return

    @event.listens_for(engine.sync_engine, "connect")
    def _bound_lock_waits(dbapi_connection, _record) -> None:
        shown = dbapi_connection.run_async(
            lambda conn: conn.fetchval("SELECT set_config('lock_timeout', $1, false)", f"{ms}ms",
                                       timeout=init_timeout_s))
        if _pg_ms(shown) != ms:
            raise RuntimeError(f"lock_timeout not applied: wanted {ms}ms, server shows {shown!r}")


_async_engine_args = {
    "echo": settings.DEBUG,
    "hide_parameters": True,  # P0-04: bound values (names, addresses) never reach error text or logs
    "connect_args": {
        "statement_cache_size": 0,
        "timeout": _CONNECT_TIMEOUT_S,
        **_ssl_connect_args(_async_url, async_driver=True),
    },
}

async_engine = create_async_engine(
    _async_url,
    **api_pool_args(settings.API_DB_CONNECTIONS_PER_PROCESS, settings.API_DB_CONNECT_WAIT_S),
    **_async_engine_args,
)
install_lock_timeout(async_engine, settings.API_DB_LOCK_TIMEOUT_MS)

# /ready asks "can the database be reached", so it never queues behind a full
# request pool: its own unpooled connection, at most one per probe window.
readiness_engine = create_async_engine(_async_url, poolclass=NullPool, **_async_engine_args)

AsyncSessionLocal = async_sessionmaker(
    async_engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """FastAPI dependency: yields an async database session."""
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


# ─── Sync engine — Celery workers / Alembic ───────────────────────────────────
# Route through pgbouncer (port 6543) to avoid MaxClientsInSessionMode errors
# when 4+ Celery workers open direct connections. psycopg2 works fine with
# pgbouncer transaction mode (unlike asyncpg which needs direct for prepared stmts).
#
# Enterprise reliability:
# - pool_pre_ping: test connection before use, auto-reconnect if dead
# - pool_recycle: close connections older than 5 min (pgbouncer kills idle at ~30s)
# - pool_size: 2 per worker (scrape + status update)
# - max_overflow: 3 extra connections for burst DB activity
_sync_url = settings.DATABASE_URL_SYNC.replace(":5432/", ":6543/")

sync_engine = create_engine(
    _sync_url,
    pool_pre_ping=True,
    pool_recycle=300,
    pool_size=2,
    max_overflow=3,
    pool_timeout=30,  # wait max 30s for a connection from the pool
    echo=settings.DEBUG,
    hide_parameters=True,  # P0-04
    connect_args={
        "connect_timeout": 10,  # 10s to establish TCP connection
        # 120s max per SQL statement — prevents infinite hangs when
        # Supabase/pgbouncer stalls during commit. This was the root
        # cause of Railway workers hanging at "Checking for duplicate
        # leads" — the db.commit() would wait forever.
        "options": "-c statement_timeout=120000",
        # M5: force TLS on the Supavisor pooler (6543) for non-local hosts.
        **_ssl_connect_args(_sync_url, async_driver=False),
    },
)

SyncSessionLocal = sessionmaker(
    sync_engine,
    expire_on_commit=False,
)


# ─── Heartbeat engine — worker liveness pings ONLY ────────────────────────────
# The job-liveness heartbeat (src/workers/tasks_helpers/status.py) runs on a
# daemon THREAD alongside the task's own work session. Pointing it at
# ``sync_engine`` is what broke production on 2026-06-18: that pool is
# deliberately tiny (pool_size=2, max_overflow=3, shared with the work session
# AND _publish_log), and during the DB-heavy insert phase the heartbeat thread
# and the main thread deadlocked contending for it — wedging EVERY scrape at
# "Saving records to database...". The heartbeat was disabled as the rollback,
# which left jobs.last_heartbeat_at permanently NULL and the watchdog's fast
# stale-heartbeat branch dead: a job whose worker was killed then sat visibly
# "running" for the full 70-minute started_at fallback.
#
# NullPool is the fix the rollback note demanded: every checkout opens its own
# connection and closes it on return, so a heartbeat can never hold, wait for,
# or starve a pooled connection the work session needs. It is also what makes
# this engine safe to build at import time under Celery's prefork model — there
# are no live connections to inherit across the fork (unlike a pooled engine).
#
# Keep this engine for the heartbeat and nothing else. A second caller would
# reintroduce exactly the contention NullPool is here to prevent.
_HEARTBEAT_STATEMENT_TIMEOUT_MS = 15_000  # single-row PK UPDATE; never legitimately slow
# lock_timeout MUST stay below statement_timeout (Codex). The heartbeat UPDATE
# takes a row lock on `jobs`, and run_scrape_job holds that same row in a
# long-lived session that flushes mid-task. Without this the heartbeat would
# QUEUE behind the work transaction and burn its whole statement budget waiting;
# with it the ping fails fast, _write_heartbeat records _HB_ERROR (= still alive,
# keep beating), and the next tick tries again. Blocking here is never useful:
# a heartbeat's only job is to be timely.
_HEARTBEAT_LOCK_TIMEOUT_MS = 3_000

heartbeat_engine = create_engine(
    _sync_url,
    poolclass=NullPool,
    echo=False,  # never echo: this fires every 60s per running job
    hide_parameters=True,  # P0-04
    connect_args={
        "connect_timeout": 10,
        # Deliberately far tighter than the work engine's 120s. A liveness ping
        # that cannot finish in 15s has failed; _write_heartbeat treats that as
        # _HB_ERROR (still alive, keep beating) rather than letting the thread
        # block on a stalled pooler.
        "options": (
            f"-c statement_timeout={_HEARTBEAT_STATEMENT_TIMEOUT_MS} "
            f"-c lock_timeout={_HEARTBEAT_LOCK_TIMEOUT_MS}"
        ),
        **_ssl_connect_args(_sync_url, async_driver=False),
    },
)

HeartbeatSessionLocal = sessionmaker(heartbeat_engine, expire_on_commit=False)


@contextmanager
def heartbeat_sync_session() -> Iterator[Session]:
    """Open a session on the isolated NullPool heartbeat engine.

    System-level (no RLS context) by design: it writes only ``jobs.last_heartbeat_at``
    under a CAS that pins the job id and the attempt token (``started_at`` AND
    ``retry_count``, via ``_attempt_sql``). Two writers use it, both in
    ``src/workers/tasks_helpers/status.py``: the liveness heartbeat (sets it to
    now()) and the worker's exit acknowledgement for a cancelled attempt (sets it
    to NULL, audit #4 S4-02). The job id and token always come from the worker's
    own claim, never from a request.

    Use ONLY for those two. Anything else belongs on
    ``system_sync_session`` / ``rls_sync_session`` — see the engine comment above
    for why this pool is kept empty.
    """
    session = HeartbeatSessionLocal()
    try:
        yield session
    finally:
        session.close()


# ─── Canary engine — database latency probe ONLY ─────────────────────────────
# src/workers/db_canary.py times one fresh connection + SELECT 1 every 2 minutes.
# It dials the API's path (DATABASE_URL, :5432 session mode) because on
# 2026-10-01 the step that failed was the pooler login every API request makes:
# "authentication did not complete within 15000ms". A pooled connection would
# skip that step and report healthy through the outage, so NullPool. Its own
# engine because the heartbeat engine is reserved for the heartbeat (above).
# Short timeouts: a probe that cannot finish in a few seconds has its answer.


def _libpq_url(asyncpg_url: str):
    """The same database as an asyncpg URL, for psycopg2: asyncpg's ``ssl=`` is
    libpq's ``sslmode=`` (same mode names). Every other parameter is kept, so a
    stricter TLS mode or a pinned option reaches the probe exactly as the API
    uses it. TLS is then forced for a non-local host by _ssl_connect_args, which
    reads only the host and query (str() of a URL masks the password)."""
    url = make_url(asyncpg_url)
    query = dict(url.query)
    ssl = query.pop("ssl", None)  # never left in: libpq rejects it outright
    if ssl is not None and "sslmode" not in query:
        query["sslmode"] = ssl
    return url.set(drivername="postgresql+psycopg2", query=query)


def _canary_options(url) -> str:
    """The URL's own ``options`` (e.g. a search_path) plus the probe's statement
    timeout, so the probe runs with the API's session settings."""
    return f"{url.query.get('options', '')} -c statement_timeout=5000".strip()


_canary_url = _libpq_url(_async_url)

canary_engine = create_engine(
    _canary_url,
    poolclass=NullPool,
    echo=False,
    hide_parameters=True,  # P0-04
    connect_args={
        # Overrides any URL connect_timeout ON PURPOSE: a probe that has not
        # connected in 5 s has its answer, whatever the API is willing to wait.
        "connect_timeout": 5,
        "options": _canary_options(_canary_url),
        **_ssl_connect_args(str(_canary_url), async_driver=False),
    },
)


def get_sync_db() -> Session:
    """Returns a synchronous database session for Celery workers.
    Caller is responsible for closing.
    """
    return SyncSessionLocal()


# ─── RLS helpers for the worker sync path ───────────────────────────────────
# The async API route handlers have `get_rls_db` (src/api/deps.py) which
# sets `app.current_user_id` on the session before handing it to the
# route. The worker sync path historically opened SyncSessionLocal()
# without setting any RLS context — which means every worker-side
# query on an RLS-enabled table implicitly relied on the DB role
# having BYPASSRLS, or on the policies silently failing closed. Both
# are fragile. These two helpers make the intent explicit:
#
#   rls_sync_session(user_id) — user-scoped work (scrape a job,
#     insert results, update user quota). All queries inside the
#     block are bound to the given user_id via SET LOCAL.
#
#   system_sync_session() — system-level work that legitimately
#     needs to read/write across tenants without RLS (Celery Beat
#     canary, watchdog, bootstrap user_id lookup from a job_id,
#     reading county_connectors). The name makes the intent
#     explicit and greppable so code review catches misuse.
#
# See docs/compliance/connector-audit-2026-04-10.md and the
# full-SaaS review for the bug this fixes (H1).


# ─── Per-transaction RLS GUC reapply (Phase 1 of the RLS cutover) ───────────
# ``set_config('app.current_user_id', uid, is_local=true)`` is TRANSACTION
# scoped — it is cleared on every COMMIT/ROLLBACK. run_scrape_job commits
# mid-task, so the GUC vanishes and the NEXT transaction on the same session
# runs with no user context. Today that is masked because the prod role has
# BYPASSRLS; under the non-BYPASSRLS cutover role it would make RLS block
# every user-scoped query after the first commit.
#
# This after_begin listener re-binds the GUC at the start of EVERY transaction,
# reading the user_id off ``session.info`` so it survives commits. It is gated
# on ``session.info['rls_user_id']`` so sessions that intentionally carry no
# user context (system_sync_session, plain get_db) are untouched — the handler
# returns immediately for them. set_config(local=true) self-clears at tx end,
# so no GUC leaks across pooled-connection reuse.
_RLS_GUC_SQL = text("SELECT set_config('app.current_user_id', :uid, true)")


@event.listens_for(Session, "after_begin")
def _reapply_rls_guc(session: Session, transaction, connection) -> None:
    uid = session.info.get("rls_user_id")
    if uid is None:
        return
    connection.execute(_RLS_GUC_SQL, {"uid": uid})


@contextmanager
def rls_sync_session(user_id: str) -> Iterator[Session]:
    """Open a sync session with PostgreSQL RLS bound to a specific user.

    Stores ``user_id`` on ``session.info['rls_user_id']`` so the
    ``after_begin`` listener re-applies ``app.current_user_id`` on EVERY
    transaction — surviving the mid-task commits run_scrape_job performs.
    The explicit set_config below covers the very first transaction
    immediately (belt-and-suspenders; the listener also fires for it).

    Caller must commit/rollback explicitly — this context manager
    only handles open/close so the existing worker code (which
    manages its own commit semantics around partial inserts) does
    not have to change shape.
    """
    session = SyncSessionLocal()
    session.info["rls_user_id"] = str(user_id)
    try:
        session.execute(_RLS_GUC_SQL, {"uid": str(user_id)})
        yield session
    finally:
        session.close()


@contextmanager
def system_sync_session() -> Iterator[Session]:
    """Open a sync session WITHOUT setting any RLS context.

    Use ONLY for system-level operations that legitimately need to
    read or write across tenants: the Celery Beat canary, the
    watchdog that re-queues stuck jobs, bootstrap lookups that need
    the user_id before we can enter an RLS context, and the
    scheduler tasks that iterate over county_connectors.

    Do NOT use this for per-user work. Grep for this function name
    in code review — anything inside its `with` block that touches
    a user-scoped table should have a very good reason.
    """
    session = SyncSessionLocal()
    try:
        yield session
    finally:
        session.close()


def _role_status(engine) -> dict | None:
    """Return {role, bypassrls, is_superuser} for the role ``engine`` connects as.

    None if ``current_user`` cannot be resolved. Shared by check_rls_role_status
    so it can inspect BOTH the sync engine (workers/alembic, DATABASE_URL_SYNC)
    and the async engine (FastAPI request traffic, DATABASE_URL).
    """
    with engine.connect() as conn:
        row = conn.execute(
            text(
                "SELECT current_user, rolbypassrls, rolsuper "
                "FROM pg_roles WHERE rolname = current_user"
            )
        ).fetchone()
    if row is None:
        return None
    return {"role": row[0], "bypassrls": bool(row[1]), "is_superuser": bool(row[2])}


def check_rls_role_status() -> dict:
    """Report the RLS-relevant properties of the DB connection role.

    Returns a dict with:
      - role: the Postgres role name
      - bypassrls: True if the role bypasses every RLS policy
      - is_superuser: True if the role is a Postgres superuser
        (superusers also implicitly bypass RLS)

    Called at app startup (FastAPI lifespan + Celery worker_ready)
    to make the security posture visible in logs. If bypassrls is
    True, the RLS policies defined in the migrations are effectively
    decorative — the app's application-level WHERE user_id filters
    are the only tenant boundary.

    REDTEAM HIGH T2 (docs/security/REDTEAM-2026-06-01.md): if the
    runtime role bypasses RLS (BYPASSRLS or superuser), the WITH CHECK
    write policies added in migration 025 are silently skipped and the
    per-query user_id filter becomes the *only* tenant boundary — one
    missing WHERE clause leaks across tenants.

    The gate is ``settings.RLS_ENFORCE``, NOT ``ENVIRONMENT ==
    "production"`` — read the code below, this docstring used to say the
    latter and disagreed with the implementation. When RLS_ENFORCE is on
    and a checked role carries an implicit bypass, this function raises
    RuntimeError and refuses to boot. With it off it stays advisory
    (logs only) so local/dev databases — where the connecting role is
    often the superuser/owner — still start.

    Production runs RLS_ENFORCE=true on both the api and worker services
    (verified 2026-09-17), so a serving API is itself evidence that this
    gate passed and the roles do not bypass RLS. C2 from the full-SaaS
    review.
    """
    import logging

    log = logging.getLogger("security.rls")

    # CONFIG-DRIFT ALARM. Everything below only enforces when RLS_ENFORCE is on,
    # and that flag lives in the Railway environment, not in this repo — so an
    # accidental unset would silently downgrade production to advisory mode with
    # no signal at all. The boot would look completely normal. Make it loud.
    #
    # Deliberately an ALARM and NOT a hard failure: RLS_ENFORCE=false in
    # production is the documented ROLLBACK path (see docs/BUILD_JOURNAL.md —
    # "rollback = repoint + RLS_ENFORCE=false + NO FORCE"). Refusing to boot here
    # would block the very procedure you would be running during an incident.
    # (Codex flagged the drift; the non-blocking shape is because of the rollback.)
    if settings.ENVIRONMENT.strip().lower() == "production" and not settings.RLS_ENFORCE:
        log.error(
            "RLS_ENFORCE is OFF in production — RLS is advisory only and the "
            "per-query user_id filter is the sole tenant boundary. This is correct "
            "ONLY during a deliberate RLS rollback; otherwise it is config drift."
        )
        try:
            from src.workers.ops_alerts import send_ops_alert

            send_ops_alert(
                "rls_enforce_off", "boot",
                "RLS_ENFORCE is off in production",
                "The API/worker booted with ENVIRONMENT=production and "
                "RLS_ENFORCE unset or false. Row-level security is NOT enforced; "
                "a single missing user_id filter would leak across tenants. If "
                "this is not an intentional rollback, set RLS_ENFORCE=true on "
                "every api+worker service and redeploy.",
            )
        except Exception:  # noqa: BLE001 — an alert failure must not block boot
            log.exception("RLS_ENFORCE drift alert failed to send")

    try:
        sync_info = _role_status(sync_engine)
        if sync_info is None:
            log.error("RLS status check: could not resolve current_user (sync engine)")
            return {"role": None, "bypassrls": None, "is_superuser": None}

        # Collect every role that actually serves traffic. The sync engine
        # (DATABASE_URL_SYNC: Celery workers + Alembic) is always checked. When
        # enforcing, the ASYNC engine (DATABASE_URL: FastAPI request traffic)
        # MUST be verified too — otherwise a non-bypassing sync role lets this
        # guard pass while the async API still has BYPASSRLS for every request,
        # if the two URLs point at different roles. (Codex review.)
        checked = {"sync": sync_info}
        if settings.RLS_ENFORCE:
            try:
                async_as_sync_url = settings.DATABASE_URL.replace(
                    "+asyncpg", ""
                ).replace(":6543/", ":5432/")
                tmp_engine = create_engine(
                    async_as_sync_url,
                    poolclass=NullPool,
                    hide_parameters=True,  # P0-04
                    connect_args={"connect_timeout": 10},
                )
                try:
                    async_info = _role_status(tmp_engine)
                finally:
                    tmp_engine.dispose()
            except Exception as exc:  # noqa: BLE001
                # Cannot verify the async role while enforcing → fail closed.
                raise RuntimeError(
                    f"RLS_ENFORCE: could not verify the async DB role: {exc}"
                ) from exc
            if async_info is None:
                raise RuntimeError(
                    "RLS_ENFORCE: could not resolve current_user on the async engine"
                )
            checked["async"] = async_info

        offenders = {
            label: info
            for label, info in checked.items()
            if info["bypassrls"] or info["is_superuser"]
        }
        if offenders:
            # REDTEAM HIGH T2: a BYPASSRLS/superuser runtime role makes the 025
            # WITH CHECK write policies (and all RLS) inert, leaving the tenant
            # boundary to the application WHERE filters alone.
            #
            # Enforcement is GATED behind RLS_ENFORCE, whose CODE DEFAULT is
            # False. That default is NOT the production value: the H1 cutover
            # landed 2026-06-12 (see docs/BUILD_JOURNAL.md), and
            # `railway variables -s api|worker` shows RLS_ENFORCE=true on BOTH
            # services (re-verified 2026-09-17). Production roles do NOT bypass
            # RLS, the 47 role-targeted policies are live, and 23 tables carry
            # FORCE ROW LEVEL SECURITY. Reaching this branch in production would
            # mean a role regression, and the RuntimeError below is correct.
            #
            # This comment previously claimed "the current prod role HAS
            # BYPASSRLS". That was true pre-cutover and false ever since, and it
            # cost two independent security reviewers real time: one nearly filed
            # a P1 that all RLS is decorative, the other derived a conditional P0
            # from it. If you change the production posture, change this comment
            # in the same commit.
            detail = ", ".join(
                f"{label}={info['role']}(bypassrls={info['bypassrls']},"
                f"super={info['is_superuser']})"
                for label, info in offenders.items()
            )
            if settings.RLS_ENFORCE:
                log.error(
                    "RLS fail-closed: role(s) bypass RLS while RLS_ENFORCE=on — "
                    "refusing to start: %s", detail,
                )
                raise RuntimeError(
                    "Refusing to start: DB role(s) bypass RLS while RLS_ENFORCE "
                    f"is on ({detail}). Connect with non-BYPASSRLS roles."
                )
            log.error(
                "RLS advisory: role(s) bypass RLS — policies NOT enforced; tenant "
                "isolation relies on application WHERE filters only: %s", detail,
            )
        else:
            log.info("RLS advisory: DB role(s) do not bypass RLS — policies active.")
        return sync_info
    except RuntimeError:
        # REDTEAM HIGH T2: the production fail-closed above must
        # propagate, not be swallowed by the defensive handler below.
        raise
    except Exception as exc:  # noqa: BLE001 — defensive
        log.warning("RLS status check failed: %s", exc)
        return {"role": None, "bypassrls": None, "is_superuser": None}
