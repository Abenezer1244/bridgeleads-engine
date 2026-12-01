"""Body logic for the health beat tasks: watchdog_stuck_jobs + canary_check."""

import traceback
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NamedTuple

from src.config.constants import (
    HEARTBEAT_STALE_MINUTES,
    STUCK_CHECK_STATUSES,
    STUCK_STARTED_AT_FALLBACK_MINUTES,
    ZOMBIE_UNSTARTED_MINUTES,
)
from src.utils.logger import setup_logger
from src.workers.scheduler_helpers.batch import BATCH_HARD_FORCE_MINUTES, BATCH_LEASE_MINUTES

_logger = setup_logger("worker.scheduler")

# Cap how many stuck jobs one watchdog tick re-delivers. Without a bound, a large
# orphan burst (the prod incident was 105) or a sustained worker backlog would
# re-`delay()` EVERY matching row on EVERY 5-min tick — the CAS dedupes execution,
# but the broker queue depth / Redis memory are not deduped, so unbounded
# re-delivery is an amplification vector. 500 drains the known incident in one
# tick with headroom; anything beyond is picked up (oldest-first) over the next
# few cycles since the rows persist until claimed.
_WATCHDOG_REDELIVER_LIMIT = 500

# Lag-aware canary: historical fallback windows as (days_ago_start, days_ago_end).
# When the current-week probe returns 0 records for a NON-healthy connector, we
# re-probe these older windows to tell a data-LAGGED but working portal (records
# exist further back) from a genuinely broken scraper (nothing anywhere). Some WA
# recorder portals publish on a delay — e.g. Chelan's AcclaimWeb banner reads
# "Released through 04/21/2026" ~2 months behind — so the current week is
# legitimately empty while the portal is fine.
#
# Cost (Codex review P2): scrape() extracts the WHOLE window before returning, so
# a wide window on a busy county pages through everything just to confirm >=1
# record. We therefore order CHEAP-FIRST and stop at the first hit: a 7-day window
# (~1 chunk, same cost as the live probe) catches busy/medium counties
# immediately; only sparse or broken counties fall through to the wider safety-net
# windows, and those have few/no rows so extraction stays cheap. A single fixed
# window would false-flag low-volume rural counties (verified: clallam files <1
# probate/pre_foreclosure in some 30-day spans), so a 30-day safety net at ~8
# months backstops the cheap probe. We deliberately cap the net at 30 days (not
# wider): these scrapers chunk by 7 days, so a 90+ day window pages through 13-26
# sequential loads regardless of row count — exactly the cost we are avoiding.
# Stage 2 runs ONLY for non-healthy connectors, bounding how often this fires; the
# 30-day net (~4 chunks) is the proven clallam-recovery window.
_CANARY_HISTORICAL_WINDOWS = [(90, 83), (270, 240)]


class _Candidate(NamedTuple):
    """One stuck job AS THE WATCHDOG OBSERVED IT, frozen at SELECT time.

    Deliberately not an ORM object. A Session expires every loaded instance on
    rollback, so one failed recovery write would silently re-load the REST of the
    batch from the database on next attribute access — and the guard below would
    then be comparing a row against its own current values, which always match.
    A job cancelled since the SELECT would pass and be resurrected: the exact bug
    this guard exists to prevent, reachable through the error path (Codex).

    Verified, not assumed: with a transaction open, `db.rollback()` turns a loaded
    job whose status was 'scraping' into one reading 'cancelled' on next access.

    A tuple of scalars cannot be expired, refreshed or lazily re-read.
    """

    id: str
    status: str
    retry_count: int
    started_at: "datetime | None"
    user_id: str
    scraper_config_id: str


def _recovery_cas(db, job: _Candidate, **values) -> bool:
    """Apply one watchdog recovery write, ONLY if the row has not moved. Returns fired.

    The watchdog SELECTs candidates and then decides what to do with them in
    Python. Anything can happen to a row in that window — the user cancels it, the
    worker finishes it, a concurrent tick re-queues it — so the write must not be a
    blind UPDATE by primary key.

    It used to be exactly that: the loop mutated ORM attributes and committed, so a
    cancel that landed between the SELECT and the commit was overwritten. The row
    went `cancelled` -> `pending`, the watchdog enqueued it, and the worker's
    pending-only claim CAS — whose whole job is to stop a cancelled row being
    picked up — saw a legitimately pending job and ran it. A cancelled run could
    therefore re-scrape, re-bill and re-deliver. The terminal branch had the mirror
    problem: it could stamp `failed` over a `done` the worker had just committed,
    on a job the customer had already been charged for and could already download.

    So every recovery write is now a conditional UPDATE guarded on the three facts
    that identify the row AS OBSERVED:

      * ``status``      — a terminal transition (cancel, done, fail) breaks it, and
                          so does another tick having already re-queued the row.
      * ``started_at``  — the attempt token. A row re-claimed by a newer attempt
                          since the SELECT has a different (or NULL) value, so a
                          stale decision can never land on the live attempt.
      * ``retry_count`` — two watchdog ticks racing cannot both burn a retry.

    ``job`` is a frozen ``_Candidate``, never an ORM instance — see that class for
    why the difference is load-bearing rather than stylistic.

    Commits per job, like ``release_quota_reservation``: one problem row can neither
    block the rest nor leave the others uncommitted. A False return means the write
    did not land — the caller must not enqueue, alert, or count the job.
    """
    from sqlalchemy import update as _sa_update

    from src.db.models import Job

    where = [
        Job.id == job.id,
        Job.status == job.status,
        Job.retry_count == job.retry_count,
        # IS NULL rather than `= NULL` for a zombie that never recorded an attempt.
        Job.started_at.is_(None) if job.started_at is None
        else Job.started_at == job.started_at,
    ]
    try:
        rowcount = db.execute(_sa_update(Job).where(*where).values(**values)).rowcount
        db.commit()
    except Exception:  # noqa: BLE001 — one bad row must not abort the whole tick
        try:
            db.rollback()
        except Exception:
            pass
        _logger.warning(
            "Watchdog: recovery write for job %s failed — leaving it for the next "
            "cycle", job.id, exc_info=True,
        )
        return False
    if rowcount != 1:
        _logger.info(
            "Watchdog: job %s changed since it was selected (was %s) — recovery "
            "skipped", job.id, job.status,
        )
        return False
    return True


def _watchdog_stuck_jobs_impl() -> None:
    """Re-queue jobs that have been stuck in an ACTIVE state past the task budget.

    Runs every 5 minutes. Re-queues the job for retry up to max_retries times.

    Liveness is driven by jobs.last_heartbeat_at (migration 061): run_scrape_job
    beats every ~60s from a daemon thread while it owns the job. An active job is
    "stuck" only once that signal goes STALE (HEARTBEAT_STALE_MINUTES) — i.e. the
    worker is genuinely gone — regardless of how long the job has legitimately run.
    This replaces the old started_at-age cutoff, which fired on a LIVE long job (a
    24,708-parcel King tax enrich runs well past 20min): the watchdog re-queued a
    live job, and since run_scrape_job appended results on re-run that DOUBLED them
    (the 2026-06-17 duplication incident).

    NULL last_heartbeat_at = a pre-deploy job (started before this code shipped) or
    one that hasn't beat yet. For those we fall back to the conservative started_at
    cutoff (> the 65min Celery hard limit) so a live long job that predates the
    heartbeat is never falsely re-queued during the rolling deploy. New jobs beat
    within ~60s, so the heartbeat path governs them almost immediately.

    Every write this function makes goes through ``_recovery_cas``, so a decision
    taken from the SELECT can only land on a row that has not changed since. See
    that helper for what the guard covers and the cancel-resurrection bug it closes.
    """
    from sqlalchemy import and_, or_, select

    from src.db.models import Job
    from src.db.session import system_sync_session
    from src.workers.tasks import run_scrape_job

    now = datetime.now(UTC)
    # A live worker beats every ~60s; 15min of silence = the worker is genuinely
    # gone (process hard-killed by Celery's time_limit, OOM, crash, broker loss).
    # Comfortably above the longest single bounded blocking unit (30s GIS chunk,
    # 240s assessor cap) so a slow-but-alive step can't trip it.
    heartbeat_cutoff = now - timedelta(minutes=HEARTBEAT_STALE_MINUTES)
    # Fallback for NULL-heartbeat jobs only (pre-deploy / not-yet-beat): keep the
    # conservative > Celery-hard-limit (65min) cutoff so a LIVE long job is never
    # declared stuck while still running.
    stuck_cutoff = now - timedelta(minutes=STUCK_STARTED_AT_FALLBACK_MINUTES)
    # A job stuck in 'queued' state with started_at=NULL is a zombie
    # — the worker died before it could mark the job started. The
    # old predicate `Job.started_at < stuck_cutoff` returned NULL
    # for those rows and Postgres filtered them OUT, so they were
    # invisible to the watchdog forever. H8 from the full-SaaS
    # review: catch them via a separate "queued forever" branch.
    queued_cutoff = now - timedelta(minutes=ZOMBIE_UNSTARTED_MINUTES)

    with system_sync_session() as db:
        # Columns, not entities. The result is a list of immutable Rows that no
        # rollback can expire out from under the decisions made below.
        stuck_jobs = [
            _Candidate(*row) for row in db.execute(
            select(
                Job.id, Job.status, Job.retry_count, Job.started_at,
                Job.user_id, Job.scraper_config_id,
            ).where(
                or_(
                    and_(
                        Job.status.in_(STUCK_CHECK_STATUSES),
                        or_(
                            # Heartbeat present and STALE → worker genuinely gone.
                            # A live worker beats every ~60s, so a healthy long
                            # job never matches this no matter its total runtime.
                            Job.last_heartbeat_at < heartbeat_cutoff,
                            # No heartbeat yet (pre-deploy / not-yet-beat): fall
                            # back to the conservative started_at cutoff (>65min
                            # Celery hard limit) so a live long job is never
                            # falsely re-queued. NULL started_at is the zombie
                            # case below, not this one.
                            and_(
                                Job.last_heartbeat_at.is_(None),
                                Job.started_at < stuck_cutoff,
                            ),
                            # Zombie: never got a started_at, but was created
                            # more than 10 minutes ago. A legitimate job goes
                            # from pending → queued → probing within seconds.
                            (Job.started_at.is_(None))
                            & (Job.created_at < queued_cutoff),
                        ),
                    ),
                    # Stranded retry (Codex P2): a job a PRIOR watchdog cycle reset
                    # to 'pending' whose re-enqueue failed (commit-before-delay +
                    # broker hiccup). Fresh pending jobs (retry_count 0) are still
                    # excluded — they may legitimately wait for capacity — but a
                    # watchdog RETRY (retry_count > 0) sitting 'pending' too long was
                    # likely stranded; re-pick it. Safe to re-enqueue: run_scrape_job's
                    # atomic pending->queued claim dedupes if one is actually in flight.
                    and_(
                        Job.status == "pending",
                        Job.retry_count > 0,
                        Job.started_at.is_(None),
                        or_(
                            and_(Job.next_retry_at.is_(None), Job.created_at < stuck_cutoff),
                            # A backed-off retry is stranded once its due time is well
                            # past: its countdown delivery was lost (the claim now
                            # refuses early ones). Keyed on the due time, not on
                            # created_at, so a young job is not left pending for an hour.
                            Job.next_retry_at < queued_cutoff,
                        ),
                    ),
                    # Orphaned fresh pending (enqueue-before-commit race): a job
                    # whose Celery message was consumed before its row committed
                    # 'pending' got rowcount=0 on the worker's atomic claim and
                    # was stranded — OR a post-fix broker publish that failed
                    # after commit-then-enqueue. retry_count==0 fresh pending is
                    # normally EXCLUDED (it may legitimately wait for capacity),
                    # but one created > 10 min ago that never got a started_at was
                    # never claimed. Re-deliver it; the worker's atomic
                    # pending->queued CAS dedupes if a worker is about to pick it
                    # up. This is the backstop for the 105-orphan prod incident.
                    and_(
                        Job.status == "pending",
                        Job.retry_count == 0,
                        Job.started_at.is_(None),
                        Job.created_at < queued_cutoff,
                    ),
                )
            )
            .order_by(Job.created_at.asc())
            .limit(_WATCHDOG_REDELIVER_LIMIT)
            ).all()
        ]

        requeued_ids: list[str] = []
        # M6: alert payloads queued here, dispatched only after the loop, and only
        # for rows whose guarded write actually landed.
        pending_alerts: list[tuple[str, str, str, str]] = []
        for job in stuck_jobs:
            # A stranded retry (already 'pending' with retry_count>0, never started):
            # a PRIOR cycle already counted this retry; its enqueue just didn't land.
            # Re-deliver it WITHOUT bumping retry_count or failing on count — else,
            # under broker/worker backlog where created_at stays old, every tick
            # would burn a retry and fail the job before it ever ran (Codex P2). The
            # atomic claim dedupes if a worker is actually about to pick it up.
            if job.status == "pending" and job.retry_count > 0 and job.started_at is None:
                requeued_ids.append(job.id)
                _logger.warning(
                    "Watchdog: re-enqueueing stranded retry job %s (attempt %d/3)",
                    job.id, job.retry_count,
                )
                continue
            # Orphaned fresh pending (enqueue-before-commit race / failed publish):
            # re-deliver WITHOUT bumping retry_count — no scrape attempt was ever
            # made, so this is delivery repair, not a retry. The atomic claim
            # dedupes if a worker is concurrently picking it up.
            if job.status == "pending" and job.retry_count == 0 and job.started_at is None:
                requeued_ids.append(job.id)
                _logger.warning(
                    "Watchdog: re-delivering orphaned pending job %s "
                    "(enqueue-before-commit race; no retry burned)",
                    job.id,
                )
                continue
            if job.retry_count < 3:
                stuck_minutes = (
                    int((datetime.now(UTC) - job.started_at).total_seconds() / 60)
                    if job.started_at else "?"
                )
                # Values are identical to the previous ORM assignments; only the
                # WRITE is now conditional (see _recovery_cas).
                #
                # last_heartbeat_at is cleared because a re-queued row is 'pending'
                # and owned by nobody, so a leftover stamp is a lie about a worker
                # that is gone — and it would let the next attempt inherit an
                # already-stale value and be re-queued on the following tick, before
                # its own heartbeat thread had written anything (a retry storm that
                # burns the budget and fails a healthy job — Codex). run_scrape_job's
                # claim CAS stamps a fresh one too; both layers are deliberate.
                #
                # The page counters reset (M12, full-SaaS review) so the UI doesn't
                # show nonsense like "Page 3 of 5" after a re-queue from page 3. The
                # retried scrape starts over from page 1.
                if not _recovery_cas(
                    db, job,
                    retry_count=job.retry_count + 1,
                    status="pending",
                    started_at=None,
                    last_heartbeat_at=None,
                    page_current=0,
                    page_total=0,
                    record_count=0,
                    # The migration-099 observations go back to NULL, not to 0. The
                    # next attempt has measured nothing yet, and 0 would assert that
                    # it had measured and found none — which is the exact confusion
                    # those columns exist to end. Resetting them here is what stops a
                    # re-queued run inheriting the dead attempt's stage and reading
                    # "Adding property and mailing details" while it waits to start.
                    stage=None,
                    stage_started_at=None,
                    records_found=None,
                    units_done=None,
                    units_total=None,
                    progress_unit=None,
                    last_progress_at=None,
                ):
                    continue
                requeued_ids.append(job.id)
                _logger.warning(
                    "Watchdog: re-queued stuck job %s (attempt %d/3, stuck for %s min)",
                    job.id,
                    job.retry_count + 1,
                    stuck_minutes,
                )
            else:
                if not _recovery_cas(
                    db, job,
                    status="failed",
                    finished_at=datetime.now(UTC),
                    error_message=(
                        "This scraper run did not complete in time. "
                        "Our team has been notified and will investigate."
                    ),
                ):
                    continue
                _logger.error("Watchdog: permanently failed job %s after 3 retries", job.id)
                # P0-03 5d: the CAS above committed, so this job is reported once.
                from src.utils.error_tracking import report_job_failure

                report_job_failure("watchdog_failed")
                # M6: queue the ops alert; sent AFTER the write durably landed
                # (Codex P2 — an alert for state that then fails to commit would
                # also burn the cooldown and suppress the later real alert).
                pending_alerts.append((
                    "watchdog",
                    str(job.id),
                    f"Job permanently failed after 3 retries ({job.id})",
                    f"job_id={job.id}\nuser_id={job.user_id}\n"
                    f"config_id={job.scraper_config_id}",
                ))

    # Enqueue AFTER the writes are committed (commit-before-delay, like
    # dispatch_scheduled_jobs and the batch fan-out): run_scrape_job claims
    # pending->queued with an atomic CAS, so a worker that consumes the retry before
    # the 'pending' reset is committed would read the stale active status, get
    # rowcount 0, and bail — stranding the job 'pending' with no message. Committing
    # first guarantees the worker sees 'pending' and can claim it (Codex P2).
    # _recovery_cas commits per job, so every id in this list is durably 'pending'.
    #
    # Ids only reach this list when their guarded write FIRED, so the watchdog can
    # no longer enqueue a job it did not actually re-queue. The two re-deliver
    # branches above add ids without writing at all; if such a job was cancelled
    # between the SELECT and here, the pending-only claim CAS makes the delivery a
    # no-op, which is the behaviour that branch has always relied on.
    #
    # A per-job try/except keeps one broker failure from aborting the rest; anything
    # that fails here stays committed 'pending' with retry_count>0 and is re-picked
    # by the next cycle's stranded-retry branch above.
    for jid in requeued_ids:
        try:
            run_scrape_job.delay(jid)
        except Exception:  # noqa: BLE001 — committed 'pending'; re-picked next cycle
            _logger.warning(
                "watchdog: re-enqueue of %s failed (will re-pick next cycle)",
                jid, exc_info=True,
            )

    # M6: dispatch alerts only after the write durably landed (Codex P2) — never for
    # state that didn't commit, and never burning a cooldown on a fail that the CAS
    # refused because the job had meanwhile finished or been cancelled.
    from src.workers.ops_alerts import send_ops_alert
    for kind, key, subject, body in pending_alerts:
        send_ops_alert(kind, key, subject, body)

    _alert_done_without_count(now)
    _alert_stuck_batch_runs(now)
    _alert_deferred_backlog(now)


# Past the hard force-finalize (BATCH_HARD_FORCE_MINUTES) plus a full 30-min lease
# plus slack, a 'running' batch means finalize itself keeps failing (it only logs and
# retries). Before that a batch may still be waiting out a child's retries.
_BATCH_STUCK_AFTER = timedelta(minutes=BATCH_HARD_FORCE_MINUTES + BATCH_LEASE_MINUTES + 15)


def _alert_stuck_batch_runs(now: datetime) -> list[str]:
    """Ops-alert on batch runs still 'running' past _BATCH_STUCK_AFTER. One aggregated
    alert per cooldown. Returns the run ids found. Never raises."""
    from sqlalchemy import text

    from src.db.session import system_sync_session

    try:
        with system_sync_session() as db:
            rows = db.execute(
                text(
                    "SELECT id, COALESCE(running_at, created_at) AS since FROM batch_runs "
                    "WHERE status = 'running' AND COALESCE(running_at, created_at) < :cutoff "
                    "ORDER BY 2, id"
                ),
                {"cutoff": now - _BATCH_STUCK_AFTER},
            ).all()
    except Exception:  # noqa: BLE001 — a monitoring read must not break the watchdog
        _logger.warning("stuck-batch check failed", exc_info=True)
        return []
    if not rows:
        return []
    from src.workers.ops_alerts import send_ops_alert

    listed = "\n".join(f"{r.id}  running since {r.since:%Y-%m-%d %H:%M}Z" for r in rows[-20:])  # newest 20
    # Cooldown keyed on the OLDEST stuck run: one alert per cooldown while one outage
    # lasts (a newest-run key re-alerted every tick as more batches aged); a new
    # incident after it clears has a new oldest run and alerts at once.
    send_ops_alert(
        "batch_run_stuck", f"batch_runs:{rows[0].id}",
        f"{len(rows)} batch run(s) stuck running",
        "These batch runs are past the force-finalize deadline and still 'running': "
        "finalize keeps failing or the completion sweep is not reaching them (look "
        "for 'batch_completion_sweep' lines in the worker log):\n\n"
        f"{listed}",
    )
    return [str(r.id) for r in rows]


# A deferred lookup still unresolved after two weeks means its recovery sweep is not
# reaching it (source down, breaker stuck, sweep unscheduled).
_DEFERRED_STALE_AFTER = timedelta(days=14)
_DEFERRED_SCAN_GATE = "bl:watchdog:deferred_backlog_scan"
def _deferred_backlog_sql() -> str:
    """One row per (state, county, marker) still waiting on its recovery sweep.

    Owner and property reuse their sweep's own eligibility predicate, so a row the
    sweep skips by design (duplicate, never delivered, privacy, a settled outcome, a
    PIN it cannot look up, out of attempts) is never counted as backlog, and a change
    to a sweep's rules reaches this alert with no second copy to keep in step. The
    mailing sweeps have no shared predicate: an unfilled, still-flagged row counts.
    Imported lazily: both modules load the enrichment code, which the watchdog
    otherwise does not need."""
    from src.workers.owner_recovery import _ELIGIBLE_ROW as OWNER_ELIGIBLE
    from src.workers.property_recovery import _ELIGIBLE_ROW as PROPERTY_ELIGIBLE

    return f"""
    SELECT upper(sc.state) AS state, lower(sc.county) AS county, m.marker, count(*) AS n
    FROM results r
    JOIN jobs j ON j.id = r.job_id
    JOIN scraper_configs sc ON sc.id = j.scraper_config_id
    CROSS JOIN LATERAL (VALUES
        ('mailing_lookup_deferred', r.mailing_address IS NULL),
        ('owner_lookup_deferred', ({OWNER_ELIGIBLE})),
        ('property_lookup_deferred', ({PROPERTY_ELIGIBLE}))
    ) AS m(marker, waiting)
    WHERE j.status = 'done' AND r.created_at < :cutoff AND m.waiting
      AND coalesce(r.enrichment_data->>m.marker, '') = 'true'
    GROUP BY 1, 2, 3
    ORDER BY 4 DESC
"""  # noqa: S608 -- splices only the sweeps' own SQL constants; every value is bound


def _recovery_max_attempts() -> int:
    from src.workers import owner_recovery, property_recovery

    if owner_recovery._MAX_ATTEMPTS != property_recovery._MAX_ATTEMPTS:
        raise RuntimeError("owner/property recovery attempt caps diverged; bind them separately")
    return owner_recovery._MAX_ATTEMPTS


def _alert_deferred_backlog(now: datetime) -> list[tuple]:
    """Ops-alert on deferred mailing/owner/property lookups older than
    _DEFERRED_STALE_AFTER. A full scan of results, so it runs at most once a day:
    a Redis gate is taken BEFORE the query, and a failed scan retries after an hour.
    Returns the (state, county, marker, n) rows found. Never raises."""
    from sqlalchemy import text

    from src.db.session import system_sync_session

    try:
        r = _redis(timeout_s=2)
        try:
            if not r.set(_DEFERRED_SCAN_GATE, now.isoformat(), nx=True, ex=86400):
                return []
        finally:
            r.close()
    except Exception:  # noqa: BLE001 — no gate, no scan: never full-scan every tick
        _logger.warning("deferred-backlog gate unavailable; scan skipped", exc_info=True)
        return []
    try:
        with system_sync_session() as db:
            db.execute(text("SET LOCAL statement_timeout = '60s'"))
            rows = db.execute(
                text(_deferred_backlog_sql()),
                # Both sweeps cap at the same attempt count; the bind is shared.
                {"cutoff": now - _DEFERRED_STALE_AFTER, "max_attempts": _recovery_max_attempts()},
            ).all()
    except Exception:  # noqa: BLE001 — a monitoring read must not break the watchdog
        _logger.warning("deferred-backlog check failed; retrying in an hour", exc_info=True)
        try:
            r = _redis(timeout_s=2)
            try:
                r.set(_DEFERRED_SCAN_GATE, now.isoformat(), ex=3600)
            finally:
                r.close()
        except Exception:  # noqa: BLE001
            pass  # the day-long gate stands: worst case the next scan is tomorrow
        return []
    if not rows:
        return []
    from src.workers.ops_alerts import send_ops_alert

    total = sum(row.n for row in rows)
    listed = "\n".join(f"{row.state} {row.county}  {row.marker}: {row.n}" for row in rows[:30])
    send_ops_alert(
        "deferred_backlog_stale", "results",
        f"{total} deferred lookup(s) unresolved after {_DEFERRED_STALE_AFTER.days} days",
        # Not "delivered": a lead held only for a missing address is swept too (A1).
        f"These leads (delivered, or held only for a missing address) still have a "
        f"lookup deferred, and the recovery sweep has "
        f"not resolved them in {_DEFERRED_STALE_AFTER.days} days (look for the "
        "mailing/owner/property recovery lines in the worker log):\n\n"
        f"{listed}",
    )
    return [tuple(row) for row in rows]


# A week, not a day, so a monitoring outage longer than a day still surfaces the run
# (Codex). Rows from before migration 099 (2026-09-20) are NULL by construction and
# fall outside it.
_DONE_WITHOUT_COUNT_LOOKBACK = timedelta(days=7)


def _alert_done_without_count(now: datetime) -> list[str]:
    """Ops-alert on any run that finished DONE without a recorded records_found.

    run_scrape_job refuses to continue when the count cannot be written, so this
    should never fire; it is the check that the refusal still holds. One aggregated
    alert per cooldown, not one per job. Returns the job ids found. Never raises.
    """
    from sqlalchemy import text

    from src.db.session import system_sync_session

    try:
        with system_sync_session() as db:
            rows = db.execute(
                text(
                    "SELECT j.id, sc.county, sc.record_type FROM jobs j "
                    "JOIN scraper_configs sc ON sc.id = j.scraper_config_id "
                    "WHERE j.status = 'done' AND j.records_found IS NULL "
                    "AND j.finished_at >= :since ORDER BY j.finished_at DESC"
                ),
                {"since": now - _DONE_WITHOUT_COUNT_LOOKBACK},
            ).all()
    except Exception:  # noqa: BLE001 — a monitoring read must not break the watchdog
        _logger.warning("done-without-count check failed", exc_info=True)
        return []
    if not rows:
        return []
    from src.workers.ops_alerts import send_ops_alert

    listed = "\n".join(f"{r.id}  {r.county} {r.record_type}" for r in rows[:20])
    send_ops_alert(
        "job_done_without_count", "jobs",
        f"{len(rows)} run(s) finished without a recorded record count",
        f"These runs finished DONE in the last {_DONE_WITHOUT_COUNT_LOOKBACK.days} days "
        "with jobs.records_found NULL, so nothing proves what they extracted:\n\n"
        f"{listed}\n\nCheck the job logs for the 'Scrape complete' line.",
    )
    return [str(r.id) for r in rows]


# Probes per canary tick. A unit is one (connector, record type): probing only a
# connector's first record type left every other type uncertified (P0-08, Codex).
CANARY_UNITS_PER_TICK = 5
# Slots per tick kept for the random rotation, whatever the priority backlog (Codex P1:
# a connector whose probe never records a verdict must not crowd out every other probe).
CANARY_ROUTINE_SLOTS = 2
# Its "history" windows are forward auction horizons and zero upcoming auctions is
# legitimate, so an empty probe never downgrades it; it has its own stale-source path.
_NO_ZERO_OUTPUT_DOWNGRADE = frozenset({"trustee_sale"})


def _canary_units(connectors, k: int = CANARY_UNITS_PER_TICK) -> list:
    """(connector, record_type) pairs to probe this tick.

    A connector never certified (no last_checked, or status 'unknown') is hidden from
    customers until a probe decides it, so one type of each such connector goes first:
    a random sample of them, capped so CANARY_ROUTINE_SLOTS stay for the random rotation
    through every other pair. A connector switched on used to wait for the rotation,
    a day or more (Benton tax_delinquent, 2026-11-14).

    A 'down' connector is hidden too, so it shares those priority slots: a random sample,
    one type each, the type paged down if its marker says so. One
    transient failure used to hide a working source until the rotation came back to it,
    30+ hours (Clallam tax_delinquent, 2026-11-16). Each group keeps a slot while the
    other has a backlog. Recovery probes run last in the tick; a down connector's other
    types stay in the rotation."""
    import random

    pending = [c for c in connectors if c.record_types and (c.last_checked is None or c.health_status == "unknown")]
    waiting = {c.id for c in pending}
    down = [c for c in connectors if c.record_types and c.id not in waiting and c.health_status == "down"]
    slots = max(k - CANARY_ROUTINE_SLOTS, 0)
    n_first = min(len(pending), slots - min(len(down), 1) if slots > 1 else slots)
    first = [(c, random.choice(c.record_types)) for c in random.sample(pending, n_first)]
    # A random sample, as for pending: a probe that times out every tick never records a
    # verdict, so an oldest-first order would put it first again and stop each run (Codex P2).
    recovering = random.sample(down, min(len(down), slots - n_first))
    marked = _down_marked_types(recovering)
    last = [(c, random.choice(marked.get(c.id) or c.record_types)) for c in recovering]
    # Pending connectors stay out of the rotation, so a stuck backlog gets only the
    # priority slots; their other types rotate in once a probe certifies them.
    chosen = {(c.id, rt) for c, rt in last}
    rest = [(c, rt) for c in connectors if c.id not in waiting
            for rt in (c.record_types or []) if (c.id, rt) not in chosen]
    # Recovery probes run last: one that times out every tick then costs only itself, never
    # the routine probes, and a sibling type probed in the same tick cannot write the one
    # shared status over the still-broken type's verdict (Codex P2s).
    units = first + random.sample(rest, min(k - len(first) - len(last), len(rest)))
    # Slots the rotation cannot fill go to the rest of the pending pairs.
    chosen = {(c.id, rt) for c, rt in units}
    spare = [(c, rt) for c in pending for rt in c.record_types if (c.id, rt) not in chosen]
    return units + random.sample(spare, min(k - len(units) - len(last), len(spare))) + last


def _down_marked_types(connectors) -> dict:
    """{connector id: [types paged down]} from their Redis markers, in one read.
    Advisory only: unreadable -> {}, and the caller probes any type."""
    pairs = [(c.id, rt) for c in connectors for rt in c.record_types]
    if not pairs:
        return {}
    try:
        r = _redis(timeout_s=2)  # advisory: a hung Redis must not stall the tick (Codex P2)
        try:
            values = r.mget([f"{_BAD_PREFIX}{cid}:{rt}" for cid, rt in pairs])
        finally:
            r.close()
    except Exception as exc:  # noqa: BLE001 -- the canary must not depend on Redis
        from src.utils.celery_limits import reraise_time_limit

        reraise_time_limit(exc)
        _logger.warning("Canary: down markers unreadable (%s); probing any type", type(exc).__name__)
        return {}
    marked: dict = {}
    for (cid, rt), value in zip(pairs, values, strict=True):
        if _text(value) in ("canary", _DOWN_UNSENT):
            marked.setdefault(cid, []).append(rt)
    return marked


def _canary_check_impl() -> None:
    """Probe a few (connector, record type) pairs to verify each source still yields.

    Updates county_connectors.health_status:
      - 'healthy'  — the 7-day probe returned >= 1 record, or it was empty but the
                     source has records further back (a lagged or quiet source)
      - 'degraded' — empty now AND confirmed empty historically. A connector that
                     was healthy is downgraded too, with an ops alert: a source that
                     returns nothing anywhere is not certified healthy (P0-08).
                     Still listed to customers.
      - 'down'     — the probe raised, or no scraper resolves (ops alert)

    health_status is ONE flag per connector and only decides what customers are
    listed (healthy and degraded both are), so the last probed record type sets
    it. The per-type truth is in the alerts, keyed by connector AND record type so
    one type's cooldown never silences another's.
    """
    from sqlalchemy import select

    from src.api.middleware.security import register_connector_domains_from_db
    from src.db.models import CountyConnector
    from src.db.session import SyncSessionLocal

    # Refresh the in-process SSRF allowlist so connectors added via
    # POST /scrapers/connectors after this worker booted are not falsely
    # marked `down` by the next canary cycle. Without this, the API
    # process's add_scrape_domain() call doesn't propagate to the worker
    # that runs canary_check, the canary's validate_scraping_target()
    # rejects the new base_url, and list_connectors() then hides the
    # connector from users (it filters out `down` rows by default).
    register_connector_domains_from_db()

    # Read, then let the session go before probing. A probe scrapes a county portal for
    # minutes; one transaction held across every probe was dropped by the pooler, and
    # the single commit at the end then lost every unit's result ("SSL SYSCALL error:
    # EOF detected", 2026-10-31). The rows stay usable detached (expire_on_commit=False),
    # so units sharing a connector still see each other's in-memory status.
    with SyncSessionLocal() as db:
        all_connectors = db.execute(
            select(CountyConnector).where(CountyConnector.active)
        ).scalars().all()
        db.expunge_all()

    units = _canary_units(all_connectors)
    _logger.info("Canary: checking %d (connector, record type) pairs of %d connectors",
                 len(units), len(all_connectors))

    # M6: a unit's alerts are queued only once its status is durably written (Codex P2),
    # and the queued ones go out even if a later unit stops the run.
    from src.workers.ops_alerts import send_ops_alert

    committed_alerts: list[tuple[str, str, str, str]] = []
    # DOWN alert key -> its type's marker, promoted to paged once that page went out.
    down_markers: dict[str, str] = {}
    # One status per connector (Codex P2s). A type that failed this tick keeps its connector
    # down whatever a sibling probed after it finds, and a connector down at the start stays
    # down until the last of its units this tick (its recovery probe runs last) has run, so
    # an interrupted tick never relists it on a sibling's word alone.
    was_down = {c.id for c, _ in units if c.health_status == "down"}
    last_unit = {c.id: i for i, (c, _) in enumerate(units)}
    failed: set = set()
    try:
        for i, (connector, record_type) in enumerate(units):
            unit_alerts: list[tuple[str, str, str, str]] = []
            mark = _probe_unit(connector, record_type, unit_alerts)
            if connector.health_status == "down":
                failed.add(connector.id)
            elif connector.id in failed or (connector.id in was_down and i < last_unit[connector.id]):
                connector.health_status = "down"
            connector.last_checked = datetime.now(UTC)
            if _record_unit(connector):
                committed_alerts.extend(unit_alerts)
                committed_alerts.extend(_apply_mark(connector, record_type, mark))
                if mark and mark[0] == _DOWN_UNSENT:
                    down_markers[f"{connector.county}/{connector.state}/{record_type}"] = (
                        _bad_key(connector, record_type))
            else:
                _logger.warning("Canary %s/%s %s: connector row is gone; result not recorded",
                                connector.county, connector.state, record_type)
    finally:
        for kind, key, subject, body in committed_alerts:
            delivered = send_ops_alert(kind, key, subject, body,
                                       webhook=kind != "canary_recovered")
            if kind == "canary" and delivered and key in down_markers:
                _mark_down_paged(down_markers[key])


def _record_unit(connector) -> bool:
    """Write one unit's verdict in its own short transaction. False if the row is gone."""
    from sqlalchemy import update

    from src.db.models import CountyConnector
    from src.db.session import SyncSessionLocal

    with SyncSessionLocal() as db:
        result = db.execute(
            update(CountyConnector).where(CountyConnector.id == connector.id)
            .values(health_status=connector.health_status, last_checked=connector.last_checked)
        )
        db.commit()
    return result.rowcount == 1


def _probe_unit(connector, record_type: str, pending_alerts: list) -> tuple[str, str] | None:
    """Probe one (connector, record type); set health_status; queue any ops alert.

    Returns this type's own verdict for _apply_mark: ("ok", evidence) when the type
    yielded, (alert kind, "") when it was paged as broken, None when the probe proved
    neither (an inconclusive history, or an empty trustee_sale).
    """
    import asyncio

    from src.scrapers.registry import UnsupportedCountyError, get_scraper_class

    where = f"{connector.county}/{connector.state}"
    # M6: alert only on the TRANSITION into a bad state (the cooldown also dedupes).
    prev_status = connector.health_status
    # Whether THIS type is already paged down. The connector's status cannot say: a
    # second type breaking on a connector another type had already taken down was never
    # paged (Codex).
    already_down = _marked_bad(connector, record_type) == "canary"
    mark = None
    try:
        scraper_class, matched_type = get_scraper_class(connector.county, connector.state, record_type)
        # Probe a 7-day window. A 1-day window produces false-positive "degraded"
        # statuses for rural counties that routinely file 0 probates or
        # pre-foreclosures on a given day.
        today = datetime.now(UTC).date()
        week_ago = today - timedelta(days=7)
        records = asyncio.run(
            _canary_scrape(scraper_class, week_ago.strftime("%m/%d/%Y"), today.strftime("%m/%d/%Y"),
                           record_type=matched_type)
        )
        if records:
            connector.health_status = "healthy"
            mark = ("ok", f"{len(records)} records in the last 7 days")
        elif getattr(scraper_class, "CANARY_ACCEPTS_VALIDATED_EMPTY", False):
            # The scraper proves an empty answer is the very search it asked for and
            # raises on anything else (a sparse source: Asotin's ~2 lis pendens a year),
            # so an empty week is a verified zero. Healthy from any status, no history
            # probe; a failure still takes the DOWN path below.
            connector.health_status = "healthy"
            mark = ("ok", "validated empty search")
        elif record_type in _NO_ZERO_OUTPUT_DOWNGRADE and prev_status == "healthy":
            pass  # see _NO_ZERO_OUTPUT_DOWNGRADE
        else:
            # Empty this week. Tell a data-LAGGED but working source (records
            # further back, e.g. AcclaimWeb "released through" ~2 months behind)
            # from a broken one. Only a CONFIRMED empty history counts against a
            # source: a history probe that errored proves nothing either way.
            history = _canary_probe_historical(scraper_class, today, matched_type)
            if history == "hit":
                connector.health_status = "healthy"
                mark = ("ok", "none this week, older records found: extraction works, "
                              "but check the source is still publishing")
                _logger.info("Canary %s %s: source_lagged (current week empty, "
                             "historical records OK) -> healthy", where, record_type)
            elif history == "empty":
                # Nothing this week and nothing in any window back: a broken
                # extraction or a source that stopped publishing. It used to stay
                # healthy whatever the probe found (sticky health), so it looked
                # like a quiet week. Paged EVERY time it is confirmed, whatever the
                # connector's status: that is one flag for all its types, so gating
                # on it let a second broken type go unpaged (Codex P1). The
                # per-type cooldown dedupes repeats. 'degraded' is still listed.
                connector.health_status = "degraded"
                # Zero upcoming auctions is legitimate: a trustee_sale pair is never paged.
                if record_type not in _NO_ZERO_OUTPUT_DOWNGRADE:
                    mark = ("canary_zero_output", "")
                    pending_alerts.append((
                        "canary_zero_output", f"{where}/{record_type}",
                        f"Canary ZERO OUTPUT: {where} {record_type} (was {prev_status})",
                        f"connector={where}\nrecord_type={record_type}\n"
                        "The 7-day probe and every historical window returned no records. "
                        "The portal answered, so this is a broken extraction or a source "
                        "that stopped publishing.",
                    ))
            elif prev_status in ("unknown", "down"):
                # Empty now and the history could not be read: not proven working.
                # A healthy source keeps its status until a probe can say.
                connector.health_status = "degraded"
        _logger.info("Canary %s %s: %s (%d records)", where, record_type,
                     connector.health_status, len(records))
    except Exception as exc:
        from src.utils.celery_limits import reraise_time_limit

        reraise_time_limit(exc)  # out of time is not the source being down
        site = _raise_site(exc)
        if isinstance(exc, UnsupportedCountyError):
            _logger.warning("Canary: no scraper for %s %s", where, record_type)
        else:
            _logger.error("Canary failed for %s %s: %s at %s", where, record_type,
                          type(exc).__name__, site)
        connector.health_status = "down"
        # Stored as unsent until the page is delivered, so every failure on the way
        # (no route, Redis, a time limit) leaves it to page again, never silent (Codex).
        mark = ("canary", "") if already_down else (_DOWN_UNSENT, "")
        # A previously-working source just broke: page ops. Exception CLASS and
        # raise site only, never its text (scraper errors can embed raw page
        # content, a PII risk: Codex P2).
        if not already_down:
            pending_alerts.append((
                "canary", f"{where}/{record_type}",
                f"Canary DOWN: {where} {record_type} (was {prev_status})",
                f"connector={where}\nrecord_type={record_type}\n"
                f"previous_status={prev_status}\n"
                f"error_class={type(exc).__name__}\n"
                f"raise_site={site}",
            ))
    return mark


# Which (connector, record type) pairs are paged as broken, and how. health_status is one
# flag per connector, so it can tell neither a second type breaking from the first nor a
# type's own recovery from another type's success. Redis, best-effort (owner + Codex,
# 2026-11-15): a lost key costs one extra DOWN page (still cooldown-limited) or one
# missed all-clear, never a wrong health_status.
_BAD_PREFIX = "canary:bad:"
# Down, and its page has not (yet) gone out on any route: the next probe pages again.
_DOWN_UNSENT = "canary_unsent"


def _bad_key(connector, record_type: str) -> str:
    return f"{_BAD_PREFIX}{connector.id}:{record_type}"


def _redis(timeout_s: float | None = None):
    import redis as sync_redis

    from src.config import settings

    client = sync_redis.from_url(settings.REDIS_URL, **settings.redis_kwargs())
    if timeout_s is not None:
        # After parsing: URL query options would otherwise win over from_url kwargs (Codex P2).
        client.connection_pool.connection_kwargs.update(
            socket_timeout=timeout_s, socket_connect_timeout=timeout_s)
    return client


def _text(value) -> str | None:
    return value.decode() if isinstance(value, bytes) else value


def _marked_bad(connector, record_type: str) -> str | None:
    """The alert kind this type is paged as broken with, or None. Unreadable -> None,
    so a still-broken type pages again (noisy beats silent; the cooldown dedupes)."""
    try:
        r = _redis()
        try:
            return _text(r.get(_bad_key(connector, record_type)))
        finally:
            r.close()
    except Exception as exc:  # noqa: BLE001 -- the canary must not depend on Redis
        from src.utils.celery_limits import reraise_time_limit

        reraise_time_limit(exc)
        _logger.warning("Canary: down marker unreadable (%s); paging as new", type(exc).__name__)
        return None


def _apply_mark(connector, record_type: str, mark) -> list[tuple[str, str, str, str]]:
    """Record this type's verdict once its status is written; return any all-clear.

    Only this type's own success clears its marker, so another type on the connector
    probing healthy never announces a recovery that did not happen.
    """
    if mark is None:
        return []
    state, evidence = mark
    key = _bad_key(connector, record_type)
    try:
        r = _redis()
        try:
            if state != "ok":
                r.set(key, state)
                return []
            pipe = r.pipeline()  # MULTI: read and clear as one step
            pipe.get(key)
            pipe.delete(key)
            was, _ = pipe.execute()
        finally:
            r.close()
    except Exception as exc:  # noqa: BLE001 -- the canary must not depend on Redis
        from src.utils.celery_limits import reraise_time_limit

        reraise_time_limit(exc)
        _logger.warning("Canary: down marker not updated (%s)", type(exc).__name__)
        return []
    was = _text(was)
    if not was:
        return []
    where = f"{connector.county}/{connector.state}"
    label = "DOWN" if was in ("canary", _DOWN_UNSENT) else "ZERO OUTPUT"
    return [(
        "canary_recovered", f"{where}/{record_type}",
        f"Canary RECOVERED: {where} {record_type} (was {label})",
        f"connector={where}\nrecord_type={record_type}\nwas={label}\nevidence={evidence}",
    )]


def _mark_down_paged(key: str) -> None:
    """A down type's page went out: later probes stay quiet until it recovers."""
    try:
        r = _redis()
        try:
            r.set(key, "canary", xx=True)
        finally:
            r.close()
    except Exception as exc:  # noqa: BLE001 -- the canary must not depend on Redis
        from src.utils.celery_limits import reraise_time_limit

        reraise_time_limit(exc)
        _logger.warning("Canary: down page not marked sent (%s); it pages again",
                        type(exc).__name__)


_SRC_ROOT = Path(__file__).resolve().parents[2]  # <repo>/src


def _frame_site(frame) -> str:
    """'src/...py:LINE in FUNC' for our code; only the file name for anything else
    (a library path can carry a user name). No source text, no locals."""
    try:
        rel = Path(frame.filename).resolve().relative_to(_SRC_ROOT).as_posix()
        where = f"src/{rel}"
    except (ValueError, OSError):
        where = Path(frame.filename.replace("\\", "/")).name or "?"
    return f"{where}:{frame.lineno} in {frame.name}"


def _raise_site(exc: BaseException) -> str:
    """Where the error was raised, PII-safe: the canary logs only the exception
    class, so without this a failure cannot be traced. Follows up to 3 explicit
    causes (raise ... from ...). Never raises."""
    try:
        sites, seen = [], set()
        while exc is not None and id(exc) not in seen and len(sites) < 3:
            seen.add(id(exc))
            frames = traceback.StackSummary.extract(
                traceback.walk_tb(exc.__traceback__), lookup_lines=False, capture_locals=False)
            if frames:
                site = _frame_site(frames[-1])
                ours = [f for f in frames if _frame_site(f).startswith("src/")]
                if ours and ours[-1] is not frames[-1]:
                    site = f"{_frame_site(ours[-1])} -> {site}"
            else:
                site = "unknown"
            sites.append(site if not sites else f"cause {type(exc).__name__} at {site}")
            exc = exc.__cause__
        return "; ".join(sites)
    except Exception:  # noqa: BLE001 -- diagnostics must never stop the canary
        return "unknown"


async def _canary_scrape(scraper_class, date_from: str, date_to: str,
                         record_type: str | None = None) -> list:
    """One read-only scrape of ``record_type``. Built like _run_scraper builds it:
    a multi-type scraper constructed without the type probes its DEFAULT type, so
    every other type would be certified by the default one's answer (Codex P1)."""
    import inspect

    try:
        params = inspect.signature(scraper_class).parameters
    except (ValueError, TypeError):
        params = {}
    kwargs = {"record_type": record_type} if record_type and "record_type" in params else {}
    async with scraper_class(**kwargs) as scraper:
        return await scraper.scrape(date_from, date_to)


def _canary_probe_historical(scraper_class, today, record_type: str | None = None) -> str:
    """"hit" if any historical fallback window has a record, "empty" if every
    window answered with none, "inconclusive" if none hit and one errored.

    Read-only: uses the same scrape() path as the live probe (returns records,
    persists nothing). Stops at the first hit. Only "empty" may count against a
    source: a transient or blocked historical probe proves nothing, and must never
    downgrade a connector (P0-08, Codex). Bounded by _CANARY_HISTORICAL_WINDOWS.
    """
    import asyncio

    errored = False
    for days_start, days_end in _CANARY_HISTORICAL_WINDOWS:
        win_from = (today - timedelta(days=days_start)).strftime("%m/%d/%Y")
        win_to = (today - timedelta(days=days_end)).strftime("%m/%d/%Y")
        try:
            records = asyncio.run(_canary_scrape(scraper_class, win_from, win_to, record_type))
        except Exception as exc:  # transient/blocked historical probe: proves nothing
            from src.utils.celery_limits import reraise_time_limit

            reraise_time_limit(exc)
            _logger.info(
                "Canary historical probe %s-%s errored: %s",
                win_from, win_to, type(exc).__name__,
            )
            errored = True
            continue
        if records:
            _logger.info(
                "Canary historical probe hit %s-%s: %d records",
                win_from, win_to, len(records),
            )
            return "hit"
    return "inconclusive" if errored else "empty"


# ─── Enrichment-source canary ────────────────────────────────────────────────
# `source_health` was designed around a canary that was never written. Its own
# docstring says a blocked source stays blocked "until a canary clears it", and
# `sources_due_for_probe` / `mark_probe_failed` / the recovery transition had no
# production caller at all -- only tests. The result, verified in production on
# 2026-09-07: `king_erealproperty` sat `throttled` from 2026-09-04 11:15Z with
# `last_probe_at = NULL` and `consecutive_probe_failures = 0`. Three days, zero
# probes, while the source itself answered 60/60 requests with HTTP 200.
#
# `canary_check` above probes county CONNECTORS (can we still scrape the portal).
# This probes enrichment SOURCES (can we still enrich from them). Different
# tables, different failure modes, deliberately separate tasks.
#
# One probe per due source per tick, claimed atomically so overlapping ticks
# cannot double-escalate one outage, and applied under the claim token so a
# probe that was in flight when a fresh outage landed cannot erase it.
_SOURCE_PROBE_MIN_INTERVAL = timedelta(minutes=10)


def _enrichment_source_canary_impl() -> None:
    """Probe each enrichment source whose cooldown has expired; clear or escalate."""
    from src.db.session import system_sync_session
    from src.scrapers.enrichment.source_health import (
        claim_probe,
        resolve_probe,
        sources_due_for_probe,
    )
    from src.scrapers.enrichment.source_probe import PROBES

    with system_sync_session() as db:
        try:
            due = sources_due_for_probe(db)
        except Exception as exc:  # noqa: BLE001 -- a health read must not kill the beat
            _logger.error("Enrichment canary: could not list due sources: %s", str(exc)[:200])
            return
        if not due:
            return
        _logger.info("Enrichment canary: %d source(s) due for probe: %s", len(due), ", ".join(due))
        for source_key in due:
            probe = PROBES.get(source_key)
            if probe is None:
                # Leave it alone rather than guess. Clearing a source we cannot
                # actually verify would put real traffic back onto it blind.
                _logger.warning(
                    "Enrichment canary: no probe registered for %s — leaving it in cooldown",
                    source_key,
                )
                continue
            token = claim_probe(db, source_key, _SOURCE_PROBE_MIN_INTERVAL)
            if token is None:
                continue  # another tick already claimed it
            try:
                healthy, detail = probe(db)
            except Exception as exc:  # noqa: BLE001 -- a probe crash is a failed probe
                healthy = False
                detail = f"probe raised {type(exc).__name__}: {str(exc)[:180]}"
            if not resolve_probe(db, source_key, token, healthy=healthy, reason=detail):
                continue  # stale verdict, already logged
            _alert_source_probe(source_key, healthy, detail)


def _alert_source_probe(source_key: str, healthy: bool, detail: str) -> None:
    """Tell ops that an enrichment source recovered or is still refusing us."""
    from src.workers.ops_alerts import send_ops_alert

    try:
        if healthy:
            send_ops_alert(
                "enrichment_source", f"{source_key}/recovered",
                f"Enrichment source recovered: {source_key}",
                f"{source_key} answered a liveness probe and is back in service.\n\n{detail}",
            )
        else:
            send_ops_alert(
                "enrichment_source", f"{source_key}/down",
                f"Enrichment source still unavailable: {source_key}",
                f"{source_key} failed its liveness probe and stays in cooldown.\n\n{detail}",
            )
    except Exception as exc:  # noqa: BLE001 -- alerting must never break the canary
        _logger.error("Enrichment canary: alert failed for %s: %s", source_key, str(exc)[:200])
