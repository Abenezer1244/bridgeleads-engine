"""Body logic for the schedule-dispatch beat tasks.

Holds the verbatim bodies of dispatch_scheduled_jobs and
dispatch_scheduled_batches, the shared _due_occurrence, and redeliver() for jobs whose
Celery message may be lost. scheduler.py re-exports _dispatch_due_batches so existing
imports (and tests) keep resolving from src.workers.scheduler.
"""

import calendar
from datetime import UTC, datetime, timedelta

from src.utils.logger import setup_logger

_logger = setup_logger("worker.scheduler")

# A `scheduled` job created this recently blocks another for the same config. The unique
# (config, scheduled_for) key is what stops a double run of one time; this also covers a
# schedule edited to a neighbouring minute right after its run.
_SCHEDULED_DEDUP_MINUTES = 3


# A run the scheduler could not start on time is still started this long after.
_CATCH_UP = timedelta(hours=6)
_TICK_DRIFT = timedelta(minutes=1)
# Configs handled per transaction.
_DISPATCH_CHUNK = 500


def _scheduled_dispatch_blockers(
    db, due: dict[str, datetime], now: datetime
) -> set[str]:
    """Of the due configs (id -> scheduled time), those that must not get a job now.

    Blocked when any job holds the config's run slot (any trigger: a scheduled run never
    starts on top of another), a `scheduled` one was created within
    _SCHEDULED_DEDUP_MINUTES, this scheduled time already has its job, or, for a late
    run, another run was under way at that time (an overlap is skipped, not deferred).
    A manual "Run now" outside these does not suppress the scheduled run.
    """
    from sqlalchemy import and_, or_, select

    from src.db.models import Job

    if not due:
        return set()
    cutoff = now - timedelta(minutes=_SCHEDULED_DEDUP_MINUTES)
    oldest = min(due.values())
    slot = Job.holds_run_slot()
    recent = and_(Job.trigger == "scheduled", Job.created_at >= cutoff)
    rows = db.execute(
        select(
            Job.scraper_config_id, or_(slot, recent).label("blocks"),
            Job.scheduled_for, Job.created_at, Job.finished_at,
        ).where(
            Job.scraper_config_id.in_(due),
            or_(slot, recent, Job.scheduled_for >= oldest, Job.finished_at >= oldest),
        )
    ).all()
    blocked = set()
    for config_id, blocks, scheduled_for, created_at, finished_at in rows:
        at = due[config_id]
        overlapped = (_is_late(at, now) and finished_at is not None
                      and created_at <= at <= finished_at)
        if blocks or scheduled_for == at or overlapped:
            blocked.add(config_id)
    return blocked


def _coerce_schedule_int(value: object, lo: int, hi: int, fallback: int) -> int:
    """Coerce a persisted-JSON schedule value to an int clamped to [lo, hi].

    Schedule values are range-validated by ScheduleConfig at the API boundary,
    but the stored JSON column can also hold legacy / hand-edited junk. Coercing
    here keeps a bad value from crashing the beat. Used by BOTH the run-time
    matcher and the batch occurrence key, so a value that passes the matcher can
    never then blow up `now.replace(hour=...)` (Codex P1).
    """
    try:
        return min(max(int(value), lo), hi)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return fallback


def _edited_since(config, at: datetime, now: datetime) -> bool:
    """A missed time from before the config's last change was not its schedule yet."""
    return _is_late(at, now) and max(config.created_at, config.updated_at) > at


def _still_due(db, due: dict[str, datetime], now: datetime) -> list:
    """The configs whose schedule, as committed now, still asks for that time. Held FOR
    SHARE until the chunk commits: an edit takes FOR UPDATE, so it is either seen here
    or waits and then finds the job (it answers 409)."""
    from sqlalchemy import select

    from src.db.models import ScraperConfig

    configs = db.execute(
        select(ScraperConfig).where(ScraperConfig.id.in_(due))
        .order_by(ScraperConfig.id).with_for_update(read=True)
        .execution_options(populate_existing=True)
    ).scalars()
    return [c for c in configs
            if c.active and _due_occurrence(c.schedule or {}, now) == due[c.id]
            and not _edited_since(c, due[c.id], now)]


def _dispatch_due_jobs(db, now: datetime, unavailable: list[dict] | None = None) -> list[str]:
    """Create a 'pending' Job for each active config whose schedule is due.

    Returns the created job ids; the caller enqueues them after. Skips configs that are
    manual, not due, over the user's record limit, frozen, outside their plan, or blocked
    (_scheduled_dispatch_blockers). Commits every _DISPATCH_CHUNK configs: everyone on the
    default 06:00 comes due in one minute, and one at a time 10,000 cost 40,006 queries.

    A config created or edited after a missed time does not catch it up: that time was not
    its schedule yet. A run refused for payment or plan can still start within the catch-up
    window once the account may run again.

    No broker I/O, so it is unit-testable with a fixed `now`.
    """
    import uuid

    from sqlalchemy import select
    from sqlalchemy.dialects.postgresql import insert as pg_insert

    from src.api.entitlements import ConfigRow, config_run_violation, should_block_run
    from src.api.quota import quota_block_reason
    from src.api.quota_window import effective_plan
    from src.config import settings
    from src.db.models import CountyConnector, Job, JobLog, ScraperConfig, User
    from src.scrapers.registry import unavailable_record_type

    created: list[str] = []
    skipped_limit = 0
    configs = db.execute(select(ScraperConfig).where(ScraperConfig.active)
        # One lock order for two ticks inserting at once.
        .order_by(ScraperConfig.id)
    ).scalars().all()
    connectors = db.execute(
        select(CountyConnector).where(CountyConnector.active)
    ).scalars().all()

    active_by_user: dict[str, list[ConfigRow]] = {}
    due: dict[str, datetime] = {}
    by_id: dict[str, ScraperConfig] = {}
    for c in configs:
        active_by_user.setdefault(c.user_id, []).append(ConfigRow(
            c.id, c.state, c.county, c.record_type, c.created_at, c.active, c.paused_reason))
        at = _due_occurrence(c.schedule or {}, now)
        if at is None or _edited_since(c, at, now):
            continue
        due[c.id] = at
        by_id[c.id] = c

    ids = list(due)
    for start in range(0, len(ids), _DISPATCH_CHUNK):
        chunk = {cid: due[cid] for cid in ids[start:start + _DISPATCH_CHUNK]}
        try:
            # Cheap pre-check; the unique (scraper_config_id, scheduled_for) and the
            # one-active-run index are what two concurrent ticks cannot get past.
            blocked = _scheduled_dispatch_blockers(db, chunk, now)
            ready = _still_due(db, {cid: at for cid, at in chunk.items() if cid not in blocked},
                               now)
            users = {u.id: u for u in db.execute(
                select(User).where(User.id.in_({c.user_id for c in ready}))
            ).scalars()}
            rows: list[dict] = []
            notices: list[dict] = []
            for config in ready:
                at = chunk[config.id]
                user = users.get(config.user_id)
                # A late config is looked at again every minute: say why it is refused once.
                late = _is_late(at, now)
                # WINDOW-AWARE (a raw records_used read would skip on the previous window's
                # usage), and refuses an account frozen on a failed payment.
                refused = quota_block_reason(user) if user else None
                if refused:
                    skipped_limit += 1
                    if not late:
                        _logger.info("Skipping config %s — user %s blocked: %s",
                                     config.id, config.user_id, refused)
                    continue
                # A config can outlive a downgrade: re-validate against the CURRENT plan.
                plan = effective_plan(user) if user else "starter"
                violation = config_run_violation(
                    plan, config.state, config.county, config.record_type,
                    active_by_user[config.user_id],
                )
                if violation and (
                    settings.ENTITLEMENT_ENFORCEMENT if late
                    else should_block_run(violation, user_id=str(config.user_id), plan=plan,
                                          context="schedule_single")
                ):
                    continue
                # No active connector serves it (D1): the occurrence is recorded as a failed
                # run with the reason, so the customer sees why it did not run, and is never
                # enqueued. Same occurrence key, so one row.
                reason = unavailable_record_type(connectors, config.county, config.state,
                                                 config.record_type)
                # Core insert, so Python-side default= does not apply: every NOT-NULL
                # column without a server_default is set here.
                rows.append({
                    "id": str(uuid.uuid4()), "user_id": config.user_id,
                    "scraper_config_id": config.id, "trigger": "scheduled",
                    "status": "failed" if reason else "pending",
                    "finished_at": now if reason else None, "error_message": reason,
                    "page_current": 0, "page_total": 0, "record_count": 0, "retry_count": 0,
                    "scheduled_for": at,
                })
            if not rows:
                db.commit()  # lets go of the chunk's schedules
                continue
            # DO NOTHING has no target: an occurrence another tick already dispatched, or a
            # run of this config that started meanwhile, is skipped either way.
            inserted = set(db.execute(
                pg_insert(Job.__table__).values(rows).on_conflict_do_nothing()
                .returning(Job.__table__.c.id)
            ).scalars())
            for row in rows:
                if row["id"] not in inserted:
                    continue
                reason = row["error_message"]
                if reason is None:
                    continue
                config = by_id[row["scraper_config_id"]]
                db.add(JobLog(job_id=row["id"], level="error", message=reason))
                notices.append({"user_id": str(config.user_id), "job_id": row["id"],
                                "name": config.name, "county": config.county,
                                "reason": reason})
                _logger.info("Scheduled run %s not started: %s (job_id=%s)",
                             config.id, reason, row["id"])
            db.commit()
            created += [row["id"] for row in rows
                        if row["id"] in inserted and row["error_message"] is None]
            if unavailable is not None:
                unavailable += notices
        except Exception:
            # Only this chunk: the ones committed before it must still be enqueued by the
            # caller, and the next tick catches this one up.
            db.rollback()
            _logger.exception("dispatch_scheduled_jobs: %d config(s) not dispatched",
                              len(chunk))

    if created:
        _logger.info(
            "dispatch_scheduled_jobs: created %d, skipped %d (over limit)",
            len(created), skipped_limit,
        )
    return created


# One tick re-sends at most this many waiting jobs, and each at most hourly: the broker
# does not dedupe, so in a backlog every sweep used to send the same jobs again.
_REDELIVER_LIMIT = 500
_REDELIVER_EVERY_S = 3600


def redeliver(jobs: list[tuple[str, int]]) -> int:
    """Re-send the Celery message of 'pending' jobs, given as (id, retry_count), in the
    order given. Returns how many were sent. Never raises: the next sweep tries again.

    A job re-queued since (a higher retry_count) is sent at once. Extra messages are
    harmless (run_scrape_job claims pending -> queued once), only wasteful.
    """
    from sqlalchemy import select

    from src.config.constants import SCRAPE_QUEUE_DEFAULT, scrape_queue_for_plan
    from src.db.models import Job, User
    from src.db.session import system_sync_session
    from src.workers.scheduler_helpers.health import _redis
    from src.workers.tasks import run_scrape_job

    if not jobs:
        return 0
    keys = {str(jid): f"scrape-redelivered:{jid}:{retry}" for jid, retry in jobs}
    sent = failed = 0
    try:
        r = _redis(timeout_s=2)
        ids, fresh = list(keys), []
        for start in range(0, len(ids), 1000):
            page = ids[start:start + 1000]
            seen = r.mget([keys[j] for j in page])
            fresh += [j for j, s in zip(page, seen, strict=True) if s is None]
        fresh = fresh[:_REDELIVER_LIMIT]
        if not fresh:
            return 0
        with system_sync_session() as db:
            plans = dict(db.execute(
                select(Job.id, User.plan).join(User, User.id == Job.user_id)
                .where(Job.id.in_(fresh))
            ).all())
        for jid in fresh:
            if not r.set(keys[jid], "1", nx=True, ex=_REDELIVER_EVERY_S):
                continue  # another sweep sent it meanwhile
            queue = scrape_queue_for_plan(plans[jid]) if jid in plans else SCRAPE_QUEUE_DEFAULT
            try:
                run_scrape_job.apply_async(args=[jid], queue=queue)
            except Exception as exc:  # noqa: BLE001 — the others still go
                r.delete(keys[jid])  # not sent: do not make it wait an hour
                failed += 1
                _logger.warning("Re-sending job %s failed: %s", jid, str(exc)[:200])
                if failed == 3:
                    break  # the broker is down, and each try waits out its timeout
                continue
            sent += 1
        _logger.warning("Re-sent %d waiting job(s)", sent)
    except Exception as exc:  # noqa: BLE001
        _logger.warning("Re-sending waiting jobs stopped after %d of %d: %s",
                        sent, len(jobs), str(exc)[:200])
    return sent


def _dispatch_scheduled_jobs_impl() -> None:
    """Enqueue jobs for all active scraper configs whose schedule matches now.

    Runs every minute. Idempotent. COMMIT-BEFORE-ENQUEUE (was enqueue-before-
    commit): the 'pending' rows commit FIRST, then the Celery tasks publish, so a
    worker can never consume a task before its row is durably visible to
    run_scrape_job's atomic pending->queued claim (the old order could strand a
    job 'pending' if the message was consumed pre-commit). A lost publish leaves a
    committed fresh-pending job that the watchdog re-delivers (health.py).
    """
    from sqlalchemy import select

    from src.config.constants import SCRAPE_QUEUE_DEFAULT, scrape_queue_for_plan
    from src.db.models import Job, User
    from src.db.session import SyncSessionLocal
    from src.workers.tasks import run_scrape_job

    now = datetime.now(UTC)
    unavailable: list[dict] = []
    with SyncSessionLocal() as db:
        created = _dispatch_due_jobs(db, now, unavailable)
        db.commit()

        # Resolve each job's queue from the OWNER'S plan, in one query, after the
        # rows are committed. This used to be a bare run_scrape_job.delay(jid),
        # which takes the task's declared route (`scrape`) for every plan — so
        # the Business/Agency priority queue applied to a manual button press and
        # to no scheduled run at all, which is the work a priority tier is bought
        # for. Reading the persisted owner (rather than threading the plan out of
        # _dispatch_due_jobs) keeps that function's tested return contract intact.
        queue_by_job: dict[str, str] = {}
        if created:
            for jid, plan in db.execute(
                select(Job.id, User.plan)
                .join(User, User.id == Job.user_id)
                .where(Job.id.in_(created))
            ).all():
                queue_by_job[str(jid)] = scrape_queue_for_plan(plan)

    # The failure notice for an occurrence recorded failed (type unavailable), after
    # commit and only for rows this tick inserted, as the worker's fail path sends it.
    if unavailable:
        from src.workers.notification_emit import create_notification

        for n in unavailable:
            create_notification(
                user_id=n["user_id"], type="job_failed", job_id=n["job_id"],
                detail={"scraper_name": n["name"], "county": n["county"],
                        "error_summary": n["reason"][:200]},
            )

    # Enqueue AFTER commit. Per-item try/except: a broker failure on one must not
    # abort the rest, and a lost publish is recovered by the watchdog.
    for jid in created:
        try:
            run_scrape_job.apply_async(
                args=[jid], queue=queue_by_job.get(jid, SCRAPE_QUEUE_DEFAULT)
            )
        except Exception as exc:  # noqa: BLE001 — recovered by the watchdog
            _logger.warning(
                "dispatch_scheduled_jobs: enqueue of %s failed (watchdog recovers): %s",
                jid, str(exc)[:200],
            )


def _due_occurrence(schedule: dict, now: datetime) -> datetime | None:
    """The scheduled time (UTC) this schedule should run for at `now`, or None.

    Its latest time no more than _CATCH_UP old, or one minute ahead (beat-tick drift).
    The tick shares worker slots with hour-long scrapes: with the old one-minute window,
    a tick two minutes late lost the run for the day. Values come from a persisted JSON
    column, so bad ones fall back (Monday, the 1st); day 31 is a short month's last day.
    """
    frequency = schedule.get("frequency")
    hour = _coerce_schedule_int(schedule.get("run_at_hour", 6), 0, 23, 6)
    minute = _coerce_schedule_int(schedule.get("run_at_minute", 0), 0, 59, 0)
    weekday = _coerce_schedule_int(schedule.get("run_at_weekday", 0), 0, 6, 0)
    month_day = _coerce_schedule_int(schedule.get("run_at_day_of_month", 1), 1, 31, 1)
    this_minute = now.replace(second=0, microsecond=0)
    latest = this_minute + _TICK_DRIFT
    for day in (latest, latest - timedelta(days=1)):
        at = day.replace(hour=hour, minute=minute)
        if not this_minute - _CATCH_UP <= at <= latest:
            continue
        last_day = calendar.monthrange(at.year, at.month)[1]
        if (
            frequency == "daily"
            or (frequency == "weekly" and at.weekday() == weekday)
            or (frequency == "monthly" and at.day == min(month_day, last_day))
        ):
            return at
    return None


def _is_late(occurrence: datetime, now: datetime) -> bool:
    """A catch-up run, rather than one fired at its time."""
    return now.replace(second=0, microsecond=0) - occurrence > _TICK_DRIFT


def _dispatch_due_batches(db, now: datetime) -> list[str]:
    """Create a 'pending' BatchRun for every active, due, scheduled batch.

    Returns the created run ids (caller enqueues AFTER commit). Idempotency is
    DURABLE, not read-then-insert (Codex P1s):
      - occurrence key = the batch's scheduled time (_due_occurrence), NOT the tick
        minute: many ticks match one occurrence and uq_batch_runs_occurrence keeps
        the first.
      - a still-active previous run also rejects the insert (partial unique
        uq_batch_runs_one_active) — a batch can't stack runs.
    Both collisions surface through INSERT .. ON CONFLICT DO NOTHING (no
    IntegrityError to race on; the loser is simply a no-op).
    """
    import uuid as _uuid

    from sqlalchemy import or_, select
    from sqlalchemy.dialects.postgresql import insert as pg_insert

    from src.db.models import BatchRun, ScraperBatch, User

    created: list[str] = []
    batches = db.execute(
        select(ScraperBatch).where(ScraperBatch.status == "active")
    ).scalars().all()
    due = {}
    for batch in batches:
        at = _due_occurrence(batch.schedule or {}, now)
        # A batch's schedule cannot be edited, so only its creation can postdate a time.
        if at is not None and not (_is_late(at, now) and batch.created_at > at):
            due[batch.id] = at
    runs = db.execute(
        select(BatchRun.batch_id, BatchRun.scheduled_for, BatchRun.created_at,
               BatchRun.completed_at)
        .where(BatchRun.batch_id.in_(due),
               or_(BatchRun.scheduled_for >= min(due.values()),
                   BatchRun.completed_at >= min(due.values())))
    ).all() if due else []
    # This time already has its run, or (late only) another run was under way at it: an
    # overlap is skipped, not deferred, as it is on time (uq_batch_runs_one_active).
    settled = {
        r.batch_id for r in runs
        if r.scheduled_for == due[r.batch_id]
        or (_is_late(due[r.batch_id], now) and r.completed_at is not None
            and r.created_at <= due[r.batch_id] <= r.completed_at)
    }
    for batch in batches:
        if batch.id not in due or batch.id in settled:
            continue
        occurrence = due[batch.id]

        from src.api.quota import quota_block_reason

        # Quota gate at fire time (same boundary as dispatch_scheduled_jobs);
        # dispatch_batch_run re-checks at materialize time. Covers both an
        # exhausted entitlement window and a payment freeze.
        user = db.get(User, batch.user_id)
        _blocked = quota_block_reason(user) if user else None
        if _blocked:
            if not _is_late(occurrence, now):  # a late one is looked at every minute
                _logger.info(
                    "dispatch_scheduled_batches: skipping batch %s — %s",
                    batch.id, _blocked,
                )
            continue

        run_id = str(_uuid.uuid4())
        inserted = db.execute(
            pg_insert(BatchRun.__table__)
            .values(
                id=run_id,
                batch_id=batch.id,
                user_id=batch.user_id,
                status="pending",
                child_job_ids=[],
                excluded_no_date_count=0,
                dispatch_attempts=0,
                scheduled_for=occurrence,
            )
            .on_conflict_do_nothing()  # any unique: dup occurrence OR active run
        ).rowcount
        if inserted:
            created.append(run_id)
            _logger.info(
                "dispatch_scheduled_batches: run %s created for batch %s (%s)",
                run_id, batch.id, occurrence.isoformat(),
            )
    return created


def _dispatch_scheduled_batches_impl() -> None:
    """2B: enqueue a run for every active batch whose schedule matches now.

    Runs every minute (mirrors dispatch_scheduled_jobs). The created 'pending'
    run is the durable intent — if the .delay below is lost, batch_recovery_sweep
    re-dispatches it; everything downstream (fan-out, completion barrier,
    combined CSV, delivery) is the existing Track A machinery.
    """
    from src.db.session import system_sync_session
    from src.workers.batch_tasks import dispatch_batch_run

    now = datetime.now(UTC)
    with system_sync_session() as db:
        created = _dispatch_due_batches(db, now)
        db.commit()

    # Enqueue AFTER commit (commit-before-delay, like every other dispatcher).
    # Per-item try/except: a broker failure leaves the durable pending run for
    # the recovery sweep.
    for rid in created:
        try:
            dispatch_batch_run.delay(rid)
        except Exception as exc:  # noqa: BLE001 — recovered by the sweep
            _logger.warning(
                "dispatch_scheduled_batches: enqueue of %s failed (sweep recovers): %s",
                rid, str(exc)[:200],
            )
    if created:
        _logger.info("dispatch_scheduled_batches: %d run(s) created", len(created))
