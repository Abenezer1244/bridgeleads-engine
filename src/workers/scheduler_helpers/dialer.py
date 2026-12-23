"""Body logic for the dialer_push_sweep beat task (Phase 5)."""

from datetime import UTC, datetime, timedelta

from src.utils.logger import setup_logger

_logger = setup_logger("worker.scheduler")


def _materialize_dialer_outbox(db, job, config, vendor_id: str, leads: list[dict]) -> None:
    """Idempotently INSERT one pending dialer_deliveries row per lead.

    ON CONFLICT DO NOTHING on UNIQUE(job_id, result_id) so a re-run sweep (or a
    crash-retry) never duplicates a contact. No credentials are stored — only the
    routing keys the outbox transport needs to re-read config + result at send time.
    """
    from uuid import uuid4

    from sqlalchemy.dialects.postgresql import insert as pg_insert

    from src.db.models import DialerDelivery

    if not leads:
        return
    rows = [
        {
            "id": str(uuid4()),
            "job_id": job.id,
            "result_id": ld["id"],
            "user_id": job.user_id,
            "scraper_config_id": config.id,
            "vendor_id": vendor_id,
            "status": "pending",
            "touched_at": datetime.now(UTC),
        }
        for ld in leads
    ]
    db.execute(
        pg_insert(DialerDelivery)
        .values(rows)
        .on_conflict_do_nothing(constraint="uq_dialer_delivery_job_result")
    )


_SUBMITTED_STALE_AFTER = timedelta(hours=12)


def skip_trace_unsettled(now: datetime):
    """EXISTS clause, correlated to Job: this job still has skip trace in flight.

    Base "settled" on the pending QUEUE (the authoritative async-work tracker),
    NOT Result.skip_trace_status: when Tracerfy submission errors, the dispatcher
    marks the pending row 'errored' but leaves Result 'queued', so a Result-based
    check would NEVER settle that job (Codex). queued/submitted = in-flight;
    completed/errored = terminal.

    Settlement nuance (Codex), queued vs submitted differ:
     - 'queued' rows are local dispatcher backlog — the dispatcher WILL process
       them even if it's down/backlogged for a while, so they ALWAYS block
       settlement until they leave the queue. Aging them out would claim the
       job before the phones exist, and it would never push again.
     - 'submitted' rows are in-flight at Tracerfy and CAN get stuck if the
       completed CSV omits them; those age out past the cutoff so a wedged row
       can't block the push forever. Age by the BATCH's bookkeeping time
       (skip_trace_queues.submitted_at): a pending row keeps its CLAIM time
       (1b-1b-i, C1), which on the reconciler's adoption path can be days old,
       and aging an adopted row by it would push the job before the adopted
       batch's phones land. The row's own time is the fallback only for a row
       with no queue id. A row that names a queue with no queue row keeps the
       job unsettled: that batch may be paid and still coming, and a job is
       only ever pushed once. (Not reachable through code, which records the
       queue in the same transaction; only by hand.)
    """
    from sqlalchemy import and_, func, or_, select

    from src.db.models import Job, PendingSkipTraceRow, SkipTraceQueue

    stale_cutoff = now - _SUBMITTED_STALE_AFTER
    queue_submitted_at = (
        select(SkipTraceQueue.submitted_at)
        .where(SkipTraceQueue.tracerfy_queue_id == PendingSkipTraceRow.tracerfy_queue_id)
        .correlate(PendingSkipTraceRow)
        .scalar_subquery()
    )
    queue_row_missing = and_(
        PendingSkipTraceRow.tracerfy_queue_id.isnot(None),
        ~select(SkipTraceQueue.id)
        .where(SkipTraceQueue.tracerfy_queue_id == PendingSkipTraceRow.tracerfy_queue_id)
        .correlate(PendingSkipTraceRow)
        .exists(),
    )
    submitted_age = func.coalesce(
        queue_submitted_at, PendingSkipTraceRow.submitted_at, PendingSkipTraceRow.enqueued_at
    )
    return (
        select(PendingSkipTraceRow.id)
        .where(
            PendingSkipTraceRow.job_id == Job.id,
            or_(
                # 'submitting' = claimed by a dispatcher tick, Tracerfy POST in
                # flight or outcome unknown (crash window) — still unsettled.
                PendingSkipTraceRow.status.in_(("queued", "submitting")),
                and_(
                    PendingSkipTraceRow.status == "submitted",
                    or_(queue_row_missing, submitted_age >= stale_cutoff),
                ),
            ),
        )
        .exists()
    )


def _alert_rows_naming_missing_queues(db) -> None:
    """Page ops when a 'submitted' row names a queue with no queue row.

    skip_trace_unsettled keeps such a job unsettled on purpose (the batch may be
    paid and still coming, and a job is pushed once), which means its dialer
    push never happens. That must not be silent (1b-1b-i diff review). Only a
    hand edit or data loss reaches this state; the repair is to restore or
    insert the skip_trace_queues row for that tracerfy_queue_id, or to settle
    the rows once the batch is reconciled.
    """
    from sqlalchemy import text

    n_rows, n_jobs = db.execute(text(
        "SELECT count(*), count(DISTINCT p.job_id) FROM pending_skip_trace_rows p "
        "WHERE p.status = 'submitted' AND p.tracerfy_queue_id IS NOT NULL "
        "  AND NOT EXISTS (SELECT 1 FROM skip_trace_queues q "
        "                  WHERE q.tracerfy_queue_id = p.tracerfy_queue_id)"
    )).one()
    if not n_rows:
        return
    _logger.error(
        "Dialer: %d submitted skip-trace row(s) across %d job(s) name a Tracerfy queue "
        "with no skip_trace_queues row; those jobs stay unsettled and are not pushed",
        n_rows, n_jobs,
    )
    try:
        from src.workers.ops_alerts import send_ops_alert

        send_ops_alert(
            "dialer", "missing_skip_trace_queue",
            "Dialer pushes blocked: skip-trace rows name a missing queue",
            f"{n_rows} pending_skip_trace_rows in status 'submitted' across {n_jobs} "
            f"job(s) carry a tracerfy_queue_id that has no skip_trace_queues row. "
            f"Those jobs are held unsettled, so their dialer push will not happen "
            f"until the queue row is restored or the rows are reconciled.",
        )
    except Exception as exc:  # noqa: BLE001 — alerting is best-effort
        _logger.warning("missing-queue dialer alert failed: %s", str(exc)[:120])


_PENDING_STALE_AFTER = timedelta(minutes=30)
# Longer than any drain can live (task_time_limit, 60 min): its worker is gone by then.
_SENDING_STALE_AFTER = timedelta(minutes=90)
_REDRIVE_JOBS = 50


def redrive_stranded_dialer_rows() -> None:
    """Recover outbox rows whose drain was lost (a failed publish, a killed worker).

    'pending' too long: drain the job again; a drain still running is harmless, since
    each row is claimed. 'sending' too long: its worker died around the POST and nobody
    knows whether the contact landed: 'unknown', which a replay must ask for by name.
    """
    from sqlalchemy import bindparam, text

    from src.config.constants import BUSINESS_FEATURES_PLANS
    from src.db.session import system_sync_session
    from src.workers.dialer_outbox import process_dialer_outbox

    now = datetime.now(UTC)
    with system_sync_session() as db:
        lost = db.execute(
            text("UPDATE dialer_deliveries SET status = 'unknown', "
                 "last_error = 'worker lost: may already be in the dialer' "
                 "WHERE status = 'sending' AND touched_at < :cutoff"),
            {"cutoff": now - _SENDING_STALE_AFTER},
        ).rowcount
        # The drain's own plan and vendor rules, so a job it would refuse is not sent to
        # it forever. Stamped and committed first: each job at most once per interval.
        job_ids = set(db.execute(
            text("""
                WITH stranded AS (
                    SELECT d.job_id
                      FROM dialer_deliveries d
                      JOIN scraper_configs c ON c.id = d.scraper_config_id
                                            AND c.user_id = d.user_id
                      JOIN users u ON u.id = d.user_id
                     WHERE d.status = 'pending' AND d.touched_at < :cutoff
                       AND c.deliver->>'dialer_type' = d.vendor_id
                       AND lower(trim(u.plan)) IN :plans
                     GROUP BY d.job_id ORDER BY min(d.touched_at) LIMIT :jobs)
                UPDATE dialer_deliveries d SET touched_at = :now FROM stranded s
                 WHERE d.job_id = s.job_id AND d.status = 'pending' AND d.touched_at < :cutoff
                RETURNING d.job_id
            """).bindparams(bindparam("plans", expanding=True)),
            {"cutoff": now - _PENDING_STALE_AFTER, "now": now, "jobs": _REDRIVE_JOBS,
             "plans": sorted(BUSINESS_FEATURES_PLANS)},
        ).scalars())
        db.commit()
    for job_id in job_ids:
        try:
            process_dialer_outbox.delay(str(job_id))
        except Exception as exc:  # noqa: BLE001 — the next interval tries it again
            _logger.warning("Dialer redrive: job %s not queued (%s)", job_id, type(exc).__name__)
    if lost or job_ids:
        _logger.warning("Dialer redrive: %d job(s) with stranded rows re-queued, %d row(s) "
                        "marked unknown", len(job_ids), lost)


def _dialer_push_sweep_impl() -> None:
    """Push dialer-ready leads for done jobs whose skip-trace has SETTLED.

    Deferred from scrape completion on purpose: skip-trace is async — cache-miss
    rows are marked queued/submitted and their phone/DNC are filled in later by
    the Tracerfy webhook, so a push at completion would miss exactly the leads
    we want (Codex). A job is "settled" when no Result of it is still
    queued/submitted. Each job is claimed once via Job.dialer_pushed_at, so even
    a job with zero dialer-ready leads is evaluated only once. Sends through
    deliver_dialer_push (row ids only; privacy check, SSRF re-validate, HMAC,
    retry, non-fatal). No-op when no config has a dialer_webhook_url.
    """
    from sqlalchemy import and_, func, or_, select, update

    from src.api.dialer_filters import dialer_ready_conditions
    from src.api.lead_actionability import actionable_condition
    from src.api.tax_filters import tax_cap_condition
    from src.config.constants import API_TRIGGER, BUSINESS_FEATURES_PLANS
    from src.db.models import Job, Result, ScraperConfig, User
    from src.db.session import system_sync_session
    from src.privacy.authorize import RuleSnapshotError, authorize, load_rule_snapshot
    from src.workers.dialer_connectors import get_connector
    from src.workers.dialer_outbox import process_dialer_outbox
    from src.workers.webhook_delivery import DIALER_PUSH_CAP, deliver_dialer_push

    _BATCH = 50
    # Jobs still waiting on async skip-trace: see skip_trace_unsettled.
    _now = datetime.now(UTC)
    _today = _now.date()  # frozen for the whole sweep so the 18-month tax cap can't drift
    unsettled = skip_trace_unsettled(_now)

    with system_sync_session() as db:
        # Monitoring only: it must never cost the sweep itself, which pushes every
        # other customer's leads (Codex, 1b-1b-i review 2). A failure is logged at
        # WARNING and the session is rolled back so the sweep's own queries run.
        try:
            _alert_rows_naming_missing_queues(db)
        except Exception as exc:  # noqa: BLE001 — a probe must not stop the sweep
            db.rollback()
            _logger.warning("Dialer: missing-queue probe failed: %s", str(exc)[:200])
        # Privacy (Phase 6 P4b): the rules load ONCE, before any job is claimed. If they
        # cannot, no job is claimed this sweep (fail closed; the next sweep retries).
        try:
            snapshot = load_rule_snapshot(db)
        except RuleSnapshotError as exc:
            db.rollback()
            _logger.error("Dialer push sweep: privacy rules unavailable (%s); nothing "
                          "claimed", str(exc)[:160])
            return
        candidates = db.execute(
            select(Job, ScraperConfig)
            # Owner-match in the join (Codex security, defense-in-depth): the DB
            # doesn't enforce job.user_id == config.user_id, and this sweep runs
            # in a system session that bypasses RLS — without this, a malformed
            # job (user A) pointing at user B's config could push A's lead PII to
            # B's dialer_webhook_url. The job-create path already enforces it; this
            # closes the gap if a bad row ever exists.
            .join(
                ScraperConfig,
                (ScraperConfig.id == Job.scraper_config_id)
                & (ScraperConfig.user_id == Job.user_id),
            )
            # Re-check entitlement at push time against the owner's CURRENT plan:
            # the dialer push is a Business+ feature, and a user who configured it
            # then downgraded must NOT keep pushing lead PII (Codex). Gating in SQL
            # also keeps downgraded users' jobs out of the candidate set entirely.
            .join(User, User.id == Job.user_id)
            .where(
                Job.status == "done",
                Job.dialer_pushed_at.is_(None),
                Job.trigger != API_TRIGGER,  # an API run never pushes to a dialer
                # lower(trim(...)), matching constants.normalize_plan: a plan set
                # by hand as "Business" would otherwise drop out of the candidate
                # set and silently stop the customer's dialer pushes.
                func.lower(func.trim(User.plan)).in_(BUSINESS_FEATURES_PLANS),
                # A dialer-push candidate has EITHER a generic webhook URL OR a
                # native vendor dialer_type (e.g. phoneburner, which has no URL —
                # it pushes from the outbox). ->> returns NULL for a missing key.
                or_(
                    and_(
                        ScraperConfig.deliver.op("->>")("dialer_webhook_url").isnot(None),
                        ScraperConfig.deliver.op("->>")("dialer_webhook_url") != "",
                    ),
                    and_(
                        ScraperConfig.deliver.op("->>")("dialer_type").isnot(None),
                        ScraperConfig.deliver.op("->>")("dialer_type").notin_(
                            ("", "generic_webhook")
                        ),
                    ),
                ),
                ~unsettled,
            )
            .limit(_BATCH)
        ).all()

        pushed = 0
        for job, config in candidates:
            deliver = config.deliver or {}
            connector = get_connector(deliver.get("dialer_type"))
            url = deliver.get("dialer_webhook_url")
            # The generic webhook connector needs a destination URL; outbox vendors
            # (e.g. phoneburner) push from the dialer_deliveries outbox and have none.
            if not connector.uses_outbox and not url:
                continue  # defensive: SQL filter should already guarantee this
            # DURABLE CLAIM BEFORE PUBLISH (at-most-once): atomically stamp
            # dialer_pushed_at from NULL and COMMIT before enqueuing. This both
            # serializes concurrent sweeps (only one UPDATE flips NULL->now) and
            # closes the publish-before-commit window — if we enqueued first and
            # then crashed pre-commit, the next sweep would re-push (Codex). A
            # lost push after a successful claim is recoverable via manual export;
            # a duplicate dialer import is not, so claim-first is the safe order.
            claimed = db.execute(
                update(Job)
                .where(Job.id == job.id, Job.dialer_pushed_at.is_(None))
                .values(dialer_pushed_at=datetime.now(UTC))
            ).rowcount
            db.commit()
            if not claimed:
                continue  # another sweep claimed it first
            try:
                # NOT-known-DNC (include_unknown_dnc=True): skip-trace populates
                # phone but leaves phone_dnc_flag NULL (Tracerfy returns no DNC),
                # so a strict `IS FALSE` would match nothing and the feature would
                # push zero leads (Codex). The destination dialer performs the
                # authoritative DNC scrub; this excludes only KNOWN-DNC numbers
                # and is forward-safe if DNC data is added later.
                conds = dialer_ready_conditions(include_unknown_dnc=True)
                # Exclude cross-job duplicates: a recurring scrape re-finds an
                # already-delivered lead and stores it is_duplicate=true; pushing
                # it (with a NEW result id as external_id) would re-import the same
                # contact every run (Codex). Push only fresh leads.
                conds = [*conds, Result.is_duplicate.is_(False)]
                # Hard 18-month cap on tax-delinquent leads (self-scoping: non-tax
                # rows have NULL delinquent_bill_year and pass untouched), applied
                # to BOTH the count and the fetch below so they can never disagree.
                # An out-of-window tax lead is never swept into dialing.
                conds = [*conds, tax_cap_condition(_today)]
                # Standing rule: a row with no property AND no mailing address is
                # not a lead anywhere (lead_actionability) — never pushed either.
                conds = [*conds, actionable_condition()]
                total = db.execute(
                    select(func.count()).select_from(Result).where(
                        Result.job_id == job.id, Result.user_id == job.user_id, *conds
                    )
                ).scalar_one()
                if total > 0:
                    rows = db.execute(
                        select(Result)
                        .where(Result.job_id == job.id, Result.user_id == job.user_id, *conds)
                        .order_by(Result.id)  # deterministic before LIMIT
                        .limit(DIALER_PUSH_CAP)
                    ).scalars().all()
                    # Authorized at selection (and again at send, by the task or the
                    # outbox): a withheld or under-review row is not queued at all.
                    allowed = [row for row in rows if authorize(
                        snapshot, row, record_type=config.record_type,
                        county=config.county, state=config.state).deliverable]
                    total -= len(rows) - len(allowed)
                    rows = allowed
                if total > 0 and rows:
                    # Ids only: both transports re-read the row at send time.
                    leads = [{"id": row.id} for row in rows]
                    # Dispatch via the dialer connector seam (Thread 3).
                    if connector.uses_outbox:
                        # Native bulk-less vendor: materialize one durable outbox row
                        # per lead (idempotent via UNIQUE(job_id,result_id)), then
                        # drain via process_dialer_outbox — durable per-contact state
                        # + replay. Credentials are NOT touched here; the transport
                        # re-reads them from the DB at send time.
                        _materialize_dialer_outbox(db, job, config, connector.VENDOR_ID, leads)
                        db.commit()
                        process_dialer_outbox.delay(str(job.id))
                    else:
                        # Generic webhook: the message carries the selected row ids
                        # only. deliver_dialer_push re-reads the rows, the URL and the
                        # secret and authorizes each row against the privacy rules at
                        # every attempt, then builds the same payload as before
                        # (build_dialer_push_payload, tests/test_dialer_connector_base.py).
                        deliver_dialer_push.delay(
                            str(job.id), result_ids=[str(ld["id"]) for ld in leads],
                            total=total)
                    pushed += 1
                    _logger.info(
                        "Dialer push queued for job %s: %d of %d dialer-ready leads (%s)",
                        job.id, len(leads), total, connector.VENDOR_ID,
                    )
                # Already claimed+committed above. A 0-lead job stays claimed so
                # it isn't re-evaluated every sweep forever.
            except Exception as exc:  # noqa: BLE001 — one bad job must not stall the sweep
                # The enqueue is the LAST step in the try and only raises BEFORE
                # the message is sent, so reaching here means nothing was pushed.
                # Un-claim (dialer_pushed_at back to NULL) so a transient error
                # retries next sweep — without reopening the duplicate-push window
                # (a crash here leaves the claim set, which is the safe direction).
                # Never log the URL (token risk) or lead PII — message only.
                try:
                    db.rollback()
                    db.execute(
                        update(Job)
                        .where(Job.id == job.id)
                        .values(dialer_pushed_at=None)
                    )
                    db.commit()
                except Exception:
                    db.rollback()
                _logger.warning(
                    "Dialer push sweep: job %s failed (will retry next sweep): %s",
                    job.id, str(exc)[:200],
                )

        if pushed:
            _logger.info("Dialer push sweep: enqueued %d job push(es)", pushed)
