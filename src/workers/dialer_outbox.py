"""Thread 3 — native dialer outbox transport.

Drains `dialer_deliveries` rows for outbox-based connectors (e.g. PhoneBurner),
one POST per contact, with durable per-row state so a replay re-sends ONLY the
non-delivered rows. Separate from `deliver_job_webhook` on purpose: it must NOT
touch the shipped generic webhook / job-completion hot path (Codex).

SECURITY (docs/dialer_connectors_spike.md), all enforced here:
- Vendor credentials are RE-READ from the DB inside this task and built into the
  Authorization header just before the POST — never passed as a Celery task arg
  (which would serialize the token into the Redis broker / result backend). The
  only task arg is `job_id`.
- Tenant isolation under the RLS-bypassing system session: the config re-read uses
  the owner-match (ScraperConfig.user_id == Job.user_id) and every Result/outbox
  read filters by user_id.
- The built request URL's host MUST be in the connector's hardcoded ALLOWED_HOSTS,
  AND pass validate_outbound_webhook (HTTPS, no private/metadata IP), before any
  POST — PII + a bearer token can't reach an arbitrary host.
- Vendor responses (which often echo contact PII on error) are NEVER logged or
  stored: we keep only the status code + a narrowly-extracted contact id. Logs
  carry host + status + the outbox row id, never the token/PII/body.

PRIVACY (Phase 6 P4b, design section 6): the outbox stores row ids only, and each
row is re-read and AUTHORIZED against the suppression rules immediately before its
POST. A withheld or under-review row is skipped terminally, never sent. The rules are
loaded once per drain BEFORE any row is touched: if they cannot be loaded the task
raises and retries with every row still pending (fail closed, never send unchecked).
"""
from datetime import UTC, datetime

import requests

from src.api.lead_actionability import actionable_condition
from src.api.middleware.security import validate_outbound_webhook
from src.privacy.authorize import RuleSnapshotError, authorize, load_rule_snapshot
from src.utils.logger import setup_logger
from src.utils.pinned_http import is_blocked_destination, log_host, pinned_session
from src.workers import app

_logger = setup_logger("worker.dialer_outbox")

# Per-task chunk: bound runtime + spread vendor rate-limit load. 500 leads drain
# across ~10 self-re-enqueued invocations.
_CHUNK = 50
_HTTP_TIMEOUT = 15

# Pinned (audit #5, S3-08): resolve once, refuse a blocked address, connect to the
# address checked, so a DNS answer that changes after validate_outbound_webhook
# cannot move the POST (and the contact PII in it) to an internal host. Proxies,
# ambient or explicit, are refused: a proxy would resolve for us.
_SESSION = pinned_session()


def _extract_contact_id(resp: requests.Response) -> str | None:
    """Best-effort: pull ONLY a vendor contact id from the response, never PII/body."""
    try:
        data = resp.json()
    except (ValueError, requests.JSONDecodeError):
        return None
    if not isinstance(data, dict):
        return None
    # Look at a couple of common shapes without ever returning the full body.
    for key in ("id", "contact_id"):
        val = data.get(key)
        if isinstance(val, (str, int)):
            return str(val)[:128]
    inner = data.get("contact")
    if isinstance(inner, dict) and isinstance(inner.get("id"), (str, int)):
        return str(inner["id"])[:128]
    return None


def _claim(db, row) -> bool:
    """Take ``row`` for this drain, durably, BEFORE its POST; False if another has it.

    The row is then detached: nothing but _settle writes it, and only for this attempt.
    """
    from sqlalchemy import func, update

    from src.db.models import DialerDelivery

    attempt = db.execute(
        update(DialerDelivery)
        .where(DialerDelivery.id == row.id, DialerDelivery.status == "pending")
        .values(status="sending", attempts=DialerDelivery.attempts + 1, touched_at=func.now())
        .returning(DialerDelivery.attempts)
        .execution_options(synchronize_session=False)
    ).scalar_one_or_none()
    db.commit()
    db.expunge(row)
    if attempt is None:
        return False
    row.attempts = attempt
    return True


def _settle(db, row) -> None:
    """Store the outcome of the attempt this drain claimed, and only that attempt's."""
    from sqlalchemy import update

    from src.db.models import DialerDelivery

    stored = db.execute(
        update(DialerDelivery)
        .where(DialerDelivery.id == row.id, DialerDelivery.status == "sending",
               DialerDelivery.attempts == row.attempts)
        .values(status=row.status, last_error=row.last_error,
                vendor_response_code=row.vendor_response_code,
                vendor_contact_id=row.vendor_contact_id, delivered_at=row.delivered_at)
        .execution_options(synchronize_session=False)
    ).rowcount
    db.commit()
    if not stored:
        _logger.warning("dialer_outbox row %s: outcome '%s' not stored; the row moved on",
                        str(row.id)[:8], row.status)


def _hidden_reason(db, result_id) -> str:
    """Why an EXISTING row was hidden by the send-time read: the privacy flag, the
    actionability rule, or the tax cap (in that order). Honest reasons only."""
    from sqlalchemy import select

    from src.db.models import Result

    flagged, actionable = db.execute(
        select(Result.privacy_suppressed_at.isnot(None), actionable_condition())
        .where(Result.id == result_id)).one()
    if flagged:
        return "privacy withheld"
    if not actionable:
        return "not actionable (no property or mailing address)"
    return "tax lead past 18-month cap"


@app.task(
    name="src.workers.dialer_outbox.process_dialer_outbox",
    # Only the rule load retries: it raises before any row changes. Exhausted, the
    # rows stay pending for the sweep to re-drive.
    autoretry_for=(RuleSnapshotError,),
    max_retries=8,
    retry_backoff=True,
    retry_backoff_max=600,
    retry_jitter=True,
)
def process_dialer_outbox(job_id: str) -> None:
    """Drain up to _CHUNK pending dialer_deliveries rows for one job, one POST each.

    Re-enqueues itself while pending rows remain. A row that fails to deliver is
    marked 'failed' (not retried in-loop) and is replay-eligible; a delivered row
    is terminal so a replay never re-pushes it.
    """
    from sqlalchemy import select, update

    from src.api.tax_filters import tax_cap_condition
    from src.config.constants import BUSINESS_FEATURES_PLANS, normalize_plan
    from src.db.models import DialerDelivery, Job, Result, ScraperConfig, User
    from src.db.session import system_sync_session
    from src.workers.dialer_connectors import get_connector

    today = datetime.now(UTC).date()

    with system_sync_session() as db:
        job = db.get(Job, job_id)
        if job is None:
            return
        # Owner-match re-read (system session bypasses RLS): the config MUST belong
        # to the same user as the job, or we could push one tenant's leads with
        # another's credentials/config.
        config = db.execute(
            select(ScraperConfig).where(
                ScraperConfig.id == job.scraper_config_id,
                ScraperConfig.user_id == job.user_id,
            )
        ).scalar_one_or_none()
        if config is None:
            return

        deliver = config.deliver or {}
        connector = get_connector(deliver.get("dialer_type"))

        # Asked again here: a replay or a late task can outlive the plan that allowed
        # the push, or the vendor the rows were queued for. They stay pending, unsent.
        plan = db.execute(select(User.plan).where(User.id == job.user_id)).scalar_one_or_none()
        if normalize_plan(plan) not in BUSINESS_FEATURES_PLANS:
            return
        still_pending = (
            DialerDelivery.job_id == job_id,
            DialerDelivery.user_id == job.user_id,
            DialerDelivery.vendor_id == connector.VENDOR_ID,
            DialerDelivery.status == "pending",
        )

        pending = db.execute(
            select(DialerDelivery)
            .where(*still_pending)
            .order_by(DialerDelivery.created_at)
            .limit(_CHUNK)
        ).scalars().all()
        if not pending:
            return

        try:
            snapshot = load_rule_snapshot(db)
        except RuleSnapshotError:
            _logger.error("dialer_outbox job %s: privacy rules unavailable; %d rows left "
                          "pending, retrying", job_id[:8], len(pending))
            raise

        # Config-level failure (e.g. missing/expired credentials): fail this chunk's
        # rows with a clean message — they stay replay-eligible after the user fixes
        # the config. Never surface the underlying value.
        try:
            connector.validate_config(deliver)
        except ValueError as exc:
            db.execute(
                update(DialerDelivery)
                .where(DialerDelivery.id.in_([row.id for row in pending]), *still_pending)
                .values(status="failed", attempts=DialerDelivery.attempts + 1,
                        last_error=f"config invalid: {str(exc)[:180]}")
                .execution_options(synchronize_session=False)
            )
            db.commit()
            _logger.warning(
                "dialer_outbox job %s: config invalid (%s) — %d rows failed",
                job_id[:8], connector.VENDOR_ID, len(pending),
            )
            return

        claimed = 0
        for row in pending:
            if not _claim(db, row):
                continue
            claimed += 1
            # tax_cap_condition is self-scoping: non-tax rows (NULL
            # delinquent_bill_year) pass untouched, so this only ever HIDES a
            # tax-delinquent lead whose oldest unpaid year is past the 18-month
            # cap — it never changes which non-tax lead is selected.
            result = db.execute(
                select(Result).where(
                    Result.id == row.result_id,
                    Result.user_id == job.user_id,
                    tax_cap_condition(today),
                    # Standing rule (lead_actionability): no property AND no
                    # mailing address = not a lead — treated like the tax cap
                    # below (terminal skip, never dialed).
                    actionable_condition(),
                )
            ).scalar_one_or_none()
            if result is None:
                # The row is missing now because the result was deleted, OR the
                # read hides it (privacy flag, not actionable, or a tax lead past
                # the cap; _hidden_reason says which). Either way it's terminal (not
                # a transient error): drop it as 'skipped' so a replay never
                # re-evaluates it. Re-check existence only to record the reason.
                exists = db.execute(
                    select(Result.id).where(
                        Result.id == row.result_id, Result.user_id == job.user_id
                    )
                ).first()
                if exists is not None:
                    row.status = "skipped"
                    row.last_error = _hidden_reason(db, row.result_id)
                    _logger.info("dialer_outbox row %s: %s — skipped",
                                 str(row.id)[:8], row.last_error)
                else:
                    row.status = "failed"
                    row.last_error = "result row missing"
                _settle(db, row)
                continue

            decision = authorize(snapshot, result, record_type=config.record_type,
                                 county=config.county, state=config.state)
            if not decision.deliverable:
                row.status = "skipped"
                row.last_error = f"privacy {decision.outcome}"
                _settle(db, row)
                _logger.info("dialer_outbox row %s: privacy %s — skipped",
                             str(row.id)[:8], decision.outcome)
                continue

            lead = {
                "id": str(result.id),
                "party_name": result.party_name,
                "phone": result.phone,
                "phone_type": result.phone_type,
                "phone_dnc_flag": result.phone_dnc_flag,
                "email": result.email,
                "property_address": result.property_address,
                "mailing_address": result.mailing_address,
            }
            job_meta = {
                "job_id": str(job.id),
                "scraper_config_id": str(config.id),
                "scraper_name": config.name,
                "county": config.county,
                "state": config.state,
                "record_type": config.record_type,
                # Credentials assembled HERE (DB re-read), passed to build_requests
                # only for the in-process POST — never enter a Celery message.
                "phoneburner_access_token": deliver.get("phoneburner_access_token"),
                "phoneburner_owner_id": deliver.get("phoneburner_owner_id"),
            }
            try:
                req = connector.build_requests([lead], job_meta)[0]
            except Exception as exc:  # noqa: BLE001 — one bad row must not stall the chunk
                row.status = "failed"
                row.last_error = f"build error: {str(exc)[:180]}"
                _settle(db, row)
                continue

            _deliver_one(connector, req, row)
            # Claimed before the POST, settled after it, each committed: a worker killed
            # in between leaves the row 'sending', which no drain re-POSTs. The sweep
            # marks it 'unknown' later (redrive_stranded_dialer_rows).
            _settle(db, row)

        # More pending? Continue draining in a fresh task (bounded chunks). Not if this
        # drain claimed nothing: another has the job, and continues it.
        remaining = db.execute(select(DialerDelivery.id).where(*still_pending).limit(1)).first()

    if claimed and remaining is not None:
        process_dialer_outbox.delay(job_id)


def _deliver_one(connector, req: dict, row) -> None:
    """POST a single vendor contact request and stamp the outbox row in place.

    Mutates ``row`` (status/last_error/vendor_response_code/vendor_contact_id/
    delivered_at). Never raises — a per-row failure must not abort the chunk.
    """
    url = req["url"]
    host = log_host(url)

    # Host pin: the destination must be the connector's hardcoded vendor host.
    if host not in connector.ALLOWED_HOSTS:
        row.status = "failed"
        row.last_error = f"host {host} not in connector allowlist"
        _logger.error(
            "dialer_outbox row %s: blocked host %s (vendor=%s)",
            str(row.id)[:8], host, connector.VENDOR_ID,
        )
        return

    # SSRF defense-in-depth: HTTPS + resolves to a public IP, redirects refused.
    try:
        validate_outbound_webhook(url)
    except ValueError as exc:
        row.status = "failed"
        row.last_error = "blocked by SSRF guard"
        _logger.warning(
            "dialer_outbox row %s: SSRF block host %s: %s",
            str(row.id)[:8], host, str(exc)[:120],
        )
        return

    try:
        resp = _SESSION.post(
            url,
            json=req["body"],
            headers=req["headers"],
            timeout=_HTTP_TIMEOUT,
            allow_redirects=False,
        )
    except requests.RequestException as exc:
        if is_blocked_destination(exc):
            # The connect met a blocked address the pre-check did not (rebinding):
            # the same outcome as the pre-check refusing it, and nothing was sent.
            row.status = "failed"
            row.last_error = "blocked by SSRF guard"
            _logger.warning(
                "dialer_outbox row %s: SSRF block at connect, host %s", str(row.id)[:8], host,
            )
            return
        # Network error → replay-eligible. Log the EXCEPTION TYPE only (str(exc)
        # can contain the URL incl. no secret here, but keep it terse + host-only).
        row.status = "failed"
        row.last_error = f"network error: {type(exc).__name__}"
        _logger.warning(
            "dialer_outbox row %s: network error to %s (%s)",
            str(row.id)[:8], host, type(exc).__name__,
        )
        return
    except ValueError as exc:
        # A malformed 3xx Location: requests parses it for resp.next even with
        # allow_redirects=False, and its text can carry the receiver's credential
        # (webhook_delivery has the same clause). Type only; this must not raise.
        row.status = "failed"
        row.last_error = f"invalid response: {type(exc).__name__}"
        _logger.warning(
            "dialer_outbox row %s: unparseable response from %s (%s)",
            str(row.id)[:8], host, type(exc).__name__,
        )
        return

    row.vendor_response_code = resp.status_code
    if 200 <= resp.status_code < 300:
        row.status = "delivered"
        row.delivered_at = datetime.now(UTC)
        row.last_error = None
        row.vendor_contact_id = _extract_contact_id(resp)
        _logger.info(
            "dialer_outbox row %s delivered to %s (%d)",
            str(row.id)[:8], host, resp.status_code,
        )
    else:
        # Redirect or 4xx/5xx → failed, replay-eligible. NEVER store/log the body
        # (vendor error bodies echo submitted contact PII).
        row.status = "failed"
        row.last_error = f"HTTP {resp.status_code}"
        _logger.warning(
            "dialer_outbox row %s: %s returned %d",
            str(row.id)[:8], host, resp.status_code,
        )
