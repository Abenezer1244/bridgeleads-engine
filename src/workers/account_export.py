"""Account data export (P4): build each requested ZIP, email its link, expire it.

Runs every minute as bridgeleads_system, one run at a time (advisory lock), and is the
ONLY builder: the route just inserts a pending account_exports row (migration 115), so
every claim goes through the one conditional UPDATE below. Design + review log:
docs/product/account-deletion-and-export.md §3, tasks/todo-account-deletion.md (P4).

  pending  -> building  claimed with a lease (rotates claim_id; attempts + 1). A crashed
                        build's lease runs out and the row is claimed again.
  building -> ready     ZIP uploaded to exports/{user_id}/account/{id}.zip (inside the
                        P3 purge sweep), then published only while the owner has no
                        deletion request: the users row is read FOR SHARE, which waits
                        for (and blocks) request_account_deletion's FOR NO KEY UPDATE.
                        So an export is downloadable only if it was ready before any
                        deletion request (owner decision A, 2026-10-07).
  building -> failed    deletion requested / too large / third failed attempt; the
                        uploaded object, if any, is deleted first.
  ready                 the 7-day link is emailed to the account's CURRENT address; a
                        failed send is retried on its own and never un-readies it.
  ready -> expired      after 7 days the object is deleted.

The ZIP: profile.json, scrapers.json, batches.json, runs.json and leads/<job id>.csv for
every finished job whose file the user can download today, built by the SAME query and
CSV builder as GET /jobs/{id}/download (CSV-injection sanitised). All reads in one
REPEATABLE READ snapshot, every query filtered by user_id. Member names are ids only.
"""

from __future__ import annotations

import json
import zipfile
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy import Text, select, text, type_coerce

from src.config import settings
from src.utils.logger import setup_logger

_logger = setup_logger("worker.account_export")

# One run at a time. Arbitrary constant, unique in this codebase.
_LOCK_KEY = 7_115_000_001
# Longer than the task's hard time limit (scheduler.py), so a killed build's lease
# always runs out after its worker is gone.
_LEASE = "interval '30 minutes'"
_MAX_ATTEMPTS = 3
_EMAIL_MAX_ATTEMPTS = 5
_BATCH = 50

_README = """BridgeLeads data export

profile.json    your account details
scrapers.json   your scrapers: counties, record types, fields, schedules, delivery
                settings (webhook secrets and access tokens are never included)
batches.json    your batch scrapes
runs.json       every run, with the lead file it produced (lead_file)
webhooks.json   your webhook addresses: host, events and status (never the full address
                or its signing secret)
legal_acceptances.json  each Terms / Privacy version you accepted, how, and when
leads/          one CSV per finished run: the same file its Download button gives you

This file contains personal information about the people in your leads. Keep it safe.
"""


def export_key(user_id: str, export_id: str) -> str:
    """Derived, never stored (migration 115): a row cannot point at another object."""
    return f"exports/{user_id}/account/{export_id}.zip"


class ExportStore:
    """The export objects in R2. Tests pass an in-memory stand-in."""

    def upload(self, local_path: Path, key: str) -> None:
        from src.utils.data_exporter import DataExporter
        DataExporter().upload_to_r2(local_path, key)

    def delete(self, key: str) -> bool:
        from src.utils.data_exporter import DataExporter
        return DataExporter().delete_from_r2(key)

    def stream(self, key: str):
        """The object's bytes, for GET /auth/export/{id}/download."""
        from src.utils.data_exporter import DataExporter
        return DataExporter().stream_from_r2(key)


class _TooLargeError(Exception):
    pass


# ── Building the ZIP ─────────────────────────────────────────────────────────

def _json(obj) -> str:
    return json.dumps(obj, indent=2, ensure_ascii=False, default=str)


def _profile(user) -> dict:
    """An allowlist: never a hash, key, token or Stripe id."""
    return {c: getattr(user, c) for c in (
        "email", "first_name", "last_name", "name", "timezone", "plan",
        "subscription_status", "trial_ends_at", "records_used", "records_limit",
        "referral_code", "notification_prefs", "mfa_enabled", "created_at",
    )}


def _batch(batch) -> dict:
    from src.api.schemas import redact_deliver

    deliver = batch.deliver if isinstance(batch.deliver, dict) else {}
    return {
        "id": batch.id, "name": batch.name, "state": batch.state, "status": batch.status,
        "delivery_mode": batch.delivery_mode, "fields": batch.fields,
        "enrichment": batch.enrichment, "schedule": batch.schedule,
        "deliver": redact_deliver(deliver),
        "created_at": batch.created_at,
    }


def _build_zip(user_id: str, zip_path: Path) -> None:
    """Write the account's ZIP to zip_path. Raises _TooLargeError over the row cap."""
    from src.api.results_category import download_rows_select
    from src.api.schemas import ScraperConfigResponse
    from src.api.webhook_endpoints import url_origin
    from src.db.models import (
        BatchRun,
        Job,
        LegalAcceptance,
        ScraperBatch,
        ScraperConfig,
        User,
        WebhookEndpoint,
    )
    from src.db.session import rls_sync_session
    from src.utils.data_exporter import DataExporter
    from src.utils.lead_export import config_export_options

    exporter = DataExporter()
    today = datetime.now(UTC).date()
    with rls_sync_session(user_id) as db, zipfile.ZipFile(
            zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        db.commit()  # ends the GUC transaction; the next one is the snapshot
        db.connection(execution_options={
            "isolation_level": "REPEATABLE READ", "postgresql_readonly": True})
        user = db.get(User, user_id)
        configs = db.scalars(select(ScraperConfig).where(ScraperConfig.user_id == user_id)
                             .order_by(ScraperConfig.created_at)).all()
        batches = db.scalars(select(ScraperBatch).where(ScraperBatch.user_id == user_id)
                             .order_by(ScraperBatch.created_at)).all()
        jobs = db.scalars(select(Job).where(Job.user_id == user_id)
                          .order_by(Job.created_at)).all()
        batch_runs = db.scalars(select(BatchRun).where(BatchRun.user_id == user_id)
                                .order_by(BatchRun.created_at)).all()
        by_id = {c.id: c for c in configs}

        zf.writestr("README.txt", _README)
        zf.writestr("profile.json", _json(_profile(user)))
        zf.writestr("scrapers.json", _json(
            [ScraperConfigResponse.model_validate(c).model_dump(mode="json") for c in configs]))
        zf.writestr("batches.json", _json([_batch(b) for b in batches]))
        zf.writestr("webhooks.json", _json([
            {"id": w.id, "url_origin": url_origin(w.url), "event_types": w.event_types,
             "enabled": w.enabled, "disabled_reason": w.disabled_reason,
             "verified_at": w.verified_at, "created_at": w.created_at}
            for w in db.execute(select(
                WebhookEndpoint.id, type_coerce(WebhookEndpoint.url, Text).label("url"),
                WebhookEndpoint.event_types, WebhookEndpoint.enabled, WebhookEndpoint.disabled_reason,
                WebhookEndpoint.verified_at, WebhookEndpoint.created_at).where(WebhookEndpoint.user_id == user_id)
                .order_by(WebhookEndpoint.created_at))]))
        acceptances = db.scalars(select(LegalAcceptance)
                                 .where(LegalAcceptance.user_id == user_id)
                                 .order_by(LegalAcceptance.accepted_at)).all()
        zf.writestr("legal_acceptances.json", _json([
            {"document": a.document, "version": a.version, "flow": a.flow,
             "accepted_at": a.accepted_at} for a in acceptances]))

        runs, total = [], 0
        for job in jobs:
            cfg = by_id.get(job.scraper_config_id)
            lead_file = None
            # The rule GET /jobs/{id}/download applies: a finished run with a file.
            if job.status == "done" and job.export_key:
                # Never load more than the cap allows (one row over proves "too large").
                remaining = settings.ACCOUNT_EXPORT_MAX_ROWS - total
                rows = db.scalars(
                    download_rows_select(job.id, user_id, today).limit(remaining + 1)).all()
                total += len(rows)
                if total > settings.ACCOUNT_EXPORT_MAX_ROWS:
                    raise _TooLargeError
                if rows:
                    path = exporter.export(rows, filename=f"acct_{job.id[:8]}", fmt="csv",
                                           **config_export_options(cfg))
                    try:
                        lead_file = f"leads/{job.id}.csv"
                        zf.write(path, lead_file)
                    finally:
                        path.unlink(missing_ok=True)
                    # Memory holds one job's rows at a time, and the size is checked as
                    # the ZIP grows, not once it is complete.
                    for r in rows:
                        db.expunge(r)
                    if zf.fp.tell() > settings.ACCOUNT_EXPORT_MAX_BYTES:
                        raise _TooLargeError
            runs.append({
                "id": job.id, "scraper_config_id": job.scraper_config_id,
                "scraper_name": cfg.name if cfg else None,
                "county": cfg.county if cfg else None,
                "record_type": cfg.record_type if cfg else None,
                "status": job.status, "trigger": job.trigger,
                "record_count": job.record_count, "billed_count": job.billed_count,
                "date_from": job.date_from, "date_to": job.date_to,
                "created_at": job.created_at, "started_at": job.started_at,
                "finished_at": job.finished_at, "lead_file": lead_file,
            })
        zf.writestr("runs.json", _json({
            "runs": runs,
            "batch_runs": [{
                "id": r.id, "batch_id": r.batch_id, "status": r.status,
                "child_job_ids": r.child_job_ids, "created_at": r.created_at,
                "completed_at": r.completed_at,
            } for r in batch_runs],
        }))
        db.rollback()


# ── The state machine ────────────────────────────────────────────────────────

def _claim(db):
    row = db.execute(text(f"""
        UPDATE account_exports e
           SET status = 'building', claim_id = gen_random_uuid(),
               claimed_until = now() + {_LEASE}, attempts = e.attempts + 1,
               next_attempt_at = NULL
         WHERE e.id = (
               SELECT id FROM account_exports
                WHERE (status = 'pending' OR (status = 'building' AND claimed_until < now()))
                  AND attempts < {_MAX_ATTEMPTS}
                  AND (next_attempt_at IS NULL OR next_attempt_at <= now())
                ORDER BY requested_at
                LIMIT 1 FOR UPDATE SKIP LOCKED)
     RETURNING e.id, e.user_id, e.claim_id, e.attempts
    """)).one_or_none()  # noqa: S608 - _LEASE and _MAX_ATTEMPTS are fixed literals
    db.commit()
    return row


_HOLDS_CLAIM = ("id = :id AND claim_id = :claim AND status = 'building' "
                "AND claimed_until > now()")


def _fail(db, row, store: ExportStore, code: str) -> None:
    """Give up on this export (the row stays as the request log). Only while this run
    still holds the claim. The row is parked as a spent build (no attempts left, lease
    over) and _give_up_exhausted deletes its object before marking it failed, so a
    failed delete or a crash in between is retried next run, never orphaned."""
    db.execute(text(
        f"UPDATE account_exports SET attempts = GREATEST(attempts, {_MAX_ATTEMPTS}), "  # noqa: S608
        "claimed_until = now() - interval '1 second', last_error = :e "
        f"WHERE {_HOLDS_CLAIM}"), {"id": row.id, "claim": row.claim_id, "e": code})
    db.commit()
    _give_up_exhausted(db, store)


def _retry_later(db, row, store: ExportStore, code: str) -> None:
    if row.attempts >= _MAX_ATTEMPTS:
        _fail(db, row, store, code)
        return
    db.execute(text(
        "UPDATE account_exports SET status = 'pending', claim_id = NULL, "  # noqa: S608
        "claimed_until = NULL, last_error = :e, "
        "next_attempt_at = now() + make_interval(mins => 5 * attempts) "
        f"WHERE {_HOLDS_CLAIM}"), {"id": row.id, "claim": row.claim_id, "e": code})
    db.commit()


def _give_up_exhausted(db, store: ExportStore) -> int:
    """A spent build (no attempts left, lease over: a worker that died on its last try,
    or one _fail parked): never claimed again. Its object is deleted FIRST, then the row
    is marked failed; a failed delete leaves the row for the next run to retry."""
    spent = ("status = 'building' AND claimed_until < now() AND attempts >= :max")
    rows = db.execute(text(f"SELECT id, user_id FROM account_exports WHERE {spent}"),  # noqa: S608
                      {"max": _MAX_ATTEMPTS}).all()
    db.rollback()
    failed = 0
    for row in rows:
        if not store.delete(export_key(row.user_id, row.id)):
            _logger.error("account export %s: could not delete its object; retrying", row.id)
            continue
        failed += db.execute(text(
            "UPDATE account_exports SET status = 'failed', claim_id = NULL, "  # noqa: S608
            "claimed_until = NULL, last_error = COALESCE(last_error, 'build_failed') "
            f"WHERE id = :id AND {spent}"), {"id": row.id, "max": _MAX_ATTEMPTS}).rowcount
        db.commit()
    return failed


def _sweep_local_files() -> None:
    """Remove ZIPs and lead CSVs a killed build left on this container's disk. Runs
    under the advisory lock, so no build of ours is writing them."""
    from src.utils.data_exporter import DataExporter

    export_dir = DataExporter().export_dir
    for pattern in ("account_export_*.zip", "acct_*.csv"):
        for path in export_dir.glob(pattern):
            path.unlink(missing_ok=True)


def _owner_state(db, user_id: str, lock: bool = False):
    sql = "SELECT deletion_state, is_active FROM users WHERE id = :u"
    return db.execute(text(sql + (" FOR SHARE" if lock else "")), {"u": user_id}).one()


def _build_one(db, row, store: ExportStore) -> str:
    owner = _owner_state(db, row.user_id)
    db.rollback()
    if owner.deletion_state is not None or not owner.is_active:
        _fail(db, row, store, "deletion_requested")
        return "failed"
    from src.utils.data_exporter import DataExporter

    zip_path = DataExporter().export_dir / f"account_export_{row.id}.zip"
    key = export_key(row.user_id, row.id)
    try:
        try:
            _build_zip(row.user_id, zip_path)
        except _TooLargeError:
            _fail(db, row, store, "too_large")
            return "failed"
        except Exception:  # noqa: BLE001 - logged with the id only; retried with backoff
            _logger.exception("account export %s: build failed", row.id)
            _retry_later(db, row, store, "build_failed")
            return "retry"
        size = zip_path.stat().st_size
        if size > settings.ACCOUNT_EXPORT_MAX_BYTES:
            _fail(db, row, store, "too_large")
            return "failed"
        try:
            store.upload(zip_path, key)
        except Exception:  # noqa: BLE001 - logged with the id only; retried with backoff
            _logger.exception("account export %s: upload failed", row.id)
            _retry_later(db, row, store, "upload_failed")
            return "retry"
    finally:
        zip_path.unlink(missing_ok=True)

    # Publish, ordered against a deletion request on the users row.
    owner = _owner_state(db, row.user_id, lock=True)
    if owner.deletion_state is not None or not owner.is_active:
        db.rollback()
        _fail(db, row, store, "deletion_requested")
        return "failed"
    published = db.execute(text(
        "UPDATE account_exports SET status = 'ready', size_bytes = :s, ready_at = now(), "  # noqa: S608
        "expires_at = now() + interval '7 days', claim_id = NULL, claimed_until = NULL, "
        f"last_error = NULL, next_attempt_at = NULL WHERE {_HOLDS_CLAIM}"),
        {"id": row.id, "claim": row.claim_id, "s": size}).rowcount
    db.commit()
    if not published:
        # The lease ran out and another run owns the row now; it rebuilds the same key.
        _logger.warning("account export %s: lost its claim before publishing", row.id)
        return "lost"
    return "ready"


def _export_ready_notice(link: str, expires_at: datetime) -> tuple:
    """(subject, preheader, lines, cta) of the "your export is ready" email."""
    when = expires_at.astimezone(UTC).strftime("%B %d, %Y")
    return (
        "Your BridgeLeads data export is ready",
        f"Download it before {when}.",
        ["The data export you asked for is ready. It is one ZIP file with your profile, "
         "scrapers, schedules, run history and every lead file you can download today.",
         f"The link works until {when}. You can also download it from Settings > Account.",
         "The file contains personal information about the people in your leads. "
         "Keep it somewhere safe."],
        ("Download your data", link),
    )


def _send_export_ready(to: str, link: str, expires_at: datetime) -> None:
    """Raises on failure: the caller backs off and retries."""
    from src.workers.account_emails import _send

    subject, preheader, lines, cta = _export_ready_notice(link, expires_at)
    _send(to, subject, preheader, lines, cta=cta)


def export_link(db, export_id, *, unsent_only: bool = True) -> tuple[str, str] | None:
    """(owner's current address, download link) for one ready export, or None.

    Read-only: one read just before minting checks the owner is still active and not
    being deleted and the export still ready and not near expiry (and, for the send
    loop, still unsent). The link carries the owner's generation from that same read,
    so a deletion requested after it bumps the generation and the link dies even if
    the account is later restored (Codex). Also the operator canary's entry point
    (unsent_only=False): it sends nothing and marks nothing."""
    from sqlalchemy import DateTime, column, table

    from src.api.download_tokens import mint_account_export_token
    from src.db.models import User

    e = table("account_exports", column("id"), column("user_id"), column("status"),
              column("email_sent_at"), column("expires_at", DateTime(timezone=True)))
    conds = [e.c.id == str(export_id), e.c.status == "ready",
             e.c.expires_at > text("now() + interval '1 hour'"),
             User.is_active, User.deletion_state.is_(None)]
    if unsent_only:
        conds.append(e.c.email_sent_at.is_(None))
    row = db.execute(
        select(User, e.c.expires_at).join(e, e.c.user_id == User.id).where(*conds)
        .execution_options(populate_existing=True)
    ).first()
    if row is None:
        db.rollback()
        return None
    owner, expires_at = row
    # ORM: the decrypted, CURRENT address.
    email, cg, user_id = owner.email, owner.credential_generation, str(owner.id)
    db.rollback()
    ttl = int((expires_at - datetime.now(UTC)).total_seconds())
    token = mint_account_export_token(user_id, str(export_id), ttl_seconds=ttl, cg=cg)
    return email, f"{settings.API_BASE_URL.rstrip('/')}/auth/export/{export_id}/download?token={token}"


def _send_links(db, send) -> int:
    if not settings.RESEND_API_KEY or not settings.API_BASE_URL:
        # A config error, not a delivery failure: leave the emails owed.
        _logger.error("RESEND_API_KEY or API_BASE_URL unset: export emails left pending")
        return 0
    from src.workers.delivery import _email_error_summary

    rows = db.execute(text("""
        SELECT e.id, e.user_id, e.expires_at FROM account_exports e
          JOIN users u ON u.id = e.user_id
         WHERE e.status = 'ready' AND e.email_sent_at IS NULL
           AND e.email_attempts < :max AND e.expires_at > now() + interval '1 hour'
           AND u.deletion_state IS NULL AND u.is_active
           AND (e.next_attempt_at IS NULL OR e.next_attempt_at <= now())
         ORDER BY e.ready_at LIMIT :n
    """), {"max": _EMAIL_MAX_ATTEMPTS, "n": _BATCH}).all()
    sent = 0
    for row in rows:
        found = export_link(db, row.id)  # re-checked in one read just before minting
        if found is None:
            continue
        email, link = found
        try:
            send(email, link, row.expires_at)
        except Exception as exc:  # noqa: BLE001 - recorded and retried with backoff
            _logger.warning("account export %s: email failed: %s", row.id,
                            _email_error_summary(exc))
            db.execute(text(
                "UPDATE account_exports SET email_attempts = email_attempts + 1, "
                "next_attempt_at = now() + make_interval(mins => 5 * (email_attempts + 1)) "
                "WHERE id = :id AND status = 'ready'"), {"id": row.id})
            db.commit()
            continue
        db.execute(text("UPDATE account_exports SET email_sent_at = now(), "
                        "next_attempt_at = NULL WHERE id = :id AND email_sent_at IS NULL"),
                   {"id": row.id})
        db.commit()
        sent += 1
    return sent


def _expire(db, store: ExportStore) -> int:
    """Delete objects whose 7 days are up (the download route refuses them already)."""
    rows = db.execute(text(
        "SELECT id, user_id FROM account_exports WHERE status = 'ready' "
        "AND expires_at <= now() ORDER BY expires_at LIMIT :n"), {"n": _BATCH}).all()
    db.rollback()
    expired = 0
    for row in rows:
        if not store.delete(export_key(row.user_id, row.id)):
            continue  # kept 'ready' (and refused by the route): retried next run
        db.execute(text("UPDATE account_exports SET status = 'expired' "
                        "WHERE id = :id AND status = 'ready'"), {"id": row.id})
        db.commit()
        expired += 1
    return expired


def _build_account_exports_impl(*, store: ExportStore | None = None, send=None) -> dict:
    from src.db.session import system_sync_session

    store = store or ExportStore()
    with system_sync_session() as lock_db:
        if not lock_db.execute(text("SELECT pg_try_advisory_lock(:k)"),
                               {"k": _LOCK_KEY}).scalar():
            _logger.info("account export beat: another run holds the lock")
            return {"skipped": True}
        try:
            with system_sync_session() as db:
                # ponytail: one build per tick (every minute); queue several per tick if
                # exports ever back up.
                _sweep_local_files()
                gave_up = _give_up_exhausted(db, store)
                row = _claim(db)
                built = _build_one(db, row, store) if row else None
                return {
                    "built": built, "gave_up": gave_up,
                    "emails": _send_links(db, send or _send_export_ready),
                    "expired": _expire(db, store),
                }
        finally:
            lock_db.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": _LOCK_KEY})
            lock_db.commit()
