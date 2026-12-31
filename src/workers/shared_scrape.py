"""Shared scrapes (docs/loadtest/SHARED-SCRAPE-DESIGN.md, slice B1).

A finished county scrape is kept for the rest of the day; another run that would ask the
county the SAME question loads it instead of visiting the site. Everything after the scrape
(privacy gates, dedup, billing, export) still runs per customer. Off unless
SHARED_SCRAPE_TYPES names the STATE:county:type, and nothing is kept unless the scraper
itself says its result is complete.

PRIVACY. A copy names people. A privacy rule that activates deletes every copy in its own
transaction (migration 186's trigger), under the lock a save holds, so a save that read the
old rules cannot land after it. As a second check a copy records the rules' ``generation``
(it grows only when a rule activates) and one from an older generation is never read.

Nothing here may fail a run: any problem is a miss. Only a Celery time limit escapes.
"""
from __future__ import annotations

import hashlib
import json
import os
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy import text

from src.config import settings
from src.scrapers.base_scraper import ScrapedRecord
from src.scrapers.king_cv_sources.base import raise_if_time_limit
from src.utils.logger import setup_logger

_logger = setup_logger("worker.shared_scrape")

_FORMAT = 1
_MAX_AGE = timedelta(hours=12)
_MAX_BYTES = 20_000_000
_LOCK_KEY = 7_135_000_002
_PACIFIC = ZoneInfo("America/Los_Angeles")
_LOCK_SQL = text("SELECT pg_try_advisory_xact_lock(:k)")
# Sharing is optional work: it may not hold a run, or a database connection, for long.
_LIMITS_SQL = text("SET LOCAL statement_timeout = '5s'")


@dataclass(frozen=True)
class ShareKey:
    key: str
    state: str
    county: str
    record_type: str
    date_from: str
    date_to: str
    midnight: datetime   # the end of the Pacific day the question was asked


def _day(text: str) -> datetime:
    return datetime.strptime(text, "%m/%d/%Y")


def key_for(*, state: str, county: str, record_type: str, doc_types: list | None, date_from: str,
            date_to: str, range_mode: str, scraper_class) -> ShareKey | None:
    """The question this run asks the county, or None when it may not be shared."""
    allowed = {t.strip().lower() for t in settings.SHARED_SCRAPE_TYPES.split(",") if t.strip()}
    commit = os.environ.get("RAILWAY_GIT_COMMIT_SHA", "").strip()
    name = getattr(scraper_class, "__qualname__", None)
    if (f"{state}:{county}:{record_type}".lower() not in allowed or not commit or not name
            # Only a window that comes round again, so a filing posted after the copy was
            # made is picked up by the next run.
            or range_mode not in ("rolling_7", "rolling_30", "rolling_90")
            or _day(date_to) - _day(date_from) > timedelta(days=90)):
        return None
    now = datetime.now(_PACIFIC)
    question = [_FORMAT, commit, f"{scraper_class.__module__}.{name}", state.upper(),
                county.lower(), record_type, doc_types, date_from, date_to, str(now.date())]
    return ShareKey(
        key=hashlib.sha256(json.dumps(question).encode()).hexdigest(),
        state=state.upper(), county=county.lower(), record_type=record_type,
        date_from=date_from, date_to=date_to,
        midnight=datetime.combine(now.date() + timedelta(days=1), datetime.min.time(), _PACIFIC),
    )


def load(share: ShareKey | None) -> list[ScrapedRecord] | None:
    """The saved records for this question, or None."""
    if share is None:
        return None
    from src.db.session import system_sync_session
    from src.privacy.authorize import load_rule_snapshot

    try:
        with system_sync_session() as db:
            db.execute(_LIMITS_SQL)
            row = db.execute(text(
                "SELECT payload, generation FROM shared_scrapes "
                "WHERE key = :k AND expires_at > now()"), {"k": share.key}).first()
            # The rules are read AFTER the copy: one activated in between is seen.
            if row is None or row.generation != load_rule_snapshot(db).generation:
                return None
        records = [ScrapedRecord(**d) for d in json.loads(row.payload)]
    except Exception as exc:  # noqa: BLE001 -- a miss, never a failed run
        raise_if_time_limit(exc)
        _logger.warning("Shared scrape not loaded: %s", type(exc).__name__)
        return None
    _logger.info("Shared scrape hit: %s %s %s, %d records", share.state, share.county,
                 share.record_type, len(records))
    return records


def save(share: ShareKey | None, records: list, *, complete: bool) -> bool:
    """Keep a finished scrape for the day. Returns whether a copy was written."""
    if share is None:
        return False
    try:
        why = _refusal(share, records, complete)
        if why is None:
            why = _write(share, records)
    except Exception as exc:  # noqa: BLE001 -- the run has its records either way
        raise_if_time_limit(exc)
        why = type(exc).__name__
    _logger.info("Shared scrape %s: %s %s %s", "saved" if why is None else f"not saved ({why})",
                 share.state, share.county, share.record_type)
    return why is None


def _refusal(share: ShareKey, records: list, complete: bool) -> str | None:
    if not complete:
        return "not confirmed complete"
    if not records:
        return "empty"
    start, end = _day(share.date_from), _day(share.date_to)
    try:
        in_window = all(start <= _day(r.date_recorded) <= end for r in records)
    except (TypeError, ValueError):
        in_window = False
    return None if in_window else "a record outside the date window"


def _write(share: ShareKey, records: list) -> str | None:
    from src.db.session import system_sync_session
    from src.privacy.authorize import authorize, load_rule_snapshot

    payload = json.dumps([asdict(r) for r in records])
    if len(payload) > _MAX_BYTES:
        return "too large"
    if (any(type(r) is not ScrapedRecord for r in records)
            or [ScrapedRecord(**d) for d in json.loads(payload)] != records):
        return "records do not survive the saved format"
    with system_sync_session() as db:
        db.execute(_LIMITS_SQL)
        rules = load_rule_snapshot(db)
        if rules.by_anchor and not all(
                authorize(rules, r, record_type=share.record_type, county=share.county,
                          state=share.state).deliverable for r in records):
            return "a record is withheld"
        # The lock an activating rule waits for, so held only for the write: were the rules
        # the same when we got it?
        if not db.execute(_LOCK_SQL, {"k": _LOCK_KEY}).scalar():
            return "another save or a privacy rule is in progress"
        if load_rule_snapshot(db).generation != rules.generation:
            return "a privacy rule just activated"
        if db.execute(text(
                "SELECT 1 FROM county_connectors WHERE lower(county) = :c AND upper(state) = :s "
                "AND active AND health_status IN ('degraded', 'down') LIMIT 1"),
                {"c": share.county, "s": share.state}).first():
            return "the county source is unhealthy"
        # Pacific midnight, or 12 hours, whichever is first; past it nothing is written.
        wrote = db.execute(text(
            "INSERT INTO shared_scrapes (key, payload, generation, expires_at) "
            "SELECT :k, :p, :g, e FROM (SELECT least(:m, now() + :age) AS e) x "
            "WHERE e > clock_timestamp() "
            "ON CONFLICT (key) DO UPDATE SET payload = excluded.payload, created_at = now(), "
            "generation = excluded.generation, expires_at = excluded.expires_at "
            "WHERE shared_scrapes.expires_at <= now() "
            "OR shared_scrapes.generation <> excluded.generation"),
            {"k": share.key, "p": payload, "g": rules.generation, "m": share.midnight,
             "age": _MAX_AGE}).rowcount
        db.commit()
    return None if wrote else "already saved, or the day is over"


def purge_stale() -> None:
    """Delete every copy that is expired or older than the newest privacy rule. Runs on the
    privacy erasure tick, switch on or off, and never stops it: an activating rule has
    already deleted the copies itself (migration 186)."""
    from src.db.session import system_sync_session
    from src.privacy.authorize import load_rule_snapshot

    try:
        with system_sync_session() as db:
            db.execute(_LIMITS_SQL)
            db.execute(text("DELETE FROM shared_scrapes WHERE expires_at <= now()"))
            db.commit()  # first, so rules that cannot be read never keep an expired copy
            db.execute(_LIMITS_SQL)
            db.execute(text("DELETE FROM shared_scrapes WHERE generation < :g"),
                       {"g": load_rule_snapshot(db).generation})
            db.commit()
    except Exception as exc:  # noqa: BLE001 -- housekeeping; retried next tick
        raise_if_time_limit(exc)
        _logger.error("Stale shared scrapes not deleted: %s", type(exc).__name__)
