"""Snohomish owner of record, from the Assessor Roll's Owner rows. Shadow evidence only.

A separate index from the mailing one in ``snohomish_assessor_roll`` on purpose (Codex
2026-11-28): its own private directory, file, manifest, backoff, lock and canary, so
nothing that happens here can take Snohomish mailing out of service, on deploy or ever.

PRIVACY. The index never stores a name. Each Owner entry is parsed into people/entities
(src/utils/owner_name_match.py) and every token is replaced by a keyed HMAC, so the file
holds only the equality structure the matcher needs. The key derives from SECRET_KEY and
its fingerprint is stored in the index: a rotated key makes the index unusable (owner
lookups answer source_unavailable until it is rebuilt), never silently mismatched.
The raw county archive does contain names while it is being read, so it is downloaded
into a private 0700 directory as a file created 0600, deleted as soon as the build ends,
and any staging file a killed worker left behind is swept on the next lookup. (Those
are POSIX modes: production runs on Linux. On a Windows dev machine the directory
inherits the user profile's ACL.) The index
file is created 0600 before anything is written to it; superseded revisions are deleted.

LICENSING. The archive's terms cite RCW 42.56.070(8) (no commercial use of lists of
individuals). The taxpayer mailing block was accepted 2026-09-19; extending use to the
Owner check was approved by the owner 2026-11-28 ("do all that left", O3).
"""
from __future__ import annotations

import contextlib
import csv
import hashlib
import hmac
import io
import json
import os
import sqlite3
import time
import uuid
import zipfile
from dataclasses import dataclass
from pathlib import Path

from src.config import settings
from src.scrapers.enrichment import snohomish_assessor_roll as roll
from src.utils.celery_limits import reraise_time_limit
from src.utils.logger import setup_logger
from src.utils.owner_name_match import Party, parse_parties
from src.utils.safe_http import safe_download_to_file

_logger = setup_logger("enrichment.snohomish_owner_roll")

FOUND = roll.FOUND
ABSENT_IN_SNAPSHOT = roll.ABSENT_IN_SNAPSHOT
SOURCE_UNAVAILABLE = roll.SOURCE_UNAVAILABLE

_MANIFEST = "owners.snapshot.json"
_LOCK = "build.lock"
_OWNER = "Owner"
# Owner parcels that are also taxpayer parcels, over all taxpayer parcels. Measured
# 2026-11-28: every taxpayer parcel has an Owner row. Counting the overlap (not all Owner
# keys) means unrelated Owner keys cannot mask missing coverage (Codex).
_MIN_OWNER_COVERAGE = 0.95
_MIN_TAXPAYER_PARCELS = 250_000
_REFRESH_AFTER_S = 24 * 3600
# With NOTHING published, retry sooner: checked_at is written before the download, so a
# build cut short (worker shutdown mid-download) must not leave the cache cold a day.
_COLD_RETRY_AFTER_S = 15 * 60
# A staging file older than this belongs to a worker that died mid-build.
_STALE_AFTER_S = 30 * 60


def _cache_dir() -> Path:
    """Private to this process's user: the raw archive passes through here."""
    path = roll._CACHE_DIR / "owners"
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    with contextlib.suppress(OSError):
        os.chmod(path, 0o700)
    return path


def _key() -> bytes:
    return hmac.new(settings.SECRET_KEY.encode(), b"snohomish-owner-index-v1",
                    hashlib.sha256).digest()


def key_fingerprint() -> str:
    return hashlib.sha256(_key()).hexdigest()[:16]


def hasher():
    """The token hash both sides of a comparison must use (index build and lookup)."""
    key = _key()
    return lambda token: hmac.new(key, token.encode(), hashlib.sha256).hexdigest()[:20]


def _index_path(revision: str) -> Path:
    return _cache_dir() / f"owners.{revision}.sqlite"


def _private_file(path: Path) -> None:
    """Create ``path`` empty with 0600 before anything sensitive is written to it."""
    fd = os.open(str(path), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)


def _meta() -> dict:
    try:
        return json.loads((_cache_dir() / _MANIFEST).read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        reraise_time_limit(exc)   # a Celery time limit is never "no source"
        return {}


def _write_meta(meta: dict) -> bool:
    """Publish the manifest atomically; True only when it was actually published."""
    tmp = _cache_dir() / f"owners.snapshot.{os.getpid()}.{uuid.uuid4().hex}.part"
    try:
        tmp.write_text(json.dumps(meta), encoding="utf-8")
        os.replace(tmp, _cache_dir() / _MANIFEST)
        return True
    except Exception as exc:  # noqa: BLE001
        _logger.warning("Snohomish owners: manifest write failed: %s", type(exc).__name__)
        tmp.unlink(missing_ok=True)
        return False


def _sweep_stale_staging() -> None:
    """Delete staging files a killed worker left behind (they may hold the raw archive)."""
    cutoff = time.time() - _STALE_AFTER_S
    for p in _cache_dir().glob("*.part"):
        with contextlib.suppress(OSError):
            if p.stat().st_mtime < cutoff:
                p.unlink()


@contextlib.contextmanager
def _build_lock():
    """One builder per cache at a time. Yields False when another process holds it.

    An OS lock on a lock file that is never deleted: the kernel releases it when the
    holder exits or dies, so there is no stale lock to break and no window in which two
    workers can both believe they broke it (Codex). fcntl on Linux (production),
    msvcrt on Windows (local runs)."""
    path = _cache_dir() / _LOCK
    fd = os.open(str(path), os.O_CREAT | os.O_RDWR, 0o600)
    acquired = False
    try:
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            acquired = True
        except OSError:
            acquired = False
        yield acquired
    finally:
        if acquired:
            with contextlib.suppress(OSError):
                if os.name == "nt":
                    import msvcrt

                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _iter_rows(zip_path: Path):
    """(role, parcel key, PartyName) for Taxpayer and Owner rows, bounded like the
    mailing build (one member, header pinned, size and row caps)."""
    with zipfile.ZipFile(zip_path) as zf:
        names = [n for n in zf.namelist() if n.rsplit("/", 1)[-1] == roll._MEMBER]
        if len(names) != 1:
            raise RuntimeError(f"expected exactly one {roll._MEMBER}")
        if zf.getinfo(names[0]).file_size > roll._MAX_MEMBER_BYTES:
            raise RuntimeError(f"{roll._MEMBER} over the size cap")
        with zf.open(names[0]) as raw:
            reader = csv.reader(io.TextIOWrapper(raw, encoding="utf-8-sig", errors="replace"))
            if next(reader, None) != roll._EXPECTED_HEADER:
                raise RuntimeError(f"{roll._MEMBER} header changed")
            for n, values in enumerate(reader):
                if n > roll._MAX_ROWS:
                    raise RuntimeError("row cap exceeded")
                if len(values) != len(roll._EXPECTED_HEADER):
                    continue
                role = values[3].strip()
                if role in (roll._TAXPAYER, _OWNER):
                    yield role, roll.normalize_parcel_key(values[2]), values[4]


def build_index(zip_path: Path, revision: str) -> dict:
    """Build and atomically publish the hashed owner index for ``revision``.

    The manifest is published BEFORE superseded revisions are deleted, so no reader can
    follow the manifest to a file that is already gone."""
    h = hasher()
    taxpayer_keys: set[str] = set()
    parties: dict[str, set[str]] = {}
    for role, key, name in _iter_rows(zip_path):
        if not key:
            continue
        if role == roll._TAXPAYER:
            taxpayer_keys.add(key)
            continue
        for party in parse_parties(name, surname_first=True, hasher=h):
            parties.setdefault(key, set()).add(json.dumps(party.to_json()))
    if len(taxpayer_keys) < _MIN_TAXPAYER_PARCELS:
        raise RuntimeError(f"only {len(taxpayer_keys)} taxpayer parcels")
    covered = len(taxpayer_keys & parties.keys()) / len(taxpayer_keys)
    if covered < _MIN_OWNER_COVERAGE:
        raise RuntimeError(f"owner coverage {covered:.4f} below {_MIN_OWNER_COVERAGE}")

    dest = _index_path(revision)
    tmp = dest.with_suffix(f".{os.getpid()}.{uuid.uuid4().hex}.part")
    try:
        _private_file(tmp)
        con = sqlite3.connect(str(tmp))
        try:
            con.execute("CREATE TABLE party (k TEXT NOT NULL, p TEXT NOT NULL)")
            con.execute("CREATE TABLE info (key_fp TEXT NOT NULL, revision TEXT NOT NULL)")
            con.execute("INSERT INTO info VALUES (?, ?)", (key_fingerprint(), revision))
            con.executemany("INSERT INTO party (k, p) VALUES (?, ?)",
                            ((k, p) for k, ps in parties.items() for p in sorted(ps)))
            con.execute("CREATE INDEX party_k ON party (k)")
            con.commit()
        finally:
            con.close()
        os.replace(tmp, dest)   # atomic publish
    finally:
        tmp.unlink(missing_ok=True)
    stats = {"revision": revision, "key_fp": key_fingerprint(), "owner_parcels": len(parties),
             "coverage": round(covered, 4), "built_at": time.time()}
    if _write_meta({**stats, "checked_at": time.time()}):
        # Only once the manifest names the new file: a failed publish keeps the old one.
        for old in _cache_dir().glob("owners.*.sqlite"):
            if old != dest:
                old.unlink(missing_ok=True)   # superseded revisions are not kept
    _logger.info("Snohomish owners: indexed revision %s, %d parcels, coverage %.4f",
                 revision, len(parties), covered)
    return stats


def _current(meta: dict) -> Path | None:
    rev = meta.get("revision")
    if not rev or roll._source_is_too_old(str(rev)):
        return None
    path = _index_path(str(rev))
    return path if path.exists() else None


def _backing_off(meta: dict, prior: Path | None) -> bool:
    wait = _REFRESH_AFTER_S if prior is not None else _COLD_RETRY_AFTER_S
    return time.time() - float(meta.get("checked_at") or 0) < wait


def _ensure_index() -> Path | None:
    """The owner index for a current revision, or None. Mirrors the mailing index's
    backoff, so an outage never means a download per batch. The key fingerprint is
    checked by the lookup, on the connection that answers."""
    with _build_lock() as owned:
        if owned:   # only under the lock, so a slow live builder's staging is never swept
            _sweep_stale_staging()   # every call: a dead builder's raw archive must not wait a day
    meta = _meta()
    prior = _current(meta)
    if _backing_off(meta, prior):
        return prior
    with _build_lock() as owned:
        if not owned:
            return prior   # another worker is refreshing; serve what is published
        meta = _meta()     # recheck under the lock: it may have just finished
        prior = _current(meta)
        if _backing_off(meta, prior):
            return prior
        revision = roll._remote_revision()
        _write_meta({**meta, "checked_at": time.time()})
        if revision is None:
            return prior
        if roll._source_is_too_old(revision):
            return None
        if prior is not None and str(meta.get("revision")) == revision \
                and meta.get("key_fp") == key_fingerprint():
            return prior
        zip_tmp = _cache_dir() / f"owners.{os.getpid()}.{uuid.uuid4().hex}.zip.part"
        try:
            _private_file(zip_tmp)
            safe_download_to_file(roll._ITEM_DATA_URL, str(zip_tmp),
                                  max_bytes=settings.MAX_DOWNLOAD_BYTES,
                                  require_allowlisted=False, timeout=180)
            build_index(zip_tmp, revision)
            return _index_path(revision)
        except Exception as exc:  # noqa: BLE001 -- keep the last good index
            _logger.warning("Snohomish owners: refresh failed (%s); keeping prior index",
                            type(exc).__name__)
            return prior
        finally:
            zip_tmp.unlink(missing_ok=True)


@dataclass(frozen=True)
class OwnerAnswer:
    outcome: str
    parties: tuple[Party, ...] = ()
    revision: str | None = None


def _lookup(index: Path, parcel_ids: list[str],
            deadline: float | None = None) -> dict[str, OwnerAnswer] | None:
    """The whole read against one index file, or None if any part of it failed.

    The key fingerprint and revision are read on the connection that answers, so an
    answer can never mix a file built under another key or revision. Past ``deadline``
    (time.monotonic) every parcel answers source_unavailable: a partial read is never
    returned as if it were complete."""
    def _over() -> bool:
        return deadline is not None and time.monotonic() > deadline

    def _unavailable() -> dict[str, OwnerAnswer]:
        _logger.warning("Snohomish owners: lookup over its time budget; answering "
                        "source_unavailable for %d parcels", len(parcel_ids))
        return {pid: OwnerAnswer(SOURCE_UNAVAILABLE) for pid in parcel_ids}

    try:
        # A budgeted reader never waits on a locked file (SQLite's default is 5 s).
        con = sqlite3.connect(f"file:{index}?mode=ro", uri=True,
                              timeout=0 if deadline is not None else 5.0)
    except Exception as exc:  # noqa: BLE001
        reraise_time_limit(exc)   # a Celery time limit is never "no source"
        return None
    try:
        info = con.execute("SELECT key_fp, revision FROM info").fetchone()
        if not info or info[0] != key_fingerprint():
            return {pid: OwnerAnswer(SOURCE_UNAVAILABLE) for pid in parcel_ids}
        revision = info[1]
        out: dict[str, OwnerAnswer] = {}
        by_key: dict[str, list[str]] = {}
        for pid in parcel_ids:
            key = roll.normalize_parcel_key(pid)
            if key is None:
                out[pid] = OwnerAnswer(ABSENT_IN_SNAPSHOT, revision=revision)
            else:
                by_key.setdefault(key, []).append(pid)
        found: dict[str, list[Party]] = {}
        keys = list(by_key)
        for i in range(0, len(keys), 400):
            if _over():
                return _unavailable()
            chunk = keys[i:i + 400]
            q = ",".join("?" * len(chunk))
            for k, p in con.execute(
                f"SELECT k, p FROM party WHERE k IN ({q})", chunk  # noqa: S608 -- placeholders only
            ):
                found.setdefault(k, []).append(Party.from_json(json.loads(p)))
    except Exception as exc:  # noqa: BLE001 -- pruned or unreadable mid-read: "no source", never "no owner"
        reraise_time_limit(exc)   # a Celery time limit is never "no source"
        return None
    finally:
        con.close()
    if _over():   # the last batch may have finished late: nothing late is ever returned
        return _unavailable()
    for key, callers in by_key.items():
        hit = found.get(key)
        answer = (OwnerAnswer(FOUND, parties=tuple(hit), revision=revision) if hit
                  else OwnerAnswer(ABSENT_IN_SNAPSHOT, revision=revision))
        for pid in callers:
            out[pid] = answer
    return out


def resolve_owners(parcel_ids: list[str]) -> dict[str, OwnerAnswer]:
    """Hashed Owner parties per parcel, keyed by CALLER id. ``source_unavailable`` says
    nothing about the parcel and must stay retryable."""
    if not parcel_ids:
        return {}
    for attempt in range(2):
        try:
            # The second attempt re-reads the manifest: a concurrent build may have just
            # published a new revision and pruned the one the first attempt was reading.
            index = _ensure_index() if attempt == 0 else _current(_meta())
        except Exception as exc:  # noqa: BLE001
            reraise_time_limit(exc)   # a Celery time limit is never "no source"
            _logger.warning("Snohomish owners: index unavailable: %s", type(exc).__name__)
            index = None
        if index is None:
            continue
        answers = _lookup(index, parcel_ids)
        if answers is not None:
            return answers
    return {pid: OwnerAnswer(SOURCE_UNAVAILABLE) for pid in parcel_ids}


# How long the run path may spend on owner lookups for one run (Codex 2b consult).
PUBLISHED_LOOKUP_BUDGET_S = 2.0


def resolve_owners_published(parcel_ids: list[str],
                             budget_s: float = PUBLISHED_LOOKUP_BUDGET_S) -> dict[str, OwnerAnswer]:
    """Owner answers from the ALREADY PUBLISHED index only: for the customer's run path.

    Never downloads, builds, refreshes or waits on the build lock. A missing, too old,
    other-key or unreadable index, or a read past ``budget_s``, answers
    source_unavailable for every parcel, which strict qualification treats as
    enrichment_pending, never as a negative answer about the owner."""
    if not parcel_ids:
        return {}
    deadline = time.monotonic() + budget_s
    for _ in range(2):   # once more on the current manifest if a build just pruned ours
        if time.monotonic() > deadline:
            break
        try:
            index = _current(_meta())
        except Exception as exc:  # noqa: BLE001 -- a filesystem error is "no source", never "no owner"
            reraise_time_limit(exc)   # a Celery time limit is never "no source"
            index = None
        if index is None:
            continue   # a prune may have won between the manifest read and the open
        if time.monotonic() > deadline:
            break
        answers = _lookup(index, parcel_ids, deadline)
        if answers is not None:
            if time.monotonic() > deadline:
                break   # assembled late: a late answer is never a qualification answer
            return answers
    return {pid: OwnerAnswer(SOURCE_UNAVAILABLE) for pid in parcel_ids}


def warm() -> bool:
    """Make sure this container has a published index (download and build if due).

    For worker startup and backfill, never for the run path. True when an index is
    published afterwards."""
    try:
        return _ensure_index() is not None
    except Exception as exc:  # noqa: BLE001 -- warming is best-effort
        _logger.warning("Snohomish owners: warm failed: %s", type(exc).__name__)
        return False


def ensure_spawn_importable() -> None:
    """Put the project root on sys.path so a SPAWNED child can import ``src``.

    A spawned child imports its target's module afresh with the parent's sys.path.
    Celery puts the app directory on sys.path only while it loads `-A src.workers`, then
    removes it, so in production the warm child died with "No module named 'src'"
    (2026-11-30) and the index was never warmed."""
    import sys

    root = str(Path(__file__).resolve().parents[3])
    if root not in sys.path:
        sys.path.insert(0, root)


def warm_in_background() -> None:
    """Start ``warm`` in a separate SPAWNED process, so worker boot never waits on the
    download, and the build's memory and CPU stay out of the Celery parent: a thread
    there would compete with the consumer and could be live while the pool forks a
    replacement child (Codex). The OS build lock keeps it from racing a backfill."""
    import multiprocessing

    ensure_spawn_importable()
    # Reaps an earlier, finished warm (else it stays a zombie entry until the worker
    # exits; at most one per container start).
    multiprocessing.active_children()
    proc = multiprocessing.get_context("spawn").Process(
        target=warm, name="snohomish-owner-index-warm", daemon=True)
    proc.start()
