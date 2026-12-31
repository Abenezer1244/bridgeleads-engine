"""The batch combined CSV is read through a server-side cursor into a temporary file.

It used to load every row, build the whole CSV in a StringIO and encode a second copy per
download. The FILE must be exactly what it was, and the disk budget is the one the job
downloads use (tests/test_job_download_streaming.py).
"""
from __future__ import annotations

import csv
import io
import uuid
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import event

from src.api import download_spool
from src.api.routes.batches import _stream_run_csv
from src.db.models import Job, Result
from src.db.session import system_sync_session
from src.utils.lead_export import BATCH_LEAD_COLUMNS, write_lead_csv_with_overlap
from src.workers import batch_export

_ROWS = 23


@pytest.fixture
async def run(db, starter_user, scraper_config):
    job = Job(id=str(uuid.uuid4()), user_id=starter_user.id, scraper_config_id=scraper_config.id,
              status="done", trigger="manual", record_count=_ROWS)
    db.add(job)
    await db.flush()
    for i in range(_ROWS):
        db.add(Result(
            id=str(uuid.uuid4()), job_id=job.id, user_id=starter_user.id, is_duplicate=False,
            party_name=f'DOE "Ñandú",\nJANE {i:02d}', property_address=f"{100 + i} Main St, Tacoma, WA 98402",
        ))
    await db.commit()
    return SimpleNamespace(id=str(uuid.uuid4()), user_id=str(starter_user.id), status="done",
                           child_job_ids=[str(job.id)])


async def _body(response) -> bytes:
    got = []

    async def send(message):
        got.append(message.get("body", b""))

    await response({"type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"}}, None, send)
    return b"".join(got)


async def test_the_file_is_the_one_the_whole_result_gives(run, monkeypatch):
    with system_sync_session() as s:
        whole = io.StringIO()
        write_lead_csv_with_overlap(
            batch_export._combined_pairs_all(s, run.user_id, run.child_job_ids), whole,
            columns=BATCH_LEAD_COLUMNS)
    monkeypatch.setattr(batch_export, "_DOWNLOAD_FETCH_ROWS", 7)  # 23 rows: 4 fetches
    response = await _stream_run_csv(str(uuid.uuid4()), run)
    got = await _body(response)
    assert got == whole.getvalue().encode("utf-8")
    assert len(list(csv.DictReader(io.StringIO(got.decode("utf-8"), newline="")))) == _ROWS
    await response._on_close()
    assert download_spool.DownloadSpool.total == 0


async def test_rows_are_written_before_the_rest_are_read(run, monkeypatch):
    """A client-side cursor would hold every row in memory whatever the code around it does."""
    monkeypatch.setattr(batch_export, "_DOWNLOAD_FETCH_ROWS", 5)
    with system_sync_session() as s:
        cursors = []
        event.listen(s.get_bind(), "after_cursor_execute", lambda _c, cur, *a: cursors.append(cur), once=True)
        pairs = batch_export._iter_combined_pairs(
            s, run.user_id, run.child_job_ids, limit=None, fetch_rows=5)
        next(pairs)
        assert cursors[0].name  # a named (server-side) cursor
        pairs.close()
        assert cursors[0].closed


async def test_an_empty_run_is_a_header_only_file(run):
    run.child_job_ids = []
    response = await _stream_run_csv(str(uuid.uuid4()), run)
    assert (await _body(response)).decode() == ",".join(BATCH_LEAD_COLUMNS) + "\r\n"
    assert response.background is None
    await response._on_close()


async def test_past_the_disk_budget_it_is_refused_and_gives_its_share_back(run, monkeypatch):
    monkeypatch.setattr(download_spool, "_SPOOL_TOTAL_BYTES", 1500)  # filled part-way
    with pytest.raises(HTTPException) as refused:
        await _stream_run_csv(str(uuid.uuid4()), run)
    assert refused.value.status_code == 503 and refused.value.headers["Retry-After"] == "30"
    assert download_spool.DownloadSpool.total == 0


async def test_a_build_failure_part_way_is_an_error_and_leaves_no_file(run, monkeypatch):
    real = download_spool.DownloadSpool.write
    writes = []

    def fails(self, data):
        writes.append(data)
        if len(writes) == 5:
            raise OSError(28, "No space left on device")
        real(self, data)

    monkeypatch.setattr(download_spool.DownloadSpool, "write", fails)
    with pytest.raises(HTTPException) as failed:
        await _stream_run_csv(str(uuid.uuid4()), run)
    assert failed.value.status_code == 503
    assert download_spool.DownloadSpool.total == 0
