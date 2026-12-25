"""The job lead CSV is built from a server-side cursor in partitions.

The API used to load every row, build the whole CSV in a StringIO and encode a
second copy before replying (~3x the export in memory, unbounded on Agency).
download_export now builds it partition by partition into a temporary file and sends it
after the database connection is released; the FILE must be exactly
what it was: one header, every row once, nothing lost or repeated at a
partition boundary. The partition size is shrunk here so a few dozen rows
cross many boundaries.
"""
from __future__ import annotations

import asyncio
import csv
import io
import tempfile
import uuid

import pytest
from httpx import AsyncClient
from main import app
from sqlalchemy import create_engine, text
from sqlalchemy.pool import NullPool
from starlette.background import BackgroundTask
from starlette.requests import ClientDisconnect

from src.api import download_spool
from src.api.routes import jobs as jobs_routes
from src.config import settings
from src.db.models import Job, Result, ScraperConfig

_PW = "Download-Stream-Test-2026!"
_ROWS = 50


async def _session_with_a_large_run(client: AsyncClient, db, rows: int) -> tuple[dict, str]:
    email = f"stream_{uuid.uuid4().hex[:8]}@test.bridgeleads.io"
    reg = await client.post("/auth/register", json={
        "first_name": "Stream", "last_name": "Test", "email": email, "password": _PW,
    })
    assert reg.status_code == 201, reg.text
    session = reg.json()
    me = await client.get("/auth/me", headers={"Authorization": f"Bearer {session['access_token']}"})
    user_id = me.json()["id"]
    config = ScraperConfig(
        id=str(uuid.uuid4()), user_id=user_id, name="Pierce tax", county="pierce",
        state="WA", record_type="tax_delinquent", fields=["party_name", "parcel_id"],
        enrichment=[], schedule={"frequency": "manual"}, deliver={"format": "csv", "emails": []},
    )
    db.add(config)
    await db.flush()
    job = Job(
        id=str(uuid.uuid4()), user_id=user_id, scraper_config_id=config.id,
        status="done", trigger="manual", export_key=f"exports/{user_id}/run.csv",
    )
    db.add(job)
    await db.flush()
    for i in range(rows):
        db.add(Result(
            id=str(uuid.uuid4()), job_id=job.id, user_id=user_id,
            party_name=f"STREAM OWNER {i:03d}", parcel_id=f"{1000000000 + i}",
            property_address=f"{100 + i} Main St, Tacoma, WA 98402",
        ))
    await db.commit()
    return session, job.id


@pytest.mark.asyncio
async def test_a_multi_partition_download_is_one_complete_csv(client, db, monkeypatch):
    monkeypatch.setattr(jobs_routes, "_DOWNLOAD_STREAM_ROWS", 7)  # 50 rows -> 8 partitions
    session, job_id = await _session_with_a_large_run(client, db, _ROWS)
    dl = await client.get(
        f"/jobs/{job_id}/download", headers={"Authorization": f"Bearer {session['access_token']}"}
    )
    assert dl.status_code == 200, dl.text
    assert dl.headers["content-type"].startswith("text/csv")
    assert "content-length" not in dl.headers  # streamed, not one buffered body
    assert "attachment" in dl.headers["content-disposition"]

    lines = dl.text.splitlines()
    header = lines[0]
    assert sum(1 for line in lines if line == header) == 1, "header repeated at a partition boundary"
    rows = list(csv.DictReader(io.StringIO(dl.text)))
    owners = sorted(r.get("party_name") or r.get("owner_name") or "" for r in rows)
    assert len(rows) == _ROWS
    assert len(set(owners)) == _ROWS, "a row was lost or repeated at a partition boundary"
    assert all(o.startswith("STREAM OWNER") for o in owners)


@pytest.mark.asyncio
async def test_the_streamed_file_matches_the_single_partition_file(client, db, monkeypatch):
    # Same job, partition size 1 vs one partition holding everything: byte-identical
    # bodies prove the chunking adds nothing (header, quoting, line endings).
    session, job_id = await _session_with_a_large_run(client, db, 12)
    auth = {"Authorization": f"Bearer {session['access_token']}"}
    monkeypatch.setattr(jobs_routes, "_DOWNLOAD_STREAM_ROWS", 1)
    tiny = await client.get(f"/jobs/{job_id}/download", headers=auth)
    monkeypatch.setattr(jobs_routes, "_DOWNLOAD_STREAM_ROWS", 10_000)
    whole = await client.get(f"/jobs/{job_id}/download", headers=auth)
    assert tiny.status_code == whole.status_code == 200
    assert tiny.content == whole.content


async def _drive(response, send):
    scope = {"type": "http", "asgi": {"spec_version": "2.4"}, "http_version": "1.1"}

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    await response(scope, receive, send)


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_on", ["http.response.start", "http.response.body"])
async def test_the_file_closes_even_when_sending_fails(fail_on):
    # A failed send can leave Starlette's body iterator unclosed, and an iterator
    # that never started runs no `finally`: the response must close the file itself.
    closed = []

    async def body():
        yield b"header\n"
        yield b"row\n"

    async def on_close():
        closed.append(True)

    async def send(message):
        if message["type"] == fail_on:
            raise OSError("client went away")

    response = download_spool.ClosingStreamingResponse(body(), on_close=on_close, media_type="text/csv")
    # Starlette turns a failing send into ClientDisconnect (ASGI spec >= 2.4).
    with pytest.raises((OSError, ClientDisconnect)):
        await _drive(response, send)
    assert closed == [True]


@pytest.mark.asyncio
async def test_the_file_closes_after_a_complete_download():
    closed = []

    async def body():
        yield b"header\n"

    async def on_close():
        closed.append(True)

    sent = []

    async def send(message):
        sent.append(message["type"])

    await _drive(download_spool.ClosingStreamingResponse(body(), on_close=on_close), send)
    assert closed == [True] and "http.response.body" in sent


def _open_transactions(sync_url: str) -> int:
    """Connections of this test database that sit inside a transaction, seen from outside."""
    engine = create_engine(sync_url, poolclass=NullPool)
    try:
        with engine.connect() as conn:
            return conn.execute(text(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                "AND pid <> pg_backend_pid() AND state LIKE 'idle in transaction%'")).scalar()
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_a_client_that_stops_reading_holds_no_database_connection(client, db, monkeypatch):
    # The file is sent after the session is closed.
    monkeypatch.setattr(jobs_routes, "_DOWNLOAD_STREAM_ROWS", 7)
    session, job_id = await _session_with_a_large_run(client, db, _ROWS)
    await db.commit()
    before = _open_transactions(settings.DATABASE_URL_SYNC)
    sending, resume, started = asyncio.Event(), asyncio.Event(), {}

    async def send(message):
        if message["type"] == "http.response.start":
            started.update(status=message["status"], headers=dict(message["headers"]))
        if message["type"] == "http.response.body" and message.get("body"):
            sending.set()
            await resume.wait()

    async def receive():
        await resume.wait()
        return {"type": "http.disconnect"}

    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "GET",
        "scheme": "http", "path": f"/jobs/{job_id}/download", "raw_path": b"", "query_string": b"",
        "root_path": "", "client": ("127.0.0.1", 1), "server": ("test", 80),
        "headers": [(b"host", b"test"),
                    (b"authorization", f"Bearer {session['access_token']}".encode())],
    }
    request = asyncio.create_task(app(scope, receive, send))
    try:
        await asyncio.wait_for(sending.wait(), 20)
        during = await asyncio.to_thread(_open_transactions, settings.DATABASE_URL_SYNC)
    finally:
        resume.set()
        await asyncio.wait_for(request, 20)
    assert started["status"] == 200  # an error body would hold no connection either
    assert started["headers"][b"content-type"].startswith(b"text/csv")
    assert during == before
    assert download_spool.DownloadSpool.total == 0


def test_a_file_never_sent_or_failing_to_close_gives_its_share_back(monkeypatch):
    spool = download_spool.DownloadSpool()
    spool.write(b"x" * 10)
    assert download_spool.DownloadSpool.total == 10
    del spool  # its response never ran
    assert download_spool.DownloadSpool.total == 0

    class FailsToClose(tempfile.SpooledTemporaryFile):
        def close(self):
            super().close()
            raise OSError(28, "No space left on device")

    monkeypatch.setattr(download_spool.tempfile, "SpooledTemporaryFile", FailsToClose)
    spool = download_spool.DownloadSpool()
    spool.write(b"x" * 10)
    with pytest.raises(OSError):
        spool.close()
    assert download_spool.DownloadSpool.total == 0
    monkeypatch.undo()
    spool.file = tempfile.SpooledTemporaryFile()  # so its __del__ has nothing to raise


@pytest.mark.asyncio
async def test_downloads_past_the_disk_budget_are_refused_and_give_their_share_back(
        client, db, monkeypatch):
    session, job_id = await _session_with_a_large_run(client, db, _ROWS)
    auth = {"Authorization": f"Bearer {session['access_token']}"}
    monkeypatch.setattr(jobs_routes, "_DOWNLOAD_STREAM_ROWS", 7)
    monkeypatch.setattr(download_spool, "_SPOOL_TOTAL_BYTES", 2000)  # filled part-way
    refused = await client.get(f"/jobs/{job_id}/download", headers=auth)
    assert refused.status_code == 503 and refused.headers["retry-after"] == "30"
    assert download_spool.DownloadSpool.total == 0
    monkeypatch.undo()
    assert (await client.get(f"/jobs/{job_id}/download", headers=auth)).status_code == 200
    assert download_spool.DownloadSpool.total == 0


@pytest.mark.asyncio
async def test_a_build_failure_is_an_error_and_leaves_no_file(client, db, monkeypatch):
    session, job_id = await _session_with_a_large_run(client, db, 12)
    monkeypatch.setattr(jobs_routes, "_DOWNLOAD_STREAM_ROWS", 5)
    made = []

    class FailsOnSecondWrite(tempfile.SpooledTemporaryFile):
        writes = 0

        def __init__(self, *a, **k):
            super().__init__(*a, **k)
            made.append(self)

        def write(self, data):
            self.writes += 1
            if self.writes == 2:
                raise OSError(28, "No space left on device")
            return super().write(data)

    monkeypatch.setattr(download_spool.tempfile, "SpooledTemporaryFile", FailsOnSecondWrite)
    dl = await client.get(
        f"/jobs/{job_id}/download", headers={"Authorization": f"Bearer {session['access_token']}"})
    assert dl.status_code == 500  # before, the client got a 200 and a cut-off file
    assert "STREAM OWNER" not in dl.text
    assert [f.closed for f in made] == [True]


@pytest.mark.asyncio
async def test_a_file_past_the_memory_limit_is_still_complete(client, db, monkeypatch):
    session, job_id = await _session_with_a_large_run(client, db, _ROWS)
    auth = {"Authorization": f"Bearer {session['access_token']}"}
    whole = await client.get(f"/jobs/{job_id}/download", headers=auth)
    monkeypatch.setattr(download_spool, "_SPOOL_BYTES", 100)  # rolls over to disk at once
    monkeypatch.setattr(download_spool, "_SEND_BYTES", 64)
    spilled = await client.get(f"/jobs/{job_id}/download", headers=auth)
    assert spilled.status_code == 200
    assert spilled.content == whole.content


async def _read(response, send) -> None:
    async def receive():
        await asyncio.sleep(3600)

    await response({"type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"}}, receive, send)


@pytest.mark.parametrize("client_kind", ["stalled", "trickling", "steady"])
async def test_a_download_is_cut_only_when_its_reader_stops_or_never_ends(monkeypatch, client_kind):
    """Stalled: no piece taken in time. Trickling: always one more piece, past the limit for
    the whole file. Either way the disk share comes back and the file is not marked read."""
    monkeypatch.setattr(download_spool, "_SEND_BYTES", 10)
    monkeypatch.setattr(download_spool, "_SEND_STEP_SECONDS", 0.3)
    monkeypatch.setattr(download_spool, "_SEND_MAX_SECONDS", 1.0 if client_kind == "trickling" else 60)
    spool = download_spool.DownloadSpool()
    spool.write(b"x" * 100)
    spool.file.seek(0)
    got, marked = [], []

    async def send(message):
        if message.get("body"):
            await asyncio.sleep({"stalled": 30, "trickling": 0.2, "steady": 0.05}[client_kind])
            got.append(message["body"])

    async def mark() -> None:
        marked.append(1)

    await asyncio.wait_for(_read(download_spool.spooled_csv(
        spool, "leads.csv", BackgroundTask(mark)), send), 10)
    assert download_spool.DownloadSpool.total == 0
    whole = b"".join(got) == b"x" * 100
    assert (whole, marked) == ((True, [1]) if client_kind == "steady" else (False, []))
