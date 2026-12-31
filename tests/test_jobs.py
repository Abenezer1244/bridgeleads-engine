"""Tests for job CRUD, record limit enforcement, cancel rules, and SSE log replay."""
import asyncio
import json
import uuid

from httpx import AsyncClient
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

import src.db.session as _db_session
from src.db.models import Job, JobLog, ScraperBatch, ScraperConfig, User
from src.db.session import system_sync_session

# ─── List jobs ────────────────────────────────────────────────────────────────

async def test_list_jobs_empty(client: AsyncClient, starter_user: User, starter_token: str):
    resp = await client.get("/jobs", headers={"Authorization": f"Bearer {starter_token}"})
    assert resp.status_code == 200
    assert resp.json() == []


async def test_list_jobs_returns_own_jobs_only(
    client: AsyncClient,
    db: AsyncSession,
    starter_user: User,
    starter_token: str,
    pending_job: Job,
):
    resp = await client.get("/jobs", headers={"Authorization": f"Bearer {starter_token}"})
    assert resp.status_code == 200
    job_ids = [j["id"] for j in resp.json()]
    assert pending_job.id in job_ids


async def test_list_jobs_exposes_batch_id(
    client: AsyncClient,
    db: AsyncSession,
    starter_user: User,
    starter_token: str,
):
    """The Results page collapses a batch into ONE row; it needs each child job's
    batch_id to hide the children. A standalone job's config carries no batch_id."""
    batch = ScraperBatch(
        id=str(uuid.uuid4()), user_id=starter_user.id, name="Batch",
        state="WA", fields=[], enrichment=[], schedule={}, deliver={},
        status="active",
    )
    db.add(batch)
    await db.flush()  # parent must exist before the child config's composite FK
    standalone_cfg = ScraperConfig(
        id=str(uuid.uuid4()), user_id=starter_user.id, name="Solo",
        county="king", state="WA", record_type="probate",
        fields=[], enrichment=[], schedule={}, deliver={},
    )
    child_cfg = ScraperConfig(
        id=str(uuid.uuid4()), user_id=starter_user.id, name="King probate (batch)",
        county="king", state="WA", record_type="probate",
        fields=[], enrichment=[], schedule={}, deliver={},
        batch_id=batch.id,  # marks this config as a batch child
    )
    db.add_all([standalone_cfg, child_cfg])
    await db.flush()
    solo_job = Job(
        id=str(uuid.uuid4()), user_id=starter_user.id,
        scraper_config_id=standalone_cfg.id, status="done", trigger="manual",
    )
    child_job = Job(
        id=str(uuid.uuid4()), user_id=starter_user.id,
        scraper_config_id=child_cfg.id, status="done", trigger="batch",
    )
    db.add_all([solo_job, child_job])
    await db.commit()

    rows = {j["id"]: j for j in (await client.get(
        "/jobs", headers={"Authorization": f"Bearer {starter_token}"}
    )).json()}
    assert rows[solo_job.id]["batch_id"] is None
    assert rows[child_job.id]["batch_id"] == child_cfg.batch_id

    # exclude_batch_children filters children BEFORE the limit (Codex P1) so a big
    # batch can't push standalone exports out of the newest-100 window.
    excluded = {j["id"] for j in (await client.get(
        "/jobs?exclude_batch_children=true",
        headers={"Authorization": f"Bearer {starter_token}"},
    )).json()}
    assert solo_job.id in excluded
    assert child_job.id not in excluded


async def test_list_jobs_scraper_filter_applies_before_the_limit(
    client: AsyncClient,
    db: AsyncSession,
    starter_user: User,
    starter_token: str,
    business_user: User,
):
    """?scraper_config_id= finds a scraper's old run even when 100 newer runs of
    another scraper fill the unfiltered window (the dashboard's Quick start
    recovery relies on it), and never returns another user's runs."""
    def cfg(user_id: str, name: str) -> ScraperConfig:
        return ScraperConfig(
            id=str(uuid.uuid4()), user_id=user_id, name=name,
            county="pierce", state="WA", record_type="probate",
            fields=[], enrichment=[], schedule={}, deliver={},
        )
    busy, quiet, foreign = cfg(starter_user.id, "Busy"), cfg(starter_user.id, "Quiet"), cfg(business_user.id, "Theirs")
    db.add_all([busy, quiet, foreign])
    await db.flush()
    old = Job(
        id=str(uuid.uuid4()), user_id=starter_user.id, scraper_config_id=quiet.id,
        status="done", trigger="manual", created_at=text("now() - interval '1 day'"),
    )
    theirs = Job(
        id=str(uuid.uuid4()), user_id=business_user.id, scraper_config_id=foreign.id,
        status="done", trigger="manual",
    )
    newer = [
        Job(id=str(uuid.uuid4()), user_id=starter_user.id, scraper_config_id=busy.id,
            status="done", trigger="manual")
        for _ in range(100)
    ]
    db.add_all([old, theirs, *newer])
    await db.commit()
    auth = {"Authorization": f"Bearer {starter_token}"}

    unfiltered = {j["id"] for j in (await client.get("/jobs", headers=auth)).json()}
    assert old.id not in unfiltered  # pushed out of the newest-100 window

    filtered = (await client.get(f"/jobs?scraper_config_id={quiet.id}", headers=auth)).json()
    assert [j["id"] for j in filtered] == [old.id]

    # Another user's scraper id answers nothing, not their runs.
    assert (await client.get(f"/jobs?scraper_config_id={foreign.id}", headers=auth)).json() == []
    # Not a UUID: refused as a bad parameter.
    assert (await client.get("/jobs?scraper_config_id=nope", headers=auth)).status_code == 422


# ─── Get single job ───────────────────────────────────────────────────────────

async def test_get_job(
    client: AsyncClient,
    starter_user: User,
    starter_token: str,
    pending_job: Job,
):
    resp = await client.get(
        f"/jobs/{pending_job.id}",
        headers={"Authorization": f"Bearer {starter_token}"},
    )
    assert resp.status_code == 200
    assert resp.json()["id"] == pending_job.id
    assert resp.json()["status"] == "pending"


async def test_get_job_carries_its_config_fields_like_the_list(
    client: AsyncClient,
    starter_token: str,
    pending_job: Job,
    scraper_config,
):
    """The Results page reads record_type from GET /jobs/{id} to label an auction-lead
    job's first column "Notice Date"; it came back null there while the list had it."""
    headers = {"Authorization": f"Bearer {starter_token}"}
    single = (await client.get(f"/jobs/{pending_job.id}", headers=headers)).json()
    listed = [j for j in (await client.get("/jobs", headers=headers)).json() if j["id"] == pending_job.id][0]

    fields = ("record_type", "county", "state", "scraper_name", "batch_id")
    assert {f: single[f] for f in fields} == {f: listed[f] for f in fields}
    assert single["record_type"] == scraper_config.record_type
    assert single["county"] == scraper_config.county
    assert single["scraper_name"] == scraper_config.name


async def test_get_job_not_found(client: AsyncClient, starter_token: str):
    resp = await client.get(
        f"/jobs/{uuid.uuid4()}",
        headers={"Authorization": f"Bearer {starter_token}"},
    )
    assert resp.status_code == 404


async def test_get_job_wrong_user_returns_404(
    client: AsyncClient,
    db: AsyncSession,
    business_user: User,
    business_token: str,
    pending_job: Job,
):
    # pending_job belongs to starter_user; business_user must not see it
    resp = await client.get(
        f"/jobs/{pending_job.id}",
        headers={"Authorization": f"Bearer {business_token}"},
    )
    assert resp.status_code == 404


# ─── Create job ───────────────────────────────────────────────────────────────

async def test_create_job(
    client: AsyncClient,
    starter_user: User,
    starter_token: str,
    scraper_config: ScraperConfig,
):
    resp = await client.post(
        "/jobs",
        json={"scraper_config_id": scraper_config.id, "trigger": "manual"},
        headers={"Authorization": f"Bearer {starter_token}"},
    )
    assert resp.status_code == 201
    data = resp.json()
    assert data["status"] == "pending"
    assert data["scraper_config_id"] == scraper_config.id


async def test_create_job_invalid_scraper_id(client: AsyncClient, starter_token: str):
    resp = await client.post(
        "/jobs",
        json={"scraper_config_id": str(uuid.uuid4()), "trigger": "manual"},
        headers={"Authorization": f"Bearer {starter_token}"},
    )
    assert resp.status_code == 404


# ─── Record limit enforcement ─────────────────────────────────────────────────

async def test_create_job_blocked_when_limit_reached(
    client: AsyncClient,
    starter_user: User,
    starter_token: str,
    scraper_config: ScraperConfig,
):
    # Max out the quota using an inline session to avoid cross-loop db fixture issues
    async with _db_session.AsyncSessionLocal() as s:
        result = await s.execute(select(User).where(User.id == starter_user.id))
        u = result.scalar_one()
        u.records_used = u.records_limit
        await s.commit()

    resp = await client.post(
        "/jobs",
        json={"scraper_config_id": scraper_config.id, "trigger": "manual"},
        headers={"Authorization": f"Bearer {starter_token}"},
    )
    assert resp.status_code == 402
    assert "limit" in resp.json()["detail"].lower()


async def test_create_job_allowed_when_under_limit(
    client: AsyncClient,
    starter_user: User,
    starter_token: str,
    scraper_config: ScraperConfig,
):
    async with _db_session.AsyncSessionLocal() as s:
        result = await s.execute(select(User).where(User.id == starter_user.id))
        u = result.scalar_one()
        u.records_used = u.records_limit - 1
        await s.commit()

    resp = await client.post(
        "/jobs",
        json={"scraper_config_id": scraper_config.id, "trigger": "manual"},
        headers={"Authorization": f"Bearer {starter_token}"},
    )
    assert resp.status_code == 201


async def test_unlimited_plan_never_blocked(
    client: AsyncClient,
    business_user: User,
    business_token: str,
):
    config_id = str(uuid.uuid4())
    async with _db_session.AsyncSessionLocal() as s:
        s.add(ScraperConfig(
            id=config_id,
            user_id=business_user.id,
            name="Business Test Config",
            county="pierce",
            state="WA",
            record_type="probate",
            fields=[],
            enrichment=[],
            schedule={"frequency": "manual"},
            deliver={"format": "csv", "emails": []},
        ))
        result = await s.execute(select(User).where(User.id == business_user.id))
        u = result.scalar_one()
        # Set records_used very high — business plan (-1) should never block
        u.records_limit = -1
        u.records_used = 999999
        await s.commit()

    resp = await client.post(
        "/jobs",
        json={"scraper_config_id": config_id, "trigger": "manual"},
        headers={"Authorization": f"Bearer {business_token}"},
    )
    assert resp.status_code == 201


# ─── Cancel job ───────────────────────────────────────────────────────────────

async def test_cancel_pending_job(
    client: AsyncClient,
    starter_token: str,
    pending_job: Job,
):
    resp = await client.delete(
        f"/jobs/{pending_job.id}",
        headers={"Authorization": f"Bearer {starter_token}"},
    )
    assert resp.status_code == 204


async def test_cancel_done_job_returns_400(
    client: AsyncClient,
    starter_user: User,
    starter_token: str,
    scraper_config: ScraperConfig,
):
    job_id = str(uuid.uuid4())
    async with _db_session.AsyncSessionLocal() as s:
        s.add(Job(
            id=job_id,
            user_id=starter_user.id,
            scraper_config_id=scraper_config.id,
            status="done",
            trigger="manual",
        ))
        await s.commit()

    resp = await client.delete(
        f"/jobs/{job_id}",
        headers={"Authorization": f"Bearer {starter_token}"},
    )
    assert resp.status_code == 400
    assert "cancel" in resp.json()["detail"].lower()


async def test_cancel_failed_job_returns_400(
    client: AsyncClient,
    starter_user: User,
    starter_token: str,
    scraper_config: ScraperConfig,
):
    job_id = str(uuid.uuid4())
    async with _db_session.AsyncSessionLocal() as s:
        s.add(Job(
            id=job_id,
            user_id=starter_user.id,
            scraper_config_id=scraper_config.id,
            status="failed",
            trigger="manual",
        ))
        await s.commit()

    resp = await client.delete(
        f"/jobs/{job_id}",
        headers={"Authorization": f"Bearer {starter_token}"},
    )
    assert resp.status_code == 400


async def test_a_cancel_that_loses_the_race_to_completion_never_unfinishes_the_job(
    client: AsyncClient,
    db: AsyncSession,
    starter_user: User,
    starter_token: str,
    scraper_config: ScraperConfig,
):
    """The worker bills and marks the job done in one transaction. A cancel that
    read 'enriching' just before that commit used to overwrite 'done' with
    'cancelled' by primary key: the customer was charged and holds a download, but
    the job reads cancelled and its paid skip traces were withdrawn (Codex review
    round 6). The cancel must re-check the status in the same statement."""
    job_id = str(uuid.uuid4())
    async with _db_session.AsyncSessionLocal() as s:
        s.add(Job(id=job_id, user_id=starter_user.id, scraper_config_id=scraper_config.id,
                  status="enriching", trigger="manual"))
        await s.commit()

    with system_sync_session() as worker, system_sync_session() as probe:
        # The worker's billing + done-CAS, not yet committed: holds the row lock.
        worker.execute(
            text("UPDATE jobs SET status = 'done', billing_applied_at = now() WHERE id = :id"),
            {"id": job_id},
        )
        cancel = asyncio.create_task(client.delete(
            f"/jobs/{job_id}", headers={"Authorization": f"Bearer {starter_token}"},
        ))
        # Wait until the cancel is blocked on that lock, so the ordering is real.
        for _ in range(200):
            await asyncio.sleep(0.05)
            waiting = probe.execute(text(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() AND wait_event_type = 'Lock' "
                "  AND query ILIKE 'UPDATE jobs%'"
            )).scalar()
            probe.rollback()
            if waiting or cancel.done():
                break
        assert waiting, "the cancel never reached the jobs row lock"
        worker.commit()
        resp = await cancel

    assert resp.status_code == 400
    async with _db_session.AsyncSessionLocal() as s:
        assert (await s.get(Job, job_id)).status == "done"


# ─── SSE log replay ───────────────────────────────────────────────────────────

async def test_sse_replays_existing_logs(
    client: AsyncClient,
    starter_user: User,
    starter_token: str,
    pending_job: Job,
):
    # Seed log entries and mark job done using an inline session
    async with _db_session.AsyncSessionLocal() as s:
        for msg in ["Job queued: Pierce County", "Probing county portal..."]:
            s.add(JobLog(
                id=str(uuid.uuid4()),
                job_id=pending_job.id,
                level="info",
                message=msg,
            ))
        result = await s.execute(select(Job).where(Job.id == pending_job.id))
        job = result.scalar_one()
        job.status = "done"
        await s.commit()

    resp = await client.get(
        f"/jobs/{pending_job.id}/logs",
        headers={
            "Authorization": f"Bearer {starter_token}",
            "Accept": "text/event-stream",
        },
    )
    assert resp.status_code == 200
    assert "text/event-stream" in resp.headers["content-type"]

    # Parse SSE lines
    lines = [line for line in resp.text.split("\n") if line.startswith("data: ")]
    messages = [json.loads(line[len("data: "):]) for line in lines]

    log_messages = [m["message"] for m in messages if "message" in m]
    assert "Job queued: Pierce County" in log_messages
    assert "Probing county portal..." in log_messages


async def test_sse_returns_404_for_unknown_job(client: AsyncClient, starter_token: str):
    resp = await client.get(
        f"/jobs/{uuid.uuid4()}/logs",
        headers={"Authorization": f"Bearer {starter_token}"},
    )
    assert resp.status_code == 404
