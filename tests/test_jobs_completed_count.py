"""GET /jobs/completed-count: the dashboard's "Scrapes completed today".

GET /jobs returns only the newest 100 runs, so counting done runs in that page
undercounted a busy day. This count runs over all of the caller's runs in the
window the browser sends (its local midnight to the next one)."""
import asyncio
import importlib
import time
import uuid
from datetime import UTC, datetime, timedelta, timezone

from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models import Job, ScraperBatch, ScraperConfig, User

URL = "/jobs/completed-count"


def _config(user_id: str, **extra) -> ScraperConfig:
    return ScraperConfig(
        id=str(uuid.uuid4()), user_id=user_id, name="Count test",
        county="pierce", state="WA", record_type="probate",
        fields=[], enrichment=[], schedule={}, deliver={}, **extra,
    )


def _job(user_id: str, config_id: str, status: str, finished_at: datetime | None) -> Job:
    return Job(
        id=str(uuid.uuid4()), user_id=user_id, scraper_config_id=config_id,
        status=status, trigger="manual", finished_at=finished_at,
    )


def _window() -> tuple[datetime, datetime]:
    # A day-long window ending in the future, so every seeded row is relative to now.
    start = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=12)
    return start, start + timedelta(hours=24)


async def _seed(db: AsyncSession, user: User, other: User, start: datetime, end: datetime) -> None:
    mine = _config(user.id)
    theirs = _config(other.id)
    batch = ScraperBatch(
        id=str(uuid.uuid4()), user_id=user.id, name="Batch", state="WA",
        fields=[], enrichment=[], schedule={}, deliver={}, status="active",
    )
    db.add_all([mine, theirs, batch])
    await db.flush()
    child = _config(user.id, batch_id=batch.id)
    db.add(child)
    await db.flush()
    inside = start + timedelta(hours=3)
    db.add_all([
        _job(user.id, mine.id, "done", inside),                    # counted
        _job(user.id, mine.id, "done", start),                     # counted: start is inclusive
        _job(user.id, child.id, "done", inside),                   # counted: batch child
        _job(user.id, mine.id, "done", end),                       # end is exclusive
        _job(user.id, mine.id, "done", start - timedelta(seconds=1)),
        _job(user.id, mine.id, "failed", inside),
        _job(user.id, mine.id, "cancelled", inside),
        _job(user.id, mine.id, "scraping", None),
        _job(user.id, mine.id, "done", None),                      # no finish time: not today
        _job(other.id, theirs.id, "done", inside),                 # another account's run
    ])
    await db.commit()


async def test_counts_only_own_done_runs_in_the_window(
    client: AsyncClient, db: AsyncSession,
    starter_user: User, starter_token: str, business_user: User,
):
    start, end = _window()
    await _seed(db, starter_user, business_user, start, end)
    resp = await client.get(
        URL, params={"start": start.isoformat(), "end": end.isoformat()},
        headers={"Authorization": f"Bearer {starter_token}"},
    )
    assert resp.status_code == 200
    assert resp.json() == {"count": 3}
    assert resp.headers["cache-control"] == "no-store"


async def test_offsets_are_honoured(
    client: AsyncClient, db: AsyncSession,
    starter_user: User, starter_token: str, business_user: User,
):
    """The browser sends its own offset; the same instants in another zone count the same."""
    start, end = _window()
    await _seed(db, starter_user, business_user, start, end)
    pst = timezone(timedelta(hours=-8))
    resp = await client.get(
        URL,
        params={"start": start.astimezone(pst).isoformat(), "end": end.astimezone(pst).isoformat()},
        headers={"Authorization": f"Bearer {starter_token}"},
    )
    assert resp.status_code == 200
    assert resp.json() == {"count": 3}


async def test_no_runs_is_zero(client: AsyncClient, starter_user: User, starter_token: str):
    start, end = _window()
    resp = await client.get(
        URL, params={"start": start.isoformat(), "end": end.isoformat()},
        headers={"Authorization": f"Bearer {starter_token}"},
    )
    assert resp.status_code == 200
    assert resp.json() == {"count": 0}


async def test_a_26_hour_day_is_accepted(client: AsyncClient, starter_user: User, starter_token: str):
    start, _ = _window()
    resp = await client.get(
        URL, params={"start": start.isoformat(), "end": (start + timedelta(hours=26)).isoformat()},
        headers={"Authorization": f"Bearer {starter_token}"},
    )
    assert resp.status_code == 200


async def test_other_offset_spellings_are_accepted(
    client: AsyncClient, db: AsyncSession,
    starter_user: User, starter_token: str, business_user: User,
):
    """"Z", a +14:00 zone and fractional seconds all name the same instants."""
    start, end = _window()
    await _seed(db, starter_user, business_user, start, end)
    kiribati = timezone(timedelta(hours=14))
    headers = {"Authorization": f"Bearer {starter_token}"}
    for params in (
        {"start": start.isoformat().replace("+00:00", "Z"), "end": end.isoformat().replace("+00:00", "Z")},
        {"start": start.astimezone(kiribati).isoformat(), "end": end.astimezone(kiribati).isoformat()},
        {"start": start.isoformat(timespec="microseconds"), "end": end.isoformat(timespec="microseconds")},
    ):
        resp = await client.get(URL, params=params, headers=headers)
        assert resp.status_code == 200, params
        assert resp.json() == {"count": 3}, params


async def test_bad_windows_are_refused_without_echo_and_not_cached(
    client: AsyncClient, starter_user: User, starter_token: str
):
    start, end = _window()
    headers = {"Authorization": f"Bearer {starter_token}"}
    naive = {"start": start.replace(tzinfo=None).isoformat(), "end": end.replace(tzinfo=None).isoformat()}
    for params in (
        naive,                                                                  # no offset
        {"start": end.isoformat(), "end": start.isoformat()},                   # inverted
        {"start": start.isoformat(), "end": start.isoformat()},                 # empty
        {"start": start.isoformat(), "end": (start + timedelta(hours=26, microseconds=1)).isoformat()},
        {"start": start.isoformat()},                                           # missing end
        {"start": "not-a-time-<script>", "end": end.isoformat()},               # garbage
        {"start": "0001-01-01T00:00:00+14:00", "end": "0001-01-01T12:00:00+14:00"},  # underflows UTC
        {"start": "9999-12-31T00:00:00-12:00", "end": "9999-12-31T23:59:59-12:00"},  # overflows UTC
    ):
        resp = await client.get(URL, params=params, headers=headers)
        assert resp.status_code == 422, params
        assert resp.headers.get("cache-control") == "no-store", params
        assert "<script>" not in resp.text and "0001" not in resp.text and "9999" not in resp.text


async def test_a_stalled_limiter_proceeds_without_holding_a_db_transaction(
    client: AsyncClient, db: AsyncSession, monkeypatch,
    starter_user: User, starter_token: str, business_user: User,
):
    """A Redis stall must not pin a Postgres connection per dashboard poll: when the
    limiter starts waiting, THIS request's session has no open transaction. The count
    still comes back, tenant-scoped, within the bound.

    Checked on the request's own session at the moment the wait starts. The earlier
    version sampled every backend of the database for the whole request, so it also
    caught the request's own short auth and count transactions before and after the
    wait, and any unrelated connection, and failed at random in CI."""
    from contextlib import asynccontextmanager

    import redis.asyncio as aioredis
    from main import app

    from src.db.session import get_db
    from tests.test_contact_lookup_quote import _blackhole

    rate_limit_module = importlib.import_module("src.api.middleware.rate_limit")
    jobs_routes = importlib.import_module("src.api.routes.jobs")
    start, end = _window()
    await _seed(db, starter_user, business_user, start, end)
    rate_limit_module._get_redis()  # build the good client first, then swap it out

    # The request's own session: the real get_db, captured. Entered as a context
    # manager so a request error still reaches get_db's rollback, as in production.
    sessions: list[AsyncSession] = []

    async def capturing_get_db():
        async with asynccontextmanager(get_db)() as session:
            sessions.append(session)
            yield session

    # The route's limiter, observed at the moment it is called, then run for real.
    seen: dict = {}
    real_rate_limit = jobs_routes.rate_limit

    async def observed_rate_limit(request, *, zone, identifier):
        seen["zone"] = zone
        seen["sessions"] = len(sessions)
        seen["in_transaction"] = [s.in_transaction() for s in sessions]
        try:
            await real_rate_limit(request, zone=zone, identifier=identifier)
        except asyncio.CancelledError:
            seen["cancelled"] = True  # the route's bound gave up on the stalled Redis
            raise

    monkeypatch.setattr(jobs_routes, "rate_limit", observed_rate_limit)
    monkeypatch.setitem(app.dependency_overrides, get_db, capturing_get_db)
    good = rate_limit_module._redis_client
    with _blackhole() as port:
        stalled = aioredis.from_url(f"redis://127.0.0.1:{port}/0")
        rate_limit_module._redis_client = stalled
        try:
            started = time.monotonic()
            resp = await client.get(
                URL, params={"start": start.isoformat(), "end": end.isoformat()},
                headers={"Authorization": f"Bearer {starter_token}"},
            )
            elapsed = time.monotonic() - started
            # The per-account check (R1a) meets the stall first and pauses this client.
            paused = rate_limit_module._redis_down[0] is stalled
        finally:
            rate_limit_module._redis_client = good
            await stalled.aclose()
    assert seen.get("zone") == "dashboard_read", seen
    assert seen["sessions"] == 1, seen  # auth and the RLS bind share one session
    assert seen["in_transaction"] == [False], seen
    assert seen.get("cancelled") is True or paused, seen  # the limiter really stalled
    assert resp.status_code == 200, resp.text
    assert resp.json() == {"count": 3}
    assert elapsed < 3.0, elapsed


def test_the_count_has_its_own_zone_that_fails_open():
    # The package re-exports the rate_limit function under the module's name.
    rate_limit_module = importlib.import_module("src.api.middleware.rate_limit")

    assert rate_limit_module._ZONES["dashboard_read"] == (120, 60)
    assert "dashboard_read" not in rate_limit_module._FALLBACK_ZONES  # a read buys nothing


async def test_requires_auth(client: AsyncClient):
    start, end = _window()
    resp = await client.get(URL, params={"start": start.isoformat(), "end": end.isoformat()})
    assert resp.status_code == 401
