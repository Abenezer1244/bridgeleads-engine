"""Shared fixtures for BridgeLeads test suite.

All fixtures use real infrastructure (Postgres, Redis) — no mocks.
The suite connects ONLY to TEST_DATABASE_URL; the guard below makes a non-test
(e.g. production) database connection impossible, so production data is never
touched even if a shared/synced .env's DATABASE_URL points at prod.
"""
# ─── TEST DATABASE SAFETY GUARD (must run before ANY src.* / main import) ────
# (Its only src import is src.db_safety, which is dependency-free by design.)
# enforce_test_database() validates TEST_DATABASE_URL, pins DATABASE_URL,
# DATABASE_URL_SYNC and DATABASE_URL_MIGRATE to it, refuses the libpq variables
# that reroute a DSN, and forces ENVIRONMENT="test" — BEFORE src.config.
# settings (and therefore the DB engine in src.db.session) read the environment.
# This is the root-cause fix for the 2026-06-29 production-data wipe: it makes it
# impossible for the suite to connect to a non-test database no matter what a
# synced .env's DATABASE_URL points at. It also subsumes the old requirement
# (declare ENVIRONMENT=test before settings import) that crypto._build_fernet()
# relies on when the suite runs with no FIELD_ENCRYPTION_KEY.
from tests._db_safety import assert_engine_is_test, enforce_test_database

enforce_test_database()

# ─── TEST REDIS SAFETY GUARD (same rule: before ANY src.* / main import) ─────
# The one Redis this suite may FLUSHDB. Kept as a constant so that no test which
# repoints settings.REDIS_URL can change what gets flushed.
from tests._redis_safety import enforce_test_redis

TEST_REDIS_URL = enforce_test_redis()

import json
import os
import uuid

os.environ["PUBLIC_API_ALLOWED_ACCOUNTS"] = "*"  # the rollout list; its own tests narrow it

import pytest
import pytest_asyncio
import redis as sync_redis
from httpx import ASGITransport, AsyncClient
from main import app
from sqlalchemy import delete
from sqlalchemy import text as sa_text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

import src.db.session as _db_session
from src.api.auth import create_secure_token, hash_password
from src.config import settings
from src.db.models import (
    CountyConnector,
    Job,
    JobLog,
    PropertyListMembership,
    Result,
    ScraperConfig,
    User,
)


def pytest_configure(config):
    """Final import-time belt: once settings + the module engine exist, confirm
    the live engine really resolved to the validated test DB before any test (or
    its destructive teardown) runs. enforce_test_database() above already pinned
    the env; this catches any path that rebuilt the engine from another source."""
    assert_engine_is_test(str(_db_session.async_engine.url))
    if settings.REDIS_URL != TEST_REDIS_URL:
        raise SystemExit("settings.REDIS_URL is not the validated TEST_REDIS_URL")


# ─── Event loop scope ─────────────────────────────────────────────────────────
# pytest-asyncio 1.x REMOVED support for redefining the `event_loop` fixture (it
# raised "Event loop is closed" once the override was ignored). Instead, loop
# scope is configured in pyproject: asyncio_default_fixture_loop_scope = "session"
# AND asyncio_default_test_loop_scope = "session" — so every async fixture AND
# test body run in the SAME session loop, which is what the session-scoped engine
# fixture below and the per-test `db` sessions require.


# ─── Test engine override ─────────────────────────────────────────────────────

@pytest_asyncio.fixture(scope="session", autouse=True)
async def _setup_test_engine():
    """Replace the module-level pooled engine with NullPool for test isolation.

    The production engine uses a connection pool whose connections are bound to
    the event loop that first used them. With function-scoped async fixtures each
    test runs in a new loop, causing 'Future attached to a different loop' errors.

    NullPool creates a fresh, independent connection for every AsyncSessionLocal()
    call and closes it immediately afterwards — zero pool state carried between
    tests.
    """
    engine = create_async_engine(settings.DATABASE_URL, poolclass=NullPool)
    # the production engine's lock bound, so every API test runs with it
    _db_session.install_lock_timeout(engine, settings.API_DB_LOCK_TIMEOUT_MS)
    _db_session.async_engine = engine
    # /ready's engine carries no bound in production either
    readiness = create_async_engine(settings.DATABASE_URL, poolclass=NullPool)
    _db_session.readiness_engine = readiness
    _db_session.AsyncSessionLocal = async_sessionmaker(
        engine, class_=AsyncSession, expire_on_commit=False
    )
    yield
    await engine.dispose()
    await readiness.dispose()


@pytest_asyncio.fixture
async def api_lock_timeout():
    """Give the app's request sessions the API's per-connection lock_timeout.

    The engine above carries the configured bound; this installs another
    (src.db.session.install_lock_timeout, 0 = none) on an engine of its own for one
    test: ``await api_lock_timeout(ms)``. Sessions opened through AsyncSessionLocal
    afterwards, the app's and the test's, carry that session-level bound.
    """
    swapped = []

    async def _use(ms: int) -> None:
        engine = create_async_engine(settings.DATABASE_URL, poolclass=NullPool)
        _db_session.install_lock_timeout(engine, ms)
        swapped.append((engine, _db_session.async_engine, _db_session.AsyncSessionLocal))
        _db_session.async_engine = engine
        _db_session.AsyncSessionLocal = async_sessionmaker(
            engine, class_=AsyncSession, expire_on_commit=False
        )

    yield _use
    for engine, old_engine, old_maker in reversed(swapped):
        _db_session.async_engine = old_engine
        _db_session.AsyncSessionLocal = old_maker
        await engine.dispose()


# ─── Redis isolation ──────────────────────────────────────────────────────────

@pytest.fixture(autouse=True)
def _flush_redis():
    """Clear the dedicated test Redis (TEST_REDIS_URL) before every test.

    The full suite shares one Redis (rate-limit counters, brute-force lockout
    state). Without flushing, state accumulates across tests in a single CI run —
    the auth-zone rate limiter trips ("Too many requests") and stale lockout keys
    make MFA tests fail. Flushing at setup (before the test body) resets counters.

    SAFETY: FLUSHDB is destructive, so it only ever runs on the URL that
    tests/_redis_safety.py validated, never on settings.REDIS_URL. A failed flush
    fails the test: running on with stale counters is what this prevents.
    """
    with sync_redis.from_url(TEST_REDIS_URL) as r:
        r.flushdb()
    yield


# ─── Public-route cache: each test reads the database it set up ──────────────

@pytest.fixture(autouse=True)
def _fresh_public_cache():
    """/scrapers/sample and /scrapers/connectors keep a 60 s per-process cache (R1b)."""
    from src.api.routes import scrapers as _scrapers
    _scrapers._public_cache.clear()
    _scrapers._public_failed_until.clear()
    yield


# ─── King Assessor extract: off unless a test opts in ─────────────────────────

@pytest.fixture(autouse=True)
def _no_king_extract_download(monkeypatch):
    """King enrichment now consults an 18 MB county download before the tax-bill pages.

    No test may reach the network for it, and a cached file from another run must not
    silently change what an unrelated King test observes. A test of the extract itself
    re-patches `cached_extract` with a zip it builds in tmp_path (the later patch wins).
    """
    from src.scrapers.enrichment import king_condo_units, king_rpacct

    monkeypatch.setattr(king_rpacct, "cached_extract", lambda *a, **kw: None)
    # The condo unit extract (~7 MB) is consulted by the same King enrichment pass.
    monkeypatch.setattr(king_condo_units, "cached_extract", lambda *a, **kw: None)
    yield


# ─── Snohomish Assessor Roll: off unless a test opts in ──────────────────────

@pytest.fixture(autouse=True)
def _no_snohomish_roll_download(monkeypatch, tmp_path_factory):
    """Snohomish mailing now consults a 33 MB county export before answering.

    Same contract as the King extract above: no test may reach the network for it,
    and a cached index left by another run must not silently change what an
    unrelated Snohomish test observes. This bit for real — the county-GIS unreached
    tests patch `county_gis.safe_get`, but the roll resolver has its OWN http calls,
    so those tests quietly began resolving against a live 316k-row file.

    With no index the resolver reports `source_unavailable` for every parcel, which
    is the conservative answer: it is never treated as "this parcel has no mailing
    address". A test of the roll itself re-patches `_ensure_index` (the later patch
    wins).
    """
    from src.scrapers.enrichment import snohomish_assessor_roll, snohomish_owner_roll

    monkeypatch.setattr(snohomish_assessor_roll, "_ensure_index", lambda: None)
    # The owner index downloads the same export on its own schedule: same contract.
    monkeypatch.setattr(snohomish_owner_roll, "_ensure_index", lambda: None)
    # Its retry reads the published index without _ensure_index: hide this machine's copy.
    monkeypatch.setattr(snohomish_assessor_roll, "_CACHE_DIR",
                        tmp_path_factory.getbasetemp() / "no-snohomish-roll")
    yield


# ─── Database fixture ─────────────────────────────────────────────────────────

@pytest_asyncio.fixture
async def db() -> AsyncSession:
    """Yield a real async DB session, then clean up all test rows."""
    # Use the module reference so we always pick up the NullPool sessionmaker
    # installed by _setup_test_engine above, not the original pooled one.
    async with _db_session.AsyncSessionLocal() as session:
        yield session
        # Belt-and-suspenders: re-verify the live engine is a test DB IMMEDIATELY
        # before issuing destructive DELETEs. enforce_test_database() already made
        # a prod connection impossible at import; this is the last line of defence
        # right at the point of destruction.
        assert_engine_is_test(str(_db_session.async_engine.url))
        # Clean up in FK-safe order; cascade handles children
        await session.execute(delete(JobLog))
        await session.execute(delete(Result))
        await session.execute(delete(PropertyListMembership))
        await session.execute(delete(Job))
        await session.execute(delete(ScraperConfig))
        # Every user, not just one hardcoded domain.
        #
        # This used to decrypt each row and delete only those ending
        # "@test.bridgeleads.io". Three fixture factories disagree about the
        # domain they mint — this file uses @test.bridgeleads.io, the
        # notification tests use @bl.test, the analytics tests use @test.local —
        # so two thirds of the users created by the suite were never cleaned up
        # by ANY run, passing or failing. They accumulate: a scan of the audit
        # database found 134 of them, all leaked, none matching the filter.
        #
        # That is not cosmetic. Once enough pile up, every test that asserts on
        # a global shape starts failing on rows it never created — "empty
        # account all zeros", tenant isolation, "only own with unread count" —
        # and it presents as flakiness that worsens over weeks and clears if you
        # happen to recreate the database. It reproduces on a pristine checkout,
        # so it reads as a product bug and is not one.
        #
        # Deleting every user is the only rule that cannot drift from the
        # fixtures, because it does not name them. It is safe by construction:
        # assert_engine_is_test above has already refused to run anywhere but a
        # test database, and a row in a test database IS fixture data. The
        # previous per-test policy was already "delete every user this filter
        # can see", so this widens the filter rather than changing the contract.
        #
        # It also stops the teardown reading `u.email` at all, which matters:
        # that attribute DECRYPTS, so one row whose ciphertext no longer matches
        # the current key raised inside the teardown and aborted the cleanup for
        # the whole run — the failure mode that hides this bug behind a
        # different one.
        await session.execute(delete(User))
        # Not per-user: King owner answers any King tax job in a test stores.
        await session.execute(sa_text("DELETE FROM king_parcel_owners"))
        await session.commit()


# ─── HTTP client fixture ──────────────────────────────────────────────────────

@pytest_asyncio.fixture
async def client() -> AsyncClient:
    """ASGI test client wired directly to the FastAPI app."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


# ─── Redis fixture ─────────────────────────────────────────────────────────────

@pytest.fixture
def redis_client() -> sync_redis.Redis:
    """Real Redis connection for inspecting/clearing state in tests."""
    return sync_redis.from_url(TEST_REDIS_URL, decode_responses=True)


# ─── User factories ───────────────────────────────────────────────────────────

def _test_email() -> str:
    return f"test_{uuid.uuid4().hex[:8]}@test.bridgeleads.io"


@pytest_asyncio.fixture
async def starter_user(db: AsyncSession) -> User:
    """A real starter-plan user in the DB."""
    user = User(
        id=str(uuid.uuid4()),
        email=_test_email(),
        password_hash=hash_password("TestPass123!"),
        plan="starter",
        records_used=0,
        records_limit=50,
    )
    db.add(user)
    await db.commit()
    await db.refresh(user)
    return user


@pytest_asyncio.fixture
async def business_user(db: AsyncSession) -> User:
    """A real business-plan user in the DB."""
    user = User(
        id=str(uuid.uuid4()),
        email=_test_email(),
        password_hash=hash_password("TestPass123!"),
        plan="business",
        records_used=0,
        records_limit=5000,
    )
    db.add(user)
    await db.commit()
    await db.refresh(user)
    return user


@pytest.fixture
def starter_token(starter_user: User) -> str:
    """JWT bearer token for the starter user."""
    return create_secure_token(starter_user.id)


@pytest.fixture
def business_token(business_user: User) -> str:
    """JWT bearer token for the business user."""
    return create_secure_token(business_user.id)


# ─── Scraper config factory ───────────────────────────────────────────────────

@pytest_asyncio.fixture
async def scraper_config(db: AsyncSession, starter_user: User) -> ScraperConfig:
    """A real scraper config row belonging to starter_user."""
    config = ScraperConfig(
        id=str(uuid.uuid4()),
        user_id=starter_user.id,
        name="Test Pierce Probate",
        county="pierce",
        state="WA",
        record_type="probate",
        fields=["party_name", "parcel_id"],
        enrichment=[],
        schedule={"frequency": "manual"},
        deliver={"format": "csv", "emails": []},
    )
    db.add(config)
    await db.commit()
    await db.refresh(config)
    return config


# ─── Job factory ──────────────────────────────────────────────────────────────

@pytest_asyncio.fixture
async def pending_job(db: AsyncSession, starter_user: User, scraper_config: ScraperConfig) -> Job:
    """A real pending job row."""
    job = Job(
        id=str(uuid.uuid4()),
        user_id=starter_user.id,
        scraper_config_id=scraper_config.id,
        status="pending",
        trigger="manual",
    )
    db.add(job)
    await db.commit()
    await db.refresh(job)
    return job


# ─── Connector factory ────────────────────────────────────────────────────────

@pytest_asyncio.fixture
async def connectors(db: AsyncSession):
    """Create county connectors through this; every one is deleted at teardown.

    The ``db`` teardown does not delete connectors (they are not per-user rows),
    so a test that makes its own must clean them up. Use throwaway county names.
    """
    made: list[str] = []

    async def make(county, record_types, mode, *, created_at=None, state="WA", active=True):
        c = CountyConnector(
            id=str(uuid.uuid4()), county=county, state=state, record_types=record_types,
            scraper_class="src.scrapers.base_scraper.BridgeScraper",
            scraper_mode=mode, base_url=f"https://{county}.example.gov",
            health_status="healthy", active=active,
        )
        if created_at is not None:
            c.created_at = created_at
        db.add(c)
        await db.commit()
        made.append(c.id)
        return c

    yield make
    await db.execute(delete(CountyConnector).where(CountyConnector.id.in_(made)))
    await db.commit()


# ─── The published /api/v1 contract ───────────────────────────────────────────

_JSON_TYPES = {"object": dict, "array": list, "string": str, "integer": int,
               "number": (int, float), "boolean": bool, "null": type(None)}


def _mismatch(value, schema: dict, schemas: dict, at: str = "body") -> str | None:
    """Where an answer is of another type than the published schema, has a field it lacks,
    or lacks one it requires."""
    if ref := schema.get("$ref"):
        schema = schemas[ref.rsplit("/", 1)[1]]
    if options := schema.get("anyOf"):
        found = [_mismatch(value, o, schemas, at) for o in options]
        return None if None in found else found[0]
    kind = schema.get("type")
    if kind and (not isinstance(value, _JSON_TYPES[kind])
                 or isinstance(value, bool) != (kind == "boolean")):
        return f"{at}: not {kind}"
    if "enum" in schema and value not in schema["enum"]:
        return f"{at}: not in the published list"
    if isinstance(value, dict) and "properties" in schema:
        if odd := set(value) - set(schema["properties"]) | set(schema.get("required", ())) - set(value):
            return f"{at}: {sorted(odd)}"
        inside = [(f"{at}.{k}", v, schema["properties"][k]) for k, v in value.items()]
    elif isinstance(value, list):
        inside = [(f"{at}[]", v, schema["items"]) for v in value]
    else:
        return None
    return next((m for where, v, sub in inside if (m := _mismatch(v, sub, schemas, where))), None)


@pytest.fixture(autouse=True)
def v1_answers_match_the_spec(request, monkeypatch):
    """Every answer a test_api_v1* test draws from a real route is one its spec describes:
    the status and the error code, and the fields of a success."""
    if not request.node.path.name.startswith("test_api_v1"):
        yield
        return
    from src.api.v1 import errors
    from src.api.v1.openapi import public_openapi

    spec, seen, answers = public_openapi(), set(), []
    paths, send, call = spec["paths"], errors.envelope, errors.PublicApiEdge.__call__

    def note(scope, status, code):
        # A forged website-proxy header, which no customer sends, is refused in its own way.
        if not (code == "unauthorized" and any(k == b"x-bl-bff-secret" for k, _ in scope["headers"])):
            seen.add((getattr(scope.get("route"), "path", None), scope["method"].lower(), status, code))

    def recorded(scope, status, code, *args, **kw):
        note(scope, status, code)
        return send(scope, status, code, *args, **kw)

    async def watched(self, scope, receive, send_):
        status, body = None, b""

        async def _send(message):
            nonlocal status, body
            status = message.get("status", status)
            body += message.get("body", b"")
            await send_(message)

        await call(self, scope, receive, _send)
        if scope["type"] != "http" or status is None or not (route := scope.get("route")):
            return  # an address with no route
        if status >= 400:  # also one that did not go through envelope()
            note(scope, status, json.loads(body)["error"]["code"])
        else:
            answers.append((route.path, scope["method"].lower(), status, body))

    monkeypatch.setattr(errors, "envelope", recorded)
    monkeypatch.setattr(errors.PublicApiEdge, "__call__", watched)
    yield
    for path, method, status, code in seen:
        if path is None or path.startswith("/_probe/"):  # an unknown address, or a test's own route
            continue
        if op := paths.get(path, {}).get(method):  # a wrong method matches the route, not the spec
            answer = op["responses"].get(str(status)) or op["responses"].get("default", {})
            assert code in answer.get("x-error-codes", ()), (method, path, status, code)
        else:
            assert path in paths and status == 405, (method, path, status, code)
    for path, method, status, body in answers:
        if path.startswith("/_probe/"):
            continue
        op = paths.get(path, {}).get(method)
        assert op and str(status) in op["responses"], (method, path, status)
        content = op["responses"][str(status)].get("content")
        assert bool(content) == bool(body), (method, path, status)
        if content:
            wrong = _mismatch(json.loads(body), content["application/json"]["schema"],
                              spec["components"]["schemas"])
            assert wrong is None, (method, path, status, wrong)
