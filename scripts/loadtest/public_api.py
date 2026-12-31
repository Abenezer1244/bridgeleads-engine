# ruff: noqa: S603, S607 - docker, with fixed arguments
"""Local load test of /api/v1 and customer webhooks.

    docker build -t bl-v1load:latest .          # the code under test, from the repository root
    python scripts/loadtest/public_api.py up    # options: --pool N, --concurrency N
    python scripts/loadtest/public_api.py run reads-100 --out <new file>.json
    python scripts/loadtest/public_api.py down

Scenarios:
  reads-N          N clients, each always one request in flight, for 45 s: leads, runs, scrapers,
                   usage, and other accounts' ids, which must answer 404
  creates          100 accounts create a scraper at once, each request sent twice; one key sends 40;
                   an account one county below its cap adds several
  limits           the key, account and address limits, each overrun by one burst
  hooks-burst      500 runs end at once for 50 accounts
  hooks-slow       the same, while 5 more accounts' servers never answer
  hooks-backlog    20,000 deliveries already due, for 200 accounts
  hooks-retry      200 events whose first attempt gets a 500

`up` starts a sealed stack of its own (docker-compose.public-api.yml): no internet, no published
port, its own throwaway database. There is no URL argument. The scenarios run in its `gen`
container; `run` adds each container's CPU and memory and exits 1 when a check fails.

What it cannot tell: production's capacity. One API process and one worker with a CPU each, on
one machine, with a local database and plain-HTTP customers. Compare runs with each other.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import secrets
import statistics
import subprocess
import sys
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
COMPOSE = ["docker", "compose", "-p", "bl-v1load", "-f", str(HERE / "docker-compose.public-api.yml")]
STEADY_S = 45
LEADS = 120  # per account: two pages
TICK_S = 15  # beat's dispatch-webhooks


# ── on the host ──────────────────────────────────────────────────────────────

def up(pool: int, concurrency: int) -> None:
    root = HERE.parents[1]
    secret = secrets.token_hex(32)
    image = subprocess.run(["docker", "image", "inspect", "-f", "{{.Id}}", "bl-v1load:latest"], check=True,
                           stdout=subprocess.PIPE, text=True).stdout.strip()
    env = {**os.environ, "LT_SECRET": secret, "LT_API_POOL": str(pool), "LT_WORKER_CONCURRENCY": str(concurrency),
           "LT_SETUP": f"api pool {pool}, {concurrency} webhook processes, image {image[7:19]}"}
    down()

    def compose(*args: str, **kw) -> None:
        subprocess.run([*COMPOSE, *args], check=True, env=env, **kw)

    compose("up", "-d", "--wait", "postgres", "redis")
    compose("run", "--rm", "migrate", stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    psql = ["exec", "-T", "postgres", "psql", "-U", "bl", "-d", "bl_loadtest", "-q", "-v", "ON_ERROR_STOP=1"]
    for script in ("provision_rls_roles.sql", "apply_rls_cutover_policies.sql"):
        compose(*psql, "-v", f"app_pw={secret}", "-v", f"sys_pw={secret}",
                input=(root / "scripts" / script).read_bytes(), stdout=subprocess.DEVNULL)
    compose(*psql, "-c", "UPDATE county_connectors SET health_status = 'healthy' WHERE active")
    compose(*psql, "-c", f"COMMENT ON DATABASE bl_loadtest IS '{secret}'")  # _clean asks for it
    compose("up", "-d", "api", "worker", "receiver", "gen")


def _ours() -> None:
    """Only this machine's Docker, and only a stack that this very file started."""
    def ask(*args: str) -> str:
        return subprocess.run(["docker", *args], check=True, stdout=subprocess.PIPE, text=True).stdout

    chosen = os.environ.get("DOCKER_CONTEXT")  # wins over DOCKER_HOST, as in docker itself
    host = (not chosen and os.environ.get("DOCKER_HOST")) or ask(
        "context", "inspect", "-f", "{{.Endpoints.docker.Host}}", *([chosen] if chosen else [])).strip()
    if not host.startswith(("npipe://", "unix://")):
        sys.exit("refusing: Docker is not on this machine")
    started_by = ask("ps", "-a", "--filter", "label=com.docker.compose.project=bl-v1load",
                     "--format", '{{.Label "com.docker.compose.project.config_files"}}').splitlines()
    if any(Path(p) != Path(COMPOSE[-1]) for p in started_by):
        sys.exit("refusing: another checkout started bl-v1load; take it down from there")


def down() -> None:
    _ours()
    subprocess.run([*COMPOSE, "down", "-v", "--remove-orphans"], check=True, stderr=subprocess.DEVNULL,
                   env={**os.environ, "LT_SECRET": "unused"})


def run(scenario: str, out: Path) -> None:
    _ours()
    with out.open("x"):  # never over an earlier result
        pass
    stats: dict[str, list[tuple[float, float, str]]] = {}
    watch = subprocess.Popen(["docker", "stats", "--format", "{{.Name}} {{.CPUPerc}} {{.MemUsage}}",
                              *(f"bl-v1load-{s}-1" for s in ("api", "worker", "postgres"))],
                             stdout=subprocess.PIPE, text=True, encoding="utf-8")

    def read() -> None:
        for line in watch.stdout:
            if "bl-v1load" not in line:
                continue
            name, cpu, mem = line[line.index("bl-v1load"):].split()[:3]
            if cpu != "--":
                stats.setdefault(name.split("-")[2], []).append((time.time(), float(cpu.rstrip("%")), mem))

    threading.Thread(target=read, daemon=True).start()
    done = subprocess.run([*COMPOSE, "exec", "-T", "gen", "python", "/lt/public_api.py", "inside", scenario],
                          stdout=subprocess.PIPE, env={**os.environ, "LT_SECRET": "unused"})
    watch.kill()
    if done.returncode:
        sys.exit(f"{scenario} did not finish")
    result = json.loads(done.stdout.splitlines()[-1])
    lo, hi = result.pop("window")
    result["containers"] = {}
    for name, samples in stats.items():
        inside = [s for s in samples if lo <= s[0] <= hi]
        if inside:
            cpu = [c for _, c, _ in inside]
            result["containers"][name] = {"cpu_pct_mean": round(statistics.mean(cpu), 1), "cpu_pct_max": max(cpu),
                                          "mem_last": inside[-1][2], "samples": len(cpu)}
    # without these the run proves nothing
    result["checks"]["the containers were measured"] = len(result["containers"]) == 3
    result["checks"]["the database was measured"] = result["samples"] >= (hi - lo) / 2
    out.write_text(json.dumps(result, indent=1), encoding="utf-8")
    print(json.dumps(result, indent=1))
    sys.exit(0 if all(result["checks"].values()) else 1)


# ── inside the stack ─────────────────────────────────────────────────────────

def _summary(rows: list[tuple[str, int, float]], span: float) -> dict:
    """rows: (operation, status, milliseconds)."""
    from run import pct

    def one(part):
        ms = [m for _, _, m in part]
        codes: dict[str, int] = {}
        for _, status, _ in part:
            codes[str(status)] = codes.get(str(status), 0) + 1
        return {"n": len(part), "rps": round(len(part) / span, 1), "codes": codes, "p50_ms": pct(ms, 50),
                "p95_ms": pct(ms, 95), "p99_ms": pct(ms, 99), "max_ms": max(ms)}

    return {"all": one(rows), **{op: one([r for r in rows if r[0] == op]) for op in sorted({r[0] for r in rows})}}


class Sampler(threading.Thread):
    """Once a second: database connections by who holds them, and the webhook backlog."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        import socket
        self.who = {socket.gethostbyname(s): s for s in ("api", "worker", "gen")}
        self.rows: list[dict] = []
        self.halt = threading.Event()
        self.began = time.time()

    def run(self) -> None:
        import psycopg2
        conn = psycopg2.connect("postgresql://bl:bl_loadtest_only@postgres/bl_loadtest")
        conn.autocommit = True
        cur, start = conn.cursor(), time.monotonic()
        while not self.halt.wait(1):
            cur.execute("SELECT host(client_addr), count(*) FROM pg_stat_activity WHERE client_addr IS NOT NULL GROUP BY 1")
            row = {"t": round(time.monotonic() - start, 1),
                   "conns": {self.who.get(ip, ip): n for ip, n in cur.fetchall()}}
            cur.execute("SELECT count(*), coalesce(extract(epoch FROM now() - min(next_attempt_at)), 0)::float "
                        "FROM webhook_deliveries WHERE status = 'pending' AND next_attempt_at <= now()")
            row["due"], row["oldest_due_s"] = cur.fetchone()
            self.rows.append(row)

    def report(self) -> dict:
        self.halt.set()
        self.join()
        return {"window": [self.began, time.time()], "db_conns_max": {w: max((r["conns"].get(w, 0) for r in self.rows), default=None)
                                 for w in ("api", "worker")},
                "due_max": max((r["due"] for r in self.rows), default=None),
                "oldest_due_s_max": round(max((r["oldest_due_s"] for r in self.rows), default=0), 1),
                "samples": len(self.rows)}


def _clean() -> None:
    import redis
    from sqlalchemy import text
    from src.config import settings
    from src.db.session import SyncSessionLocal

    with SyncSessionLocal() as db:
        # `up` wrote this stack's secret on the database it created; no other one has it.
        mark = db.execute(text("SELECT shobj_description(oid, 'pg_database') FROM pg_database "
                               "WHERE datname = current_database()")).scalar()
        if mark != settings.SECRET_KEY:
            sys.exit("refusing: this database was not made by `up`")
        db.execute(text("DELETE FROM users"))
        db.commit()
    redis.Redis.from_url(settings.REDIS_URL).flushdb()


def _accounts(n: int) -> list[dict]:
    """n Business accounts, each with a scraper and a finished run of LEADS leads."""
    from sqlalchemy import text
    from src.db.models import Job, ScraperConfig, User
    from src.db.session import SyncSessionLocal

    now = datetime.now(UTC)
    out = [{"k": k, "uid": str(uuid.uuid4()), "scraper": str(uuid.uuid4()), "run": str(uuid.uuid4())} for k in range(n)]
    with SyncSessionLocal() as db:
        db.add_all(User(id=a["uid"], email=f"lt-{a['uid'][:12]}@loadtest.bridgeleads.io", plan="business",
                        first_name="Load", last_name="Test", password_hash="x", records_used=0,  # noqa: S106
                        records_limit=5000) for a in out)
        db.flush()
        db.add_all(ScraperConfig(id=a["scraper"], user_id=a["uid"], name=f"LT acct{a['k']}", county="king", state="WA",
                                 record_type="probate", fields=[], enrichment=[], schedule={"frequency": "manual"},
                                 deliver={}) for a in out)
        db.flush()
        db.add_all(Job(id=a["run"], user_id=a["uid"], scraper_config_id=a["scraper"], status="done", record_count=LEADS,
                       started_at=now - timedelta(hours=1), finished_at=now - timedelta(minutes=30)) for a in out)
        db.flush()
        db.execute(text("""
            INSERT INTO results (id, job_id, user_id, party_name, property_address)
            SELECT gen_random_uuid(), j.id, j.user_id, 'ESTATE OF ' || c.name, i || ' MAIN ST'
              FROM jobs j JOIN scraper_configs c ON c.id = j.scraper_config_id, generate_series(1, :n) i"""), {"n": LEADS})
        db.commit()
        lead = dict(db.execute(text("SELECT job_id::text, min(id::text) FROM results GROUP BY 1")).all())
        db.execute(text("ANALYZE"))
        db.commit()
    for a in out:
        a["lead"] = lead[a["run"]]
    return out


async def _keys(accounts: list[dict], per_account: int = 1) -> None:
    from src.api import public_keys as pk
    from src.db.session import AsyncSessionLocal

    async with AsyncSessionLocal() as db:
        for a in accounts:
            a["keys"] = []
            for _ in range(per_account):
                _, token = await pk.mint_key(db, a["uid"], name="lt", scopes=sorted(pk.SCOPES), session_generation=0)
                a["keys"].append(token)
        await db.commit()


def _client():
    """One per customer. A hundred sharing a client queue inside it: measured, a third of the rate."""
    import httpx

    return httpx.AsyncClient(base_url="http://api:8000/api/v1", timeout=60, trust_env=False, verify=False)  # noqa: S501 - http


def _headers(token: str, ip: int, **extra: str) -> dict[str, str]:
    from run import bff_headers, ip_for

    return {**bff_headers(os.environ["BFF_SHARED_SECRET"], ip_for(ip), token), **extra}


async def reads(n: int) -> dict:
    import httpx

    accounts = _accounts(max(400, n + 200))
    await _keys(accounts)
    rows: list[tuple[str, int, float]] = []
    per_5s = [0] * (STEADY_S // 5 + 1)
    wrong: list[str] = []
    ready = accounts.copy()  # each account is used for up to 100 requests, so no limit is met
    lags: list[float] = []
    sampler = Sampler()

    async def lag() -> None:
        while True:
            t = time.perf_counter()
            await asyncio.sleep(0.02)
            lags.append((time.perf_counter() - t - 0.02) * 1000)

    async def client_loop(end: float, rng: random.Random) -> None:
        async with _client() as client:
            await requests(client, end, rng)

    async def requests(client, end: float, rng: random.Random) -> None:
        while time.perf_counter() < end:
            if not ready:
                raise SystemExit("ran out of accounts: seed more")
            a = ready.pop()
            other = accounts[(a["k"] + 1) % len(accounts)]
            headers, cursor = _headers(a["keys"][0], a["k"]), None
            for _ in range(100):
                if time.perf_counter() >= end:
                    return
                op = rng.choices(("leads", "lead", "runs", "run", "scrapers", "usage", "foreign"),
                                 (35, 15, 10, 15, 10, 5, 10))[0]
                path = {"leads": "/leads", "lead": f"/leads/{a['lead']}", "runs": "/runs", "run": f"/runs/{a['run']}",
                        "scrapers": "/scrapers", "usage": "/usage",
                        "foreign": rng.choice((f"/leads/{other['lead']}", f"/runs/{other['run']}"))}[op]
                params = {"limit": 100, **({"cursor": cursor} if cursor else {})} if op == "leads" else None
                t = time.perf_counter()
                try:
                    r = await client.get(path, params=params, headers=headers)
                except httpx.HTTPError as exc:
                    rows.append((op, type(exc).__name__, round((time.perf_counter() - t) * 1000, 1)))
                    continue
                rows.append((op, r.status_code, round((time.perf_counter() - t) * 1000, 1)))
                per_5s[min(int((time.perf_counter() - end + STEADY_S) // 5), len(per_5s) - 1)] += 1
                if op == "foreign":
                    ok = r.status_code in (404, 429, 503) and other["run"] not in r.text
                elif r.status_code != 200:
                    continue
                else:
                    body = r.json()
                    items = body.get("data", [body])
                    if op == "leads":
                        cursor = body["next_cursor"]
                        ok = bool(items) and {(x["run_id"], x["scraper_id"]) for x in items} == {(a["run"], a["scraper"])}
                    elif op == "lead":
                        ok = (body["id"], body["run_id"]) == (a["lead"], a["run"])
                    elif op in ("runs", "run"):
                        ok = [(x["id"], x["scraper_id"]) for x in items] == [(a["run"], a["scraper"])]
                    else:
                        ok = op == "usage" or [x["id"] for x in items] == [a["scraper"]]
                if not ok:
                    wrong.append(f"{op} for account {a['k']}")

    sampler.start()
    task = asyncio.create_task(lag())
    cpu, start = time.process_time(), time.perf_counter()
    await asyncio.gather(*(client_loop(start + STEADY_S, random.Random(i)) for i in range(n)))
    span = time.perf_counter() - start
    task.cancel()
    async with _client() as client:
        after = await client.get("/me", headers=_headers(ready[0]["keys"][0], ready[0]["k"]))
    from run import pct

    good = sum(1 for op, s, _ in rows if s == (404 if op == "foreign" else 200))
    ops = _summary(rows, span)
    return {"clients": n, "ops": ops, "errors_pct": round(100 * (1 - good / len(rows)), 2),
            "wrong_samples": wrong[:5], "rps_by_5s": [round(c / 5, 1) for c in per_5s[:-1]], "gen_cpu_pct": round(100 * (time.process_time() - cpu) / span, 1),
            "gen_lag_p99_ms": round(pct(lags, 99), 1), **sampler.report(),
            "checks": {"every body was the caller's own": not wrong, "errors under 1%": good / len(rows) > 0.99,
                       "p95 under 2 s": ops["all"]["p95_ms"] < 2000, "p99 under 5 s": ops["all"]["p99_ms"] < 5000,
                       "answers normally afterwards": after.status_code == 200}}


async def _burst(calls: list) -> list:
    """Every call at once: [(status, body, headers, ms)] in order."""
    async def one(method, path, headers, body):
        async with _client() as client:
            t = time.perf_counter()
            r = await client.request(method, path, headers=headers, json=body)
        return r.status_code, r.json(), r.headers, round((time.perf_counter() - t) * 1000, 1)

    return await asyncio.gather(*(one(*c) for c in calls))


def _tally(results: list) -> dict[int, int]:
    return {s: [r[0] for r in results].count(s) for s in sorted({r[0] for r in results})}


async def creates() -> dict:
    from sqlalchemy import text
    from src.db.session import SyncSessionLocal

    accounts = _accounts(102)
    await _keys(accounts)
    many, one, capped = accounts[:100], accounts[100], accounts[101]
    with SyncSessionLocal() as db:
        free = db.execute(text(  # one live county and record type for each county but king
            "SELECT DISTINCT ON (county) county, record_types ->> 0 FROM county_connectors "
            "WHERE active AND state = 'wa' AND county <> 'king' ORDER BY county")).all()
        db.execute(text("""INSERT INTO scraper_configs (id, user_id, name, county, state, record_type, fields, enrichment,
                                                        schedule, deliver)
            SELECT gen_random_uuid(), user_id, 'LT ' || c, c, 'WA', 'probate', fields, enrichment, schedule, deliver
              FROM scraper_configs, unnest(CAST(:c AS text[])) c WHERE id = :s"""),
                   {"c": [f"used-{i}" for i in range(8)], "s": capped["scraper"]})
        db.commit()

    def post(a, key, county="king", record_type="probate"):
        return ("POST", "/scrapers", _headers(a["keys"][0], a["k"], **{"Idempotency-Key": key}),
                {"name": "made under load", "county": county, "state": "WA", "record_type": record_type})

    def made(a) -> int:
        with SyncSessionLocal() as db:
            return db.execute(text("SELECT count(*) FROM scraper_configs WHERE user_id = :u AND name = 'made under load'"),
                              {"u": a["uid"]}).scalar()

    sampler = Sampler()
    sampler.start()
    began = time.monotonic()
    pairs = await _burst([c for a in many for c in [post(a, uuid.uuid4().hex)] * 2])
    span = time.monotonic() - began
    flood = await _burst([post(one, uuid.uuid4().hex) for _ in range(40)])
    # 9 of its 10 counties are used; the new ones race for the last place
    race = await _burst([post(capped, uuid.uuid4().hex, county, kind) for county, kind in free])
    same = all(sorted((a[0], b[0])) == [200, 201] and a[1]["id"] == b[1]["id"]
               for a, b in zip(pairs[::2], pairs[1::2], strict=True))
    return {"pairs": _tally(pairs), "one_key_40": _tally(flood), "last_county": _tally(race),
            "pairs_ms": _summary([("create", r[0], r[3]) for r in pairs], span)["create"], **sampler.report(),
            "checks": {"each pair made one scraper": same and all(made(a) == 1 for a in many),
                       "one key made exactly 10": _tally(flood) == {201: 10, 429: 30} and made(one) == 10,
                       "the plan's county limit held": len(free) > 2 and _tally(race) == {201: 1, 402: len(free) - 1} and made(capped) == 1}}


async def limits() -> dict:
    accounts = _accounts(9)
    await _keys(accounts, 4)
    by_key, by_account, by_address = accounts[0], accounts[1], accounts[2:]
    out, checks, sampler = {}, {}, Sampler()
    sampler.start()
    for name, calls, allowed in (
        ("one key", [(by_key["keys"][0], 1)] * 200, 120),
        ("one account, 4 keys", [(k, 100 + i) for i, k in enumerate(by_account["keys"]) for _ in range(100)], 300),
        ("one address, 7 accounts", [(a["keys"][0], 7) for a in by_address for _ in range(100)], 600)):
        t = time.monotonic()
        results = await _burst([("GET", "/me", _headers(k, ip), None) for k, ip in calls])
        tally, took = _tally(results), time.monotonic() - t
        told = all(int(r[2].get("retry-after", 0)) > 0 for r in results if r[0] == 429)
        out[name] = {"sent": len(calls), "answers": tally, "took_s": round(took, 1)}
        checks[f"{name}: exactly {allowed} let through"] = (
            took < 50 and tally == {200: allowed, 429: len(calls) - allowed})
        checks[f"{name}: every 429 says when to retry"] = told
    await asyncio.sleep(61)
    async with _client() as client:
        again = await client.get("/me", headers=_headers(by_key["keys"][0], 1))
    checks["let through again after a minute"] = again.status_code == 200
    return {**out, **sampler.report(), "checks": checks}


def _hook_accounts(n: int, events: int, mode: str) -> list[dict]:
    """n accounts with one endpoint each and `events` runs that have not ended yet."""
    from src.db.models import Job, ScraperConfig, User, WebhookEndpoint
    from src.db.session import SyncSessionLocal
    from src.utils import webhooks as wh

    out = []
    with SyncSessionLocal() as db:
        for _ in range(n):
            uid = str(uuid.uuid4())
            db.add(User(id=uid, email=f"lt-{uid[:12]}@loadtest.bridgeleads.io", plan="business", first_name="Load",
                        last_name="Test", password_hash="x", records_used=0, records_limit=5000))  # noqa: S106
            db.flush()
            db.add(WebhookEndpoint(id=str(uuid.uuid4()), user_id=uid, url=f"http://receiver:9000/{mode}/{uid}",
                                   event_types=["run.completed"], secret=wh.new_secret(),
                                   enabled=True, verified_at=datetime.now(UTC)))
            configs = [str(uuid.uuid4()) for _ in range(events)]
            db.add_all(ScraperConfig(id=c, user_id=uid, name=f"LT {i}", county="king", state="WA", record_type="probate",
                                     fields=[], enrichment=[], schedule={"frequency": "manual"}, deliver={})
                       for i, c in enumerate(configs))
            db.flush()
            db.add_all(Job(id=str(uuid.uuid4()), user_id=uid, scraper_config_id=c, status="scraping") for c in configs)
            out.append({"uid": uid, "mode": mode})
        db.commit()
    return out


class Beat(threading.Thread):
    """The dispatcher at beat's pace; the first tick comes half an interval in."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.ticks_ms: list[float] = []
        self.halt = threading.Event()

    def run(self) -> None:
        from src.workers.webhooks import dispatch_webhooks

        wait = TICK_S / 2
        while not self.halt.wait(wait):
            t = time.perf_counter()
            dispatch_webhooks()
            self.ticks_ms.append(round((time.perf_counter() - t) * 1000, 1))
            wait = TICK_S


def _sql(statement: str, **params) -> list:
    from sqlalchemy import text
    from src.db.session import SyncSessionLocal

    with SyncSessionLocal() as db:
        rows = db.execute(text(statement), params)
        out = rows.all() if rows.returns_rows else []
        db.commit()
        return out


def _owed(uids: list[str], mode: str) -> list[tuple[str, str]]:
    """What the customers' server should have been sent: (path, event), as it logs them."""
    from src.utils import webhooks as wh

    return sorted((f"/{mode}/{u}", wh.event_public_id(e)) for u, e in _sql(
        "SELECT user_id::text, id FROM webhook_events WHERE user_id = ANY(CAST(:u AS uuid[]))", u=uids))


def _seen() -> list[dict]:
    import httpx

    return httpx.get("http://receiver:9000/seen", trust_env=False, timeout=30).json()


def _hooks(cohorts: list[tuple[int, int, str]], watch: str, limit_s: float) -> tuple[dict, list[dict], list[dict]]:
    """End every run at once, then wait until the `watch` cohort is delivered."""
    from run import pct

    accounts = [a for c in cohorts for a in _hook_accounts(*c)]
    watched = [a["uid"] for a in accounts if a["mode"] == watch]
    want = sum(n * events for n, events, mode in cohorts if mode == watch)
    sampler, beat = Sampler(), Beat()
    sampler.start()
    beat.start()
    start = time.monotonic()
    _sql("UPDATE jobs SET status = 'done', record_count = 3, finished_at = now()")
    delivered = "SELECT count(*) FROM webhook_deliveries WHERE status = 'delivered' AND user_id = ANY(CAST(:u AS uuid[]))"
    while (got := _sql(delivered, u=watched)[0][0]) < want and time.monotonic() - start < limit_s:
        time.sleep(1)
    took = time.monotonic() - start
    beat.halt.set()
    beat.join()
    waits = [float(r[0]) for r in _sql(
        "SELECT extract(epoch FROM d.delivered_at - e.created_at) FROM webhook_deliveries d "
        "JOIN webhook_events e ON e.id = d.event_id WHERE d.status = 'delivered' AND d.user_id = ANY(CAST(:u AS uuid[]))",
        u=watched)]
    events = _sql("SELECT count(*) FROM webhook_events")[0][0]
    seen = _seen()
    mine = {a["uid"] for a in accounts}
    seen = [s for s in seen if s["path"].split("/")[2] in mine]  # earlier scenarios' arrivals are not ours
    ok = [(s["path"], s["event"]) for s in seen if s["status"] == 200]
    result = {"cohorts": cohorts, "events_recorded": events, "delivered": got, "of": want, "took_s": round(took, 1),
              "per_s": round(got / took, 1), "wait_s": {p: round(pct(waits, p) or 0, 1) for p in (50, 95, 99, 100)},
              "ticks_ms": beat.ticks_ms, "attempts_seen": len(seen), "repeats_after_success": len(ok) - len(set(ok)),
              **sampler.report(),
              "checks": {"every ended run recorded an event": events == sum(n * e for n, e, _ in cohorts),
                         "all delivered": got == want,
                         "each event reached its own customer once": sorted(ok) == _owed(watched, watch)}}
    return result, seen, accounts


def hooks_burst() -> dict:
    result, _, _ = _hooks([(50, 10, "fast")], "fast", 180)
    result["checks"]["95% within a minute"] = result["wait_s"][95] <= 60
    return result


def hooks_slow() -> dict:
    result, _, accounts = _hooks([(50, 10, "fast"), (5, 10, "hang")], "fast", 180)
    result["checks"]["95% within a minute"] = result["wait_s"][95] <= 60
    time.sleep(35)  # each finished send starts the next: the slow ones go on alone
    # only this run's five; the receiver remembers earlier runs
    hanging = dict(_sql("SELECT '/hang/' || user_id, id::text FROM webhook_endpoints "
                        "WHERE user_id::text = ANY(:u)", u=[a["uid"] for a in accounts if a["mode"] == "hang"]))
    first, sent = {}, sorted((s["at"], s["path"]) for s in _seen() if s["path"] in hanging)
    for at, path in sent:
        first.setdefault(path, at)
    known = max(first.values(), default=0) + 11  # the last first attempt has timed out: all are marked
    alone = [at for at, _ in sent if at > known]
    gaps = [b - a for a, b in zip(alone, alone[1:], strict=False)]
    result["slow"] = {"attempts": len(sent), "after_all_were_marked": len(alone),
                      "gaps_s": [round(g, 1) for g in gaps]}
    late = {r[0] for r in _sql("SELECT DISTINCT e.id::text FROM webhook_endpoints e JOIN webhook_deliveries d "
                               "ON d.endpoint_id = e.id AND d.last_error = 'timeout' WHERE e.slow_until > now()")}
    result["checks"] |= {"each of the 5 was tried, timed out and was marked":
                             len(hanging) == 5 and set(first) == set(hanging) and late == set(hanging.values()),
                         "then one slow delivery at a time, and never none": len(gaps) >= 2 and all(9 < g < 16 for g in gaps)}
    return result


def hooks_retry() -> dict:
    result, seen, _ = _hooks([(50, 4, "flaky")], "flaky", 180)
    tries: dict[tuple[str, str], list[float]] = {}
    for s in seen:
        tries.setdefault((s["path"], s["event"]), []).append(s["at"])
    gaps = [t[1] - t[0] for t in tries.values() if len(t) == 2]
    if gaps:
        result["retry_gap_s"] = {"min": round(min(gaps), 1), "median": round(statistics.median(gaps), 1), "max": round(max(gaps), 1)}
    result["checks"]["two attempts each"] = len(gaps) == len(tries) == result["of"]
    result["checks"]["no retry before its wait (30 s, less 20%)"] = min(gaps, default=0) >= 24
    return result


def hooks_backlog() -> dict:
    """Not drained: how the dispatcher and the sending rate hold up while 20,000 wait."""
    _hook_accounts(200, 0, "fast")
    _sql("""WITH e AS (INSERT INTO webhook_events (id, user_id, type, source_id, data, created_at, fanned_out_at)
                SELECT gen_random_uuid(), user_id, 'run.completed', gen_random_uuid(), '{}', now(), now()
                  FROM webhook_endpoints, generate_series(1, 100) RETURNING id, user_id)
            INSERT INTO webhook_deliveries (id, user_id, event_id, endpoint_id)
            SELECT gen_random_uuid(), e.user_id, e.id, w.id FROM e JOIN webhook_endpoints w USING (user_id)""")
    _sql("ANALYZE webhook_deliveries")
    sampler, beat = Sampler(), Beat()
    sampler.start()
    beat.start()
    time.sleep(TICK_S / 2)
    count = "SELECT count(*), count(DISTINCT user_id) FROM webhook_deliveries WHERE status = 'delivered'"
    before, start = _sql(count)[0][0], time.monotonic()
    time.sleep(60)
    after, served = _sql(count)[0]
    rate = (after - before) / (time.monotonic() - start)
    beat.halt.set()
    beat.join()
    left = _sql("SELECT count(*) FROM webhook_deliveries WHERE status IN ('pending', 'sending')")[0][0]
    return {"due_at_start": 20000, "per_s": round(rate, 1), "accounts_served": served, "ticks_ms": beat.ticks_ms,
            "left": left, "hours_to_drain": round(left / rate / 3600, 1) if rate else None, **sampler.report(),
            "checks": {"it drains": rate > 0, "every account got a turn": served == 200,
                       "a tick takes under 5 s": max(beat.ticks_ms) < 5000}}


def inside(scenario: str) -> None:
    from public_api_worker import refuse_unless_sealed

    if scenario.startswith("reads-"):
        n = int(scenario.removeprefix("reads-"))
        go = lambda: asyncio.run(reads(n))  # noqa: E731
    elif scenario in ("creates", "limits"):
        go = lambda: asyncio.run({"creates": creates, "limits": limits}[scenario]())  # noqa: E731
    else:
        go = {"hooks-burst": hooks_burst, "hooks-slow": hooks_slow, "hooks-retry": hooks_retry,
              "hooks-backlog": hooks_backlog}[scenario]
    refuse_unless_sealed()
    _clean()  # only once the scenario is known
    print(json.dumps({"scenario": scenario, "setup": os.environ["LT_SETUP"], **go()}))


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=("up", "run", "down", "inside"))
    ap.add_argument("scenario", nargs="?")
    ap.add_argument("--out", type=Path)
    ap.add_argument("--pool", type=int, default=0, help="API_DB_CONNECTIONS_PER_PROCESS")
    ap.add_argument("--concurrency", type=int, default=4, help="the webhook worker's processes")
    args = ap.parse_args()
    if args.command == "up":
        up(args.pool, args.concurrency)
    elif args.command == "down":
        down()
    elif not args.scenario or (args.command == "run" and not args.out):
        ap.error("name a scenario, and --out for run")
    elif args.command == "run":
        run(args.scenario, args.out)
    else:
        inside(args.scenario)
