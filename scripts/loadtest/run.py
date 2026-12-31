"""Local load harness for BridgeLeads (asyncio + httpx, no extra dependency).

Runs against the local load stack (scripts/loadtest/docker-compose.loadtest.yml) or the
one approved staging target. There is no URL argument: scripts/loadtest/target.py decides,
and refuses staging until a target is pinned there in a reviewed commit.

Every virtual user sends its own client IP through the BFF assertion headers
(X-BL-BFF-Secret + X-BL-Client-IP), exactly as Vercel-proxied production traffic
is keyed, so the per-IP auth limiter treats them as distinct people.

    python scripts/loadtest/run.py --scenario all --out docs/loadtest/baseline
    python scripts/loadtest/run.py --scenario all --out docs/loadtest/baseline --check-artifacts

Each scenario writes <out>/<scenario>.json: every request (op, status, ms, start
offset) plus the ids of the accounts it created, and a summary block.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import json
import math
import os
import random
import statistics
import sys
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlparse

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))  # shards run with -I
import target  # noqa: E402

SCENARIOS = ["signup-10", "signup-25", "signup-50", "signup-100", "signup-burst", "mix", "jobs-one-user"]
TIERS = (100, 150, 250, 300, 500, 1000)  # 150: bracket for one replica; 300 = 100 per process at 3
TRAFFIC = [f"traffic-{n}" for n in TIERS]
ISOLATION = ["isolation-100", "isolation-250"]  # tenant isolation under load (isolation.py)
FAULTS = ["fault-redis", "fault-postgres", "fault-exhaust", "fault-lock"]  # failure recovery (failures.py)
DASHBOARD_GETS = ["/auth/me", "/jobs", "/scrapers", "/analytics/summary", "/notifications"]
PG_DSN = target.LOCAL_PG_DSN  # the local stack's: docker telemetry, isolation and faults are local only
# per-run throwaway, never stored; generator shards inherit the parent's through their environment
PASSWORD = os.environ.get("LOADTEST_SHARD_PASSWORD") or "Lt-" + uuid.uuid4().hex[:20] + "!9"


class Recorder:
    def __init__(self) -> None:
        self.t0 = time.perf_counter()
        self.rows: list[dict] = []

    async def call(self, client: httpx.AsyncClient, op: str, method: str, path: str, *,
                   extra: dict | None = None, **kw) -> httpx.Response | None:
        start = time.perf_counter()
        try:
            resp = await client.request(method, path, **kw)
            status = resp.status_code
            if status == 503:  # keep the reason: "503:auth-busy" is an expected refusal, others are not
                try:
                    body = resp.json()
                except ValueError:
                    body = None
                if isinstance(body, dict):
                    status = f"503:{body.get('detail')}"
        except httpx.HTTPError as exc:  # timeouts and resets are results, not crashes
            resp, status = None, f"EXC:{type(exc).__name__}"
        row = {
            "op": op,
            "status": status,
            "ms": round((time.perf_counter() - start) * 1000, 1),
            "t": round(start - self.t0, 3),
        }
        if op == "dashboard":
            row["path"] = path
        if resp is not None and resp.status_code == 503:  # 3 = lock wait ran out, 30 = database gone
            row["retry_after"] = resp.headers.get("retry-after")
        row.update(extra or {})
        self.rows.append(row)
        return resp


def bff_headers(secret: str, ip: str, token: str | None = None) -> dict[str, str]:
    h = {"X-BL-BFF-Secret": secret, "X-BL-Client-IP": ip}
    if token:
        h["Authorization"] = f"Bearer {token}"
    return h


def ip_for(n: int) -> str:
    """A distinct 10.x.y.z per n (no .0 octets), so no two virtual users share an IP."""
    n, z = divmod(n, 254)
    n, y = divmod(n, 254)
    return f"10.{n % 254 + 1}.{y + 1}.{z + 1}"


def jwt_sub(token: str) -> str:
    payload = token.split(".")[1]
    return json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))["sub"]


def email_for(run_id: str, tag: str, i: int) -> str:
    return f"lt-{run_id}-{tag}-{i}@loadtest.bridgeleads.io"


async def signup(rec: Recorder, client, secret, run_id, tag, i, op="signup",
                 ip: str | None = None, extra: dict | None = None) -> tuple[str | None, str | None, str | None]:
    """(access token, user id, refresh token), or Nones when the signup was not created."""
    body = {"email": email_for(run_id, tag, i), "password": PASSWORD,
            "first_name": "Load", "last_name": f"Test{i}"}
    resp = await rec.call(client, op, "POST", "/auth/register", json=body, extra=extra,
                          headers=bff_headers(secret, ip or ip_for(hash((run_id, tag, i)) & 0xFFFFFF)))
    if resp is not None and resp.status_code == 201:
        token = resp.json()["access_token"]
        return token, jwt_sub(token), resp.json()["refresh_token"]
    return None, None, None


async def probe_loop(rec: Recorder, client, stop: asyncio.Event) -> None:
    """GET /health every 50 ms: its latency is the event-loop stall felt by everyone."""
    while not stop.is_set():
        await rec.call(client, "health-probe", "GET", "/health")
        await asyncio.sleep(0.05)


async def sample_resources(stop: asyncio.Event, out: list[dict]) -> None:
    """API container CPU/memory (docker stats) and open Postgres connections, about every 2 s.
    Best effort: a missing docker CLI or database just leaves the samples empty."""
    import psycopg2  # local import: only the sampler needs it

    dsn = PG_DSN
    t0 = time.perf_counter()
    while not stop.is_set():
        row: dict = {"t": round(time.perf_counter() - t0, 1)}
        try:
            proc = await asyncio.create_subprocess_exec(
                "docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}",
                "bl-loadtest-api-1", "bl-loadtest-postgres-1",
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
            for line in (await proc.communicate())[0].decode().strip().splitlines():
                name, cpu, mem = line.split("|")
                key = "api" if name.endswith("api-1") else "pg"
                row[f"{key}_cpu_pct"] = float(cpu.rstrip("%"))
                row[f"{key}_mem"] = mem.split("/")[0].strip()
            row["ts_docker"] = time.perf_counter()
        except (OSError, ValueError):
            pass
        try:
            def pg_count() -> int:
                with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
                    cur.execute("SELECT count(*) FROM pg_stat_activity WHERE datname = 'bl_loadtest' "
                                "AND application_name <> 'bl-loadtest-lock'")
                    return cur.fetchone()[0] - 1  # minus this probe's own connection
            row["pg_conns"] = await asyncio.to_thread(pg_count)
            row["ts_pg"] = time.perf_counter()
        except Exception:  # noqa: BLE001 - sampling must never break a load run
            pass
        if len(row) > 1:  # keep only rows with at least one real reading
            out.append(row)
        await asyncio.sleep(1)


async def seed_users(client, secret, run_id, tag, n) -> list[tuple[str, str]]:
    """Accounts the measured phase logs in / reads as. Created before timing starts."""
    rec = Recorder()
    sem = asyncio.Semaphore(4)

    async def one(i):
        async with sem:
            return await signup(rec, client, secret, run_id, tag, i, op="seed")

    out = await asyncio.gather(*(one(i) for i in range(n)))
    ok = [(t, uid) for t, uid, _ in out if t]
    if len(ok) != n:
        raise SystemExit(f"seeding {tag} failed: {len(ok)}/{n} ({[r['status'] for r in rec.rows if r['status'] != 201][:5]})")
    return ok


async def scenario_signups(client, secret, n: int, burst_s: float) -> dict:
    """n signups released together (burst_s=0) or spread over burst_s seconds."""
    run_id = uuid.uuid4().hex[:8]
    rec, stop, gate = Recorder(), asyncio.Event(), asyncio.Event()

    async def user(i):
        await gate.wait()
        if burst_s:
            await asyncio.sleep(random.uniform(0, burst_s))
        return await signup(rec, client, secret, run_id, "s", i)

    probe = asyncio.create_task(probe_loop(rec, client, stop))
    tasks = [asyncio.create_task(user(i)) for i in range(n)]
    await asyncio.sleep(0.2)
    gate.set()
    results = await asyncio.gather(*tasks)
    stop.set()
    await probe
    return {"run_id": run_id, "requested": n, "created_user_ids": [u for _, u, _ in results if u], "rows": rec.rows}


async def scenario_mix(client, secret) -> dict:
    """100 signups + 50 logins at the same instant while 100 users keep loading the dashboard."""
    run_id = uuid.uuid4().hex[:8]
    login_users = await seed_users(client, secret, run_id, "login", 50)
    readers = await seed_users(client, secret, run_id, "reader", 100)
    rec, stop, gate = Recorder(), asyncio.Event(), asyncio.Event()

    async def signer(i):
        await gate.wait()
        return await signup(rec, client, secret, run_id, "s", i)

    async def login(i):
        await gate.wait()
        await rec.call(client, "login", "POST", "/auth/login",
                       json={"email": email_for(run_id, "login", i), "password": PASSWORD},
                       headers=bff_headers(secret, ip_for(200000 + i)))

    async def reader(i, token):
        await gate.wait()
        while not stop.is_set():
            for path in DASHBOARD_GETS:
                await rec.call(client, "dashboard", "GET", path, headers=bff_headers(secret, ip_for(300000 + i), token))
            await asyncio.sleep(random.uniform(0.5, 1.5))  # a person reading, not a hot loop

    probe = asyncio.create_task(probe_loop(rec, client, stop))
    read_tasks = [asyncio.create_task(reader(i, t)) for i, (t, _) in enumerate(readers)]
    sign_tasks = [asyncio.create_task(signer(i)) for i in range(100)]
    login_tasks = [asyncio.create_task(login(i)) for i in range(50)]
    await asyncio.sleep(0.2)
    gate.set()
    results = await asyncio.gather(*sign_tasks)
    await asyncio.gather(*login_tasks)
    await asyncio.sleep(2)  # let readers observe the tail after the burst
    stop.set()
    await asyncio.gather(probe, *read_tasks)
    return {"run_id": run_id, "requested": 100, "created_user_ids": [u for _, u, _ in results if u],
            "seeded_user_ids": [u for _, u in login_users + readers], "rows": rec.rows}


async def scenario_jobs_one_user(client, secret) -> dict:
    """One account fires 100 POST /jobs at once across the configs it is allowed to own.
    No worker runs, so nothing is scraped: this measures admission only."""
    run_id = uuid.uuid4().hex[:8]
    (token, uid), = await seed_users(client, secret, run_id, "jobs", 1)
    rec = Recorder()
    h = bff_headers(secret, ip_for(400000), token)
    conns = (await client.get("/scrapers/connectors", headers=h)).json()
    config_ids = []
    pairs = [(c, rt) for c in conns for rt in c["record_types"]][:10]
    for c, rt in pairs:
        resp = await rec.call(client, "scraper-create", "POST", "/scrapers", headers=h, json={
            "name": f"lt {c['county']} {rt}", "county": c["county"],
            "state": c["state"], "record_type": rt})
        if resp is not None and resp.status_code in (200, 201):
            config_ids.append(resp.json()["id"])
    if not config_ids:
        raise SystemExit(f"jobs-one-user: no scraper config could be created ({[r['status'] for r in rec.rows][:5]})")
    gate = asyncio.Event()

    async def fire(i):
        await gate.wait()
        await rec.call(client, "job-create", "POST", "/jobs", headers=h,
                       json={"scraper_config_id": config_ids[i % len(config_ids)]})

    tasks = [asyncio.create_task(fire(i)) for i in range(100)]
    await asyncio.sleep(0.2)
    gate.set()
    await asyncio.gather(*tasks)
    return {"run_id": run_id, "requested": 100, "user_id": uid, "config_ids": config_ids,
            "created_user_ids": [uid], "rows": rec.rows}


# ---------------------------------------------------------------------------
# Traffic tiers: N signed-in sessions, each loading the dashboard then reading 2-6 s.
# "N users" here means N concurrent signed-in dashboard sessions on ONE API process;
# it is a local closed-loop workload, not a production capacity figure.
# IP ranges (ip_for): 500000+ pool sessions, 3000000+ token refresh, 4000000+ tier signups.

async def seed_traffic_pool(client, secret, n: int) -> list[dict]:
    """n accounts, each with one scraper config and one admitted job, so /jobs and
    /scrapers return real rows. Outside every timing window."""
    run_id = uuid.uuid4().hex[:8]
    rec = Recorder()
    hash_sem, sem = asyncio.Semaphore(4), asyncio.Semaphore(16)

    async def one(i):
        async with hash_sem:
            token, uid, refresh = await signup(rec, client, secret, run_id, "pool", i, op="seed",
                                               ip=ip_for(500000 + i))
        if not token:
            return None
        h = bff_headers(secret, ip_for(500000 + i), token)
        async with sem:
            resp = await rec.call(client, "seed", "POST", "/scrapers", headers=h, json=configs[i % len(configs)])
            if resp is None or resp.status_code not in (200, 201):
                return None
            resp = await rec.call(client, "seed", "POST", "/jobs", headers=h, json={"scraper_config_id": resp.json()["id"]})
            if resp is None or resp.status_code not in (200, 201, 202):
                return None
        return {"i": i, "email": email_for(run_id, "pool", i), "uid": uid, "access": token, "refresh": refresh}

    conns = (await client.get("/scrapers/connectors")).json()
    configs = [{"name": f"lt {c['county']} {rt}", "county": c["county"], "state": c["state"], "record_type": rt}
               for c in conns for rt in c["record_types"]]
    if not configs:
        raise SystemExit("traffic seed: no connectors (run the README fixture step)")
    pool = [u for u in await asyncio.gather(*(one(i) for i in range(n))) if u]
    if len(pool) != n:
        bad_rows = [(r["op"], r["status"]) for r in rec.rows if r["status"] not in (200, 201, 202)]
        raise SystemExit(f"traffic seed failed: {len(pool)}/{n} ({bad_rows[:5]})")
    return pool


async def refresh_pool(client, secret, pool: list[dict]) -> None:
    """Fresh access tokens for the sessions a tier uses (access tokens live 1 h). From its own
    IP range so it never spends the per-IP auth budget the tier's logins use."""
    sem = asyncio.Semaphore(16)

    async def one(u):
        async with sem:
            resp = await client.post("/auth/refresh", json={"refresh_token": u["refresh"]},
                                     headers=bff_headers(secret, ip_for(3000000 + u["i"])))
        if resp.status_code != 200:
            raise SystemExit(f"token refresh failed for pool user {u['i']}: {resp.status_code}")
        u["access"], u["refresh"] = resp.json()["access_token"], resp.json()["refresh_token"]

    await asyncio.gather(*(one(u) for u in pool))


async def sleep_until(rec: Recorder, t: float) -> None:
    """Sleep until t seconds after the recorder's origin: one timeline for every actor."""
    await asyncio.sleep(max(0.0, rec.t0 + t - time.perf_counter()))


async def deadline_probe(rec: Recorder, client, stop: asyncio.Event, period: float = 0.05,
                         send: bool = True) -> None:
    """GET /health on a fixed 50 ms schedule, each in its own task, so a slow API does not
    slow the sampling. A tick the scheduler wakes too late for is recorded as "probe-missed"
    and NOT caught up; "gen-lag" is how late each tick dispatched after whole missed periods are
    counted, "gen-late" how late the loop really woke (the load generator's own event-loop lag).
    Missed ticks and lag make a run INVALID, never a pass. send=False ticks without HTTP (a
    generator shard that only measures its own lag)."""
    inflight: set[asyncio.Task] = set()
    deadline = time.perf_counter()
    while not stop.is_set():
        now = time.perf_counter()
        rec.rows.append({"op": "gen-late", "status": "ok", "ms": round((now - deadline) * 1000, 1),
                         "t": round(deadline - rec.t0, 3)})
        if now - deadline >= period:  # overslept a whole tick: count the misses, do not burst
            missed = int((now - deadline) // period)
            for j in range(missed):  # one row per missed tick, at its own deadline
                rec.rows.append({"op": "probe-missed", "status": "missed", "ms": 1.0,
                                 "t": round(deadline + j * period - rec.t0, 3)})
            deadline += missed * period
        rec.rows.append({"op": "gen-lag", "status": "ok", "ms": round((now - deadline) * 1000, 1),
                         "t": round(deadline - rec.t0, 3)})
        if not send:
            pass
        elif len(inflight) >= 100:  # 100 probes outstanding = the API stalled for 5 s
            rec.rows.append({"op": "health-probe", "status": "SKIPPED", "ms": 0.0, "t": round(now - rec.t0, 3)})
        else:
            task = asyncio.create_task(rec.call(client, "health-probe", "GET", "/health"))
            inflight.add(task)
            task.add_done_callback(inflight.discard)
        deadline += period
        await asyncio.sleep(max(0.0, deadline - time.perf_counter()))
    # ticks that fell due while the loop was stalled across the stop are misses, not silence
    now = time.perf_counter()
    overdue = int((now - deadline) // period) + 1 if now >= deadline else 0  # every deadline <= now
    for j in range(overdue):
        rec.rows.append({"op": "probe-missed", "status": "missed", "ms": 1.0,
                         "t": round(deadline + j * period - rec.t0, 3)})
    await asyncio.gather(*inflight)


def _plan_traffic(pool: list[dict], n: int, repeat: int, ramp: float, steady: float) -> dict:
    """The whole workload of one run, decided once from the (tier, repeat) seed: every session k
    keeps its global index, IP and think-time seed, and every auth event its global index,
    scheduled time and login target, however the sessions are split across generator shards."""
    seed = f"{n}-{repeat}"
    rng = random.Random(seed)
    end = ramp + steady
    planned = {}
    for kind in ("signup", "login"):
        t, times = 0.0, []
        while (t := t + rng.expovariate(0.02 * n / 60)) < end:
            times.append(t)
        planned[kind] = times
    logins = [pool[:n][rng.randrange(n)] for _ in planned["login"]]
    auth = [[kind, at, k, logins[k] if kind == "login" else None]
            for kind, times in planned.items() for k, at in enumerate(times)]
    return {"seed": seed, "run_id": uuid.uuid4().hex[:8], "ramp": ramp, "end": end, "n": n,
            "ip_base": 4000000 + (repeat * len(TIERS) + TIERS.index(n)) * 10000,
            "sessions": [[k, u] for k, u in enumerate(pool[:n])], "auth": auth,
            "planned_auth_in_window": {k: sum(ramp <= t < end for t in v) for k, v in planned.items()}}


async def run_shard(tgt: target.Target, spec: dict, agree_origin) -> dict:
    """One generator process's share of a run. `agree_origin()` is awaited once the clients
    exist and returns the perf_counter instant all shards agreed on; every row's t is seconds
    from it. Shard 0 alone sends /health probes; every shard ticks the same 50 ms schedule to
    measure its own lag."""
    n, ramp, end, seed = spec["n"], spec["ramp"], spec["end"], spec["seed"]
    rec, stop, created = Recorder(), asyncio.Event(), []
    cpu_at: dict[str, float] = {}
    # idle keep-alive below uvicorn's 5 s close: reusing a socket the server is closing is a
    # client race (RemoteProtocolError), not an API failure; sessions idle 2-6 s between cycles
    size = len(spec["sessions"]) + 200
    limits = httpx.Limits(max_connections=size, max_keepalive_connections=size, keepalive_expiry=2.0)
    timeout = httpx.Timeout(60, pool=10)
    secret = tgt.bff_secret
    async with tgt.client(timeout=timeout, limits=limits) as client, \
            tgt.client(timeout=timeout) as probe_client:

        async def session(k, u):
            await sleep_until(rec, ramp * k / n)
            h = bff_headers(secret, ip_for(500000 + u["i"]), u["access"])
            r = random.Random(f"{seed}-{k}")
            while not stop.is_set():
                c0 = time.perf_counter()
                ok = True
                for path in DASHBOARD_GETS:
                    resp = await rec.call(client, "dashboard", "GET", path, headers=h)
                    ok = ok and resp is not None and resp.status_code == 200
                rec.rows.append({"op": "dashboard-cycle", "status": "ok" if ok else "fail", "s": k,
                                 "ms": round((time.perf_counter() - c0) * 1000, 1), "t": round(c0 - rec.t0, 3)})
                try:
                    await asyncio.wait_for(stop.wait(), r.uniform(2, 6))
                except TimeoutError:
                    pass

        async def auth_event(kind, at, k, login_user):
            await sleep_until(rec, at)
            if kind == "signup":
                _, uid, _ = await signup(rec, client, secret, spec["run_id"], "t", k, extra={"plan_t": at},
                                         ip=ip_for(spec["ip_base"] + k))
                if uid:
                    created.append(uid)
            else:
                await rec.call(client, "login", "POST", "/auth/login", extra={"plan_t": at},
                               json={"email": login_user["email"], "password": PASSWORD},
                               headers=bff_headers(secret, ip_for(500000 + login_user["i"])))

        async def clock():
            await sleep_until(rec, ramp)
            cpu_at["start"] = time.process_time()
            await sleep_until(rec, end)
            cpu_at["end"] = time.process_time()
            stop.set()

        rec.t0 = await agree_origin()
        await sleep_until(rec, 0)
        late_start_ms = round((time.perf_counter() - rec.t0) * 1000, 1)
        probe = asyncio.create_task(deadline_probe(rec, probe_client, stop, send=spec["shard"] == 0))
        await asyncio.gather(clock(), *(session(k, u) for k, u in spec["sessions"]),
                             *(auth_event(*a) for a in spec["auth"]))
        await probe
    return {"rows": rec.rows, "created": created, "late_start_ms": late_start_ms,
            "cpu_pct": round((cpu_at["end"] - cpu_at["start"]) / (end - ramp) * 100, 1)}


async def shard_child(spec_path: str) -> None:
    """--shard-child: wait for the parent's start instant on stdin, run, write the result."""
    spec = json.loads(Path(spec_path).read_text())
    tgt = target.resolve(spec["target"])  # never a URL from the spec
    await target.preflight(tgt)

    async def agree_origin() -> float:
        print("READY", flush=True)
        start_wall = float((await asyncio.to_thread(sys.stdin.readline)).strip())
        return time.perf_counter() + (start_wall - time.time())

    result = await run_shard(tgt, spec, agree_origin)
    Path(spec["out"]).write_text(json.dumps(result))


async def _docker_top() -> dict[str, dict]:
    """Every process in the API container: {pid: {"cpu_s": CPU seconds so far (ps TIME),
    "worker": serves requests}}. Raises when docker top fails or shows no server process, so
    a missing reading can never pass for "nothing restarted"."""
    proc = await asyncio.create_subprocess_exec(
        "docker", "top", "bl-loadtest-api-1", "-eo", "pid,time,args",
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
    stdout = (await proc.communicate())[0].decode()
    if proc.returncode != 0:
        raise SystemExit("docker top bl-loadtest-api-1 failed")
    procs = {}
    for line in stdout.splitlines()[1:]:
        pid, t, args = line.split(None, 2)
        days, _, hms = t.rpartition("-")
        h, m, sec = (int(x) for x in hms.split(":"))
        procs[pid] = {"cpu_s": int(days or 0) * 86400 + h * 3600 + m * 60 + sec, "args": args}
    # one worker: uvicorn itself serves; several: the spawned children serve, the supervisor
    # (uvicorn ...) and multiprocessing's resource tracker do not
    spawned = [p for p, v in procs.items() if "spawn_main" in v["args"]]
    servers = spawned or [p for p, v in procs.items() if "uvicorn main:app" in v["args"]]
    if not servers:
        raise SystemExit("docker top shows no API server process")
    return {p: {"cpu_s": v["cpu_s"], "worker": p in servers} for p, v in procs.items()}


async def scenario_traffic(tgt: target.Target, pool: list[dict], n: int, repeat: int, ramp: float, steady: float,
                           shards: int = 1, telemetry: bool = False) -> dict:
    """n sessions start spread over `ramp` s and loop the dashboard with 2-6 s reading pauses.
    Signups and logins arrive independently (Poisson, each 2% of n per minute). Only requests
    STARTED inside [ramp, ramp + steady] are judged, whenever they finish; a dashboard cycle
    started inside the window finishes all five GETs after it (those GETs fall outside).
    Random schedules are seeded by (tier, repeat): repeats differ, configs are paired.
    The load comes from `shards` child processes (session k and auth event k go to shard
    k % shards), started together at one agreed instant, merged onto one timeline."""
    import tempfile

    plan = _plan_traffic(pool, n, repeat, ramp, steady)
    end = plan["end"]
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=200, keepalive_expiry=2.0)
    async with tgt.client(timeout=60, limits=limits) as client:
        await refresh_pool(client, tgt.bff_secret, pool[:n])
    plan["sessions"] = [[k, u] for k, u in enumerate(pool[:n])]  # with the fresh tokens
    await asyncio.sleep(5)  # let the refresh burst settle before the clock starts
    with tempfile.TemporaryDirectory(prefix="bl-lt-") as tmp:  # holds session tokens: removed after
        procs = []
        env = {**os.environ, "LOADTEST_SHARD_PASSWORD": PASSWORD}
        for g in range(shards):
            spec = {k: v for k, v in plan.items() if k not in ("sessions", "auth")}
            spec.update(shard=g, target=tgt.name, out=str(Path(tmp) / f"out-{g}.json"),
                        sessions=[s for s in plan["sessions"] if s[0] % shards == g],
                        auth=[a for a in plan["auth"] if a[2] % shards == g])
            (Path(tmp) / f"spec-{g}.json").write_text(json.dumps(spec))
            procs.append(await asyncio.create_subprocess_exec(
                sys.executable, "-I", __file__, "--shard-child", str(Path(tmp) / f"spec-{g}.json"),
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, env=env))
        try:
            for p in procs:  # readiness barrier: every shard built its clients before the clock
                line = await asyncio.wait_for(p.stdout.readline(), 60)
                if line.strip() != b"READY":
                    raise SystemExit(f"generator shard did not start: {line!r}")
            start_wall = time.time() + 2.0
            t0_abs = time.perf_counter() + (start_wall - time.time())
            started = datetime.now(UTC).isoformat()
            for p in procs:
                p.stdin.write(f"{start_wall!r}\n".encode())
                await p.stdin.drain()

            async def top_at(t):
                await asyncio.sleep(max(0.0, t0_abs + t - time.perf_counter()))
                return await _docker_top() if telemetry else {}

            tops = asyncio.gather(top_at(ramp), top_at(end))
            codes = await asyncio.wait_for(asyncio.gather(*(p.wait() for p in procs)), end + 300)
            top_start, top_end = await tops
        finally:
            for p in procs:
                if p.returncode is None:
                    p.kill()
        if any(codes):
            raise SystemExit(f"generator shard failed: exit codes {codes}")
        results = [json.loads((Path(tmp) / f"out-{g}.json").read_text()) for g in range(shards)]
    rows = []
    for g, r in enumerate(results):
        for row in r["rows"]:
            row["g"] = g
        rows += r["rows"]
    rows.sort(key=lambda r: r["t"])
    worker_cpu_s = {pid: top_end[pid]["cpu_s"] - top_start[pid]["cpu_s"]
                    for pid in top_end if pid in top_start and top_end[pid]["worker"]}
    return {"run_id": plan["run_id"], "requested": n, "repeat": repeat, "seed": plan["seed"],
            "window": [ramp, end], "steady_s": steady, "shards": shards,
            "generator_cpu_pct_by_shard": [r["cpu_pct"] for r in results],
            "generator_cpu_pct": max(r["cpu_pct"] for r in results),
            "late_start_ms_by_shard": [r["late_start_ms"] for r in results],
            "api_processes": {"cpu_s_in_window": worker_cpu_s,
                              "workers_seen": sum(v["worker"] for v in top_end.values()) if telemetry else None,
                              "restarted": sorted(set(top_start) ^ set(top_end)) if telemetry else None},
            "planned_auth_in_window": plan["planned_auth_in_window"],
            "t0_abs": t0_abs, "started_at": started,
            "created_user_ids": [u for r in results for u in r["created"]],
            "seeded_user_ids": [u["uid"] for u in pool], "rows": rows}


def pct(values: list[float], p: float) -> float | None:
    if not values:
        return None
    values = sorted(values)
    return values[min(len(values) - 1, max(0, round(p / 100 * len(values) + 0.5) - 1))]


def summarize(result: dict) -> dict:
    """A traffic result is judged on its steady window only: rows that STARTED inside it,
    resource samples taken inside it, throughput over its length."""
    window = result.get("window")
    all_rows = result["rows"]
    if window:
        # auth requests belong to the window they were SCHEDULED in (plan_t), so completeness,
        # status and busy-rate gates judge the same cohort; everything else by actual start
        all_rows = [r for r in all_rows if window[0] <= r.get("plan_t", r["t"]) < window[1]]
    by_op: dict[str, dict] = {}
    for op in sorted({r["op"] for r in all_rows}):
        rows = [r for r in all_rows if r["op"] == op]
        ms = [r["ms"] for r in rows]
        codes: dict[str, int] = {}
        for r in rows:
            codes[str(r["status"])] = codes.get(str(r["status"]), 0) + 1
        span = (window[1] - window[0]) if window else (
            max(r["t"] + r["ms"] / 1000 for r in rows) - min(r["t"] for r in rows))
        by_op[op] = {"count": len(rows), "codes": codes,
                     "p50_ms": pct(ms, 50), "p95_ms": pct(ms, 95), "p99_ms": pct(ms, 99),
                     "max_ms": max(ms), "mean_ms": round(statistics.mean(ms), 1),
                     "throughput_rps": round(len(rows) / span, 1) if span > 0 else None}
        ok = sum(n for code, n in codes.items() if code in ("200", "201", "ok"))
        by_op[op]["ok_rps"] = round(ok / span, 1) if span > 0 else None
        if op == "dashboard-cycle":
            by_op[op]["sessions"] = len({r["s"] for r in rows if "s" in r})
        if op == "dashboard":
            by_op[op]["p95_ms_by_path"] = {
                path: pct([r["ms"] for r in rows if r.get("path") == path], 95) for path in DASHBOARD_GETS}
    samples = result.get("samples", [])
    if window:
        lo, hi = result["t0_abs"] + window[0], result["t0_abs"] + window[1]
        # each reading is judged by its own timestamp (docker stats and the DB query differ)
        samples = [{k: v for k, v in x.items()
                    if (k.startswith("pg_conns") and lo <= x.get("ts_pg", 0) < hi)
                    or (not k.startswith("pg_conns") and lo <= x.get("ts_docker", 0) < hi)} for x in samples]
        samples = [x for x in samples if x]
    cpu = [x["api_cpu_pct"] for x in samples if "api_cpu_pct" in x]
    conns = [x["pg_conns"] for x in samples if "pg_conns" in x]
    pg_cpu = [x["pg_cpu_pct"] for x in samples if "pg_cpu_pct" in x]
    resources = {"api_cpu_pct_max": max(cpu, default=None),
                 "api_cpu_pct_mean": round(statistics.mean(cpu), 1) if cpu else None,
                 "pg_cpu_pct_max": max(pg_cpu, default=None),
                 "generator_cpu_pct": result.get("generator_cpu_pct"),
                 "generator_cpu_pct_by_shard": result.get("generator_cpu_pct_by_shard"),
                 "api_mem_last": next((x["api_mem"] for x in reversed(samples) if "api_mem" in x), None),
                 "pg_conns_max": max(conns, default=None), "samples": len(samples)}
    return {"requested": result["requested"], "created": len(set(result["created_user_ids"])), "ops": by_op,
            "planned_auth_in_window": result.get("planned_auth_in_window"),
            "resources": resources}


def check_artifacts(out: Path) -> None:
    missing = [s for s in SCENARIOS if not (out / f"{s}.json").is_file()]
    if missing:
        raise SystemExit(f"missing artifacts: {missing}")
    for s in SCENARIOS:
        data = json.loads((out / f"{s}.json").read_text())
        if not data.get("rows") or "summary" not in data:
            raise SystemExit(f"{s}.json has no rows or summary")
    print("ARTIFACTS OK")


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--target", default="local", choices=["local", "staging"])
    ap.add_argument("--dry-run", action="store_true",
                    help="prove the target's identity and print the plan; sends no load, writes nothing")
    ap.add_argument("--scenario", default="all", choices=["all", *SCENARIOS, "traffic", *TRAFFIC, *ISOLATION, *FAULTS])
    ap.add_argument("--repeats", type=int, default=3, help="traffic tiers: runs per tier")
    ap.add_argument("--ramp", type=float, default=10.0, help="traffic tiers: seconds to start all sessions")
    ap.add_argument("--steady", type=float, default=300.0, help="traffic tiers: judged window, seconds")
    ap.add_argument("--cycle", type=float, default=25.0,
                    help="isolation: seconds per session loop (up to 25 requests: at most 60/min per IP)")
    ap.add_argument("--control", action="store_true",
                    help="isolation negative control: allow the owner role (RLS bypassed; the "
                         "preflight runs only on the app role); run against a deliberately broken "
                         "build: exits 0 only on LEAK")
    ap.add_argument("--accounts", type=int, default=40, help="faults: signed-in accounts reading")
    ap.add_argument("--fault-s", type=float, default=30.0, help="faults: seconds the fault lasts")
    ap.add_argument("--recovery", type=float, default=60.0, help="faults: seconds watched after the fault")
    ap.add_argument("--shards", type=int, default=1, help="traffic tiers: generator processes")
    ap.add_argument("--shard-child", help=argparse.SUPPRESS)
    ap.add_argument("--out")
    ap.add_argument("--check-artifacts", action="store_true", help="only validate existing artifacts")
    args = ap.parse_args()
    if args.shard_child:  # a generator shard: the parent holds the locks and did every check
        await shard_child(args.shard_child)
        return
    if not all(math.isfinite(v) and v > 0 for v in (
            args.accounts, args.fault_s, args.recovery, args.ramp, args.steady, args.cycle)):
        ap.error("--accounts, --fault-s, --recovery, --ramp, --steady and --cycle must be above zero")
    if args.dry_run:
        await dry_run(args)
        return
    if not args.out:
        ap.error("--out is required")
    out = Path(args.out)
    if args.check_artifacts:
        check_artifacts(out)
        return
    tgt = target.resolve(args.target)
    refuse_local_only(args, tgt)
    await target.preflight(tgt)
    out.mkdir(parents=True, exist_ok=True)
    import psycopg2

    # one harness per load stack: a second one's seeding would load the first's window. The lock
    # lives in the stack's own database (session advisory lock), so any user or shell sees it.
    # fault-postgres stops that database, which drops the advisory lock mid-run: a machine-wide
    # file lock (released by the OS when this process ends) covers the run as well
    host_lock = _host_run_lock()
    lock_conn = psycopg2.connect(tgt.dsn, application_name="bl-loadtest-lock")
    try:
        with lock_conn.cursor() as cur:
            target.prove_database(cur, tgt.marker)
            if tgt.name == "local":
                cur.execute("SELECT current_database(), inet_server_port()")  # what libpq really reached
                if cur.fetchone() != ("bl_loadtest", 5432):
                    raise SystemExit("refusing: did not reach the load stack's bl_loadtest")
            cur.execute("SELECT pg_try_advisory_lock(hashtext('bl-loadtest-run'))")
            if not cur.fetchone()[0]:
                raise SystemExit("another load run is using this stack")
        await run_all(args, out, tgt)
    finally:
        lock_conn.close()  # ends the session, which releases the lock
        host_lock.close()


def refuse_local_only(args, tgt: target.Target) -> None:
    """Isolation and faults stop, start and inspect the local stack's own containers."""
    if tgt.name != "local" and args.scenario.startswith(("isolation", "fault")):
        raise SystemExit(f"refusing: {args.scenario} runs on the local stack only")


async def dry_run(args) -> None:
    """Reads only: identity, liveness, readiness and the plan."""
    tgt = target.resolve(args.target)
    refuse_local_only(args, tgt)
    await target.preflight(tgt)
    async with tgt.client(timeout=30) as client:
        for path in ("/health", "/ready", "/scrapers/connectors"):
            resp = await client.get(path)
            print(f"GET {path} -> {resp.status_code}")
            resp.raise_for_status()
    print(f"target={tgt.name} api={tgt.api} identity={'marker proven' if tgt.marker else 'local stack'}")
    print(f"scenario={args.scenario} repeats={args.repeats} ramp={args.ramp} steady={args.steady} shards={args.shards}")
    print("DRY RUN OK: no load sent")


def _host_run_lock():
    # a fixed machine-wide path from the OS, never from the environment (TEMP, TMP and ProgramData
    # can differ per user and per shell)
    if os.name == "nt":
        import ctypes
        buf = ctypes.create_unicode_buffer(260)
        if ctypes.windll.shell32.SHGetFolderPathW(None, 0x23, None, 0, buf):  # CSIDL_COMMON_APPDATA
            raise SystemExit("cannot resolve the machine-wide data folder for the run lock")
        shared = Path(buf.value)
    else:
        shared = Path("/tmp")  # noqa: S108 - shared by every user on purpose
    path = shared / "bl-loadtest-run.lock"
    fh = open(path, "a+b")  # noqa: SIM115 - held open for the whole run
    try:
        if os.name == "nt":
            import msvcrt
            fh.seek(0)
            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        fh.close()
        raise SystemExit("another load run is using this stack") from None
    return fh


async def api_db_role(telemetry: bool, scenario: str, allow_owner: bool) -> tuple[str, bool]:
    """The role and RLS switch the API container really runs with. Refuses a database URL that
    is not the stack's own, and anything but bridgeleads_app + RLS unless allow_owner."""
    env = {}
    for var in ("DATABASE_URL", "DATABASE_URL_SYNC", "RLS_ENFORCE"):
        proc = await asyncio.create_subprocess_exec(
            "docker", "exec", "bl-loadtest-api-1", "printenv", var,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        env[var] = (await proc.communicate())[0].decode().strip()
    for var in ("DATABASE_URL", "DATABASE_URL_SYNC"):  # the password is never printed or stored
        db = urlparse(env[var])
        if (db.hostname, db.port, db.path, db.query) != ("postgres", None, "/bl_loadtest", ""):
            raise SystemExit(f"refusing: the API's {var} is not the stack's own bl_loadtest database")
    api_role = urlparse(env["DATABASE_URL"]).username
    rls = env["RLS_ENFORCE"].lower() == "true"
    if not telemetry or not ((api_role == "bridgeleads_app" and rls) or allow_owner):
        raise SystemExit(f"{scenario} needs the API on bridgeleads_app with RLS_ENFORCE=true "
                         f"(found {api_role!r}, RLS_ENFORCE={env['RLS_ENFORCE']!r}; see README)")
    return api_role, rls


async def run_all(args, out: Path, tgt: target.Target) -> None:
    secret = tgt.bff_secret
    limits = httpx.Limits(max_connections=1000, max_keepalive_connections=1000)
    async with tgt.client(timeout=60, limits=limits) as client:
        (await client.get("/health")).raise_for_status()
        telemetry, api_db_conns, api_workers, api_cpus, api_mem = False, None, None, None, None
        if tgt.name == "local":
            proc = await asyncio.create_subprocess_exec(  # the cap the API really runs with, not what we meant
                "docker", "exec", "bl-loadtest-api-1", "printenv", "API_DB_CONNECTIONS_PER_PROCESS",
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
            api_db_conns = (await proc.communicate())[0].decode().strip() or None
            proc = await asyncio.create_subprocess_exec(  # uvicorn worker processes, as the container runs them
                "docker", "exec", "bl-loadtest-api-1", "printenv", "LOADTEST_API_WORKERS",
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
            api_workers = int((await proc.communicate())[0].decode().strip() or 0) or None
            proc = await asyncio.create_subprocess_exec(
                "docker", "inspect", "--format", "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}", "bl-loadtest-api-1",
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
            quota = (await proc.communicate())[0].decode().split()
            api_cpus, api_mem = (int(quota[0]) / 1e9 or None, int(quota[1]) or None) if len(quota) == 2 else (None, None)
            # telemetry (cap, docker stats, DB) reads the fixed local containers: only trust it when
            # the API under test is that stack's published port
            proc = await asyncio.create_subprocess_exec(  # the container we read must be the one serving the URL
                "docker", "port", "bl-loadtest-api-1", "8000",
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
            published = (await proc.communicate())[0].decode().split()
            telemetry = "127.0.0.1:8100" in published
        if not telemetry:
            api_db_conns = None
        invocation = uuid.uuid4().hex  # one per run.py call: repeats of a tier must share it
        runners = {
            "signup-10": lambda: scenario_signups(client, secret, 10, 0),
            "signup-25": lambda: scenario_signups(client, secret, 25, 0),
            "signup-50": lambda: scenario_signups(client, secret, 50, 0),
            "signup-100": lambda: scenario_signups(client, secret, 100, 0),
            "signup-burst": lambda: scenario_signups(client, secret, 100, 1.0),
            "mix": lambda: scenario_mix(client, secret),
            "jobs-one-user": lambda: scenario_jobs_one_user(client, secret),
        }
        if args.scenario == "all":
            names = [(s, s) for s in SCENARIOS]
        elif args.scenario.startswith("traffic"):
            tiers = TRAFFIC if args.scenario == "traffic" else [args.scenario]
            names = [(f"{t}:{k}", f"{t}-r{k}") for t in tiers for k in range(1, args.repeats + 1)]
            pool = await seed_traffic_pool(client, secret, max(int(t.split("-")[1]) for t in tiers))
            for t in tiers:
                for k in range(1, args.repeats + 1):
                    runners[f"{t}:{k}"] = lambda n=int(t.split("-")[1]), k=k: scenario_traffic(
                        tgt, pool, n, k, args.ramp, args.steady, args.shards, telemetry)
        elif args.scenario.startswith("fault"):
            import failures

            await api_db_role(telemetry, args.scenario, allow_owner=False)
            app_pw = os.environ.get("LOADTEST_APP_PW") or sys.exit("set LOADTEST_APP_PW (README)")
            app_dsn = target.local_app_dsn(app_pw)
            run_id, fpool = await failures.seed(client, secret, args.accounts, sys.modules[__name__])
            names = [(args.scenario, args.scenario)]
            runners[args.scenario] = lambda: failures.scenario(
                tgt.api, secret, args.scenario, fpool, run_id, sys.modules[__name__], PG_DSN, app_dsn,
                args.ramp, args.fault_s, args.recovery)
        elif args.scenario.startswith("isolation"):
            import isolation

            api_role, rls_enforce = await api_db_role(telemetry, args.scenario, allow_owner=args.control)
            on_app_role = api_role == "bridgeleads_app" and rls_enforce
            n = int(args.scenario.split("-")[1])
            pool = await isolation.seed(client, secret, n, PG_DSN, sys.modules[__name__])
            preflight = None
            if on_app_role:
                app_pw = os.environ.get("LOADTEST_APP_PW") or sys.exit("set LOADTEST_APP_PW (README)")
                preflight = await asyncio.to_thread(
                    isolation.preflight,
                    target.local_app_dsn(app_pw), PG_DSN, pool)
                print(f"isolation preflight: {len(preflight)} checks passed")
            names = [(args.scenario, args.scenario)]

            async def run_isolation():
                res = await isolation.scenario(tgt.api, secret, pool, n, args.ramp, args.steady,
                                               args.cycle, sys.modules[__name__], PG_DSN)
                res["isolation"].update(preflight=preflight, api_role=api_role,
                                        rls_enforce=rls_enforce, control=args.control)
                return res

            runners[args.scenario] = run_isolation
        else:
            names = [(args.scenario, args.scenario)]
        failed_isolation = False
        for name, label in names:
            started = datetime.now(UTC).isoformat()
            samples: list[dict] = []
            stop_sampling = asyncio.Event()
            try:  # claim the label before running: "x" fails if it exists, so nothing is overwritten
                (out / f"{label}.json").open("x").close()
            except FileExistsError:
                raise SystemExit(f"{out / label}.json exists: write each run to a fresh folder or label") from None
            sampler = asyncio.create_task(sample_resources(stop_sampling, samples) if telemetry else stop_sampling.wait())
            result = await runners[name]()
            stop_sampling.set()
            await sampler
            result["samples"] = samples
            result["scenario"] = label
            result["target"], result["target_marker"] = tgt.name, tgt.marker
            result.setdefault("started_at", started)
            result["ended_at"] = datetime.now(UTC).isoformat()
            result["summary"] = summarize(result)
            result["api_db_conns"] = api_db_conns
            result["api_workers"], result["api_cpus"], result["api_mem_bytes"] = (
                (api_workers, api_cpus, api_mem) if telemetry else (None, None, None))
            result["invocation"] = invocation
            (out / f"{label}.json").write_text(json.dumps(result, indent=1))
            s = result["summary"]
            print(f"{label}: created {s['created']}/{s['requested']}  resources={s['resources']}")
            if "failure" in result:
                f = result["failure"]
                print(f"  FAILURE {f['verdict']}  problems={f['problems']}  recovery_s={f['recovery_s']}"
                      f"  fault={f['fault_window']} {f['fault_info']}  reconcile={f['reconcile']}")
                for w, ops in f["windows"].items():
                    print(f"    {w:8} {ops}")
                if f["lock"]:
                    print(f"    lock {f['lock']}")
                if f["verdict"] != "PASS":
                    failed_isolation = True
            if "isolation" in result:
                iso = result["isolation"]
                print(f"  ISOLATION {iso['verdict']}  checks={iso['checks']}"
                      f"  short={iso['accounts_short_of_coverage']}  api_sessions={iso['api_sessions_mid_run']}")
                # a real run must PASS; a control (a broken build) must show actual disclosure:
                # a 401/422 on a probe fails a real run but proves nothing about the break
                wanted = ("LEAK",) if iso.get("control") else ("PASS",)
                if iso["verdict"] not in wanted:
                    failed_isolation = True
            for op, st in s["ops"].items():
                print(f"  {op:14} n={st['count']:<5} codes={st['codes']} p50={st['p50_ms']} p95={st['p95_ms']} p99={st['p99_ms']} max={st['max_ms']}")
            await asyncio.sleep(5)  # quiet gap between scenarios
        if failed_isolation:
            raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
