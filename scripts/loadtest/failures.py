"""Failure recovery under load (local load stack only; imported by run.py).

Signed-in accounts keep reading their dashboard, new people keep signing up and seeded
accounts keep logging in, while one fault is injected into the stack and then removed:

  fault-redis     Redis container stopped, then started (cache/limiter/revocation store gone)
  fault-postgres  Postgres container stopped, then started (database gone, every connection dropped)
  fault-exhaust   every free Postgres connection taken by the app role (run with
                  LOADTEST_PG_MAX_CONNECTIONS=90, production's limit)
  fault-lock      the jobs table locked by another session (a stuck migration or a slow query)

Each run has three windows: baseline (no fault), fault, recovery. What is judged:
  - every 5xx body carries a ref and no internals (no traceback, driver or library names);
  - baseline answers (every operation, finished before the fault) are all 2xx, else the run is
    INVALID: the stack was not healthy;
  - fault-redis: a signed-in read must not succeed while Redis is down (revocation fails closed);
  - fault-redis needs at least MIN_OUTAGE_READS reads that lived wholly inside the outage and were
    answered with the revocation check's own refusal: a timeout or another error shows nothing;
  - fault-lock needs at least MIN_OUTAGE_READS jobs reads in the fault and a waiter seen on the lock;
  - after the fault ends, a read succeeds and failures stop arriving within RECOVERY_LIMIT_S, and in
    the last LATE_S seconds every operation (read, signup, login, ready) succeeds and none fails;
  - fault-lock: at most COLLATERAL_LIMIT of reads on routes that do not touch the locked
    table may fail (one stuck table must not take the API down);
  - every signup attempt is reconciled by email against the database: an acknowledged signup is
    exactly one account with at least one session row of its own (counted before the reconcile
    login; not matched to the returned token) that can log in; a refused one created nothing
    (else "refused-but-created");
    an unknown outcome (client gave up) may be either, and a retry of it must be deterministic
    (400 if the account exists, 201 if not).
  - fault-lock, with the API's lock_timeout on (read from the API container): at least
    1 - COLLATERAL_LIMIT of the jobs reads that were due while the lock was held ended in the
    lock-timeout 503 (Retry-After 3), and some reads of unrelated routes were made. Due = ended
    before the release, or still unanswered at it LOCK_SLACK_S after the lock_timeout ran out;
    at least MIN_OUTAGE_READS must have been due.
fault-lock also records how long the jobs route waits. Senders are closed loops: when answers slow down they
send less, so a fault window carries fewer requests than the baseline.
"""
from __future__ import annotations

import asyncio
import subprocess
import threading
import time
import uuid

import httpx
import psycopg2

FAULTS = ("fault-redis", "fault-postgres", "fault-exhaust", "fault-lock")
RECOVERY_LIMIT_S = 60.0
COLLATERAL_LIMIT = 0.10
MIN_OUTAGE_READS = 10  # the fewest reads sent during the fault that a run is judged on
LOCK_SLACK_S = 5.0  # fault-lock: past the lock_timeout, for the wait for a pooled connection (4.1 s seen)
REVOCATION_REFUSED = "503:Authentication service temporarily unavailable"  # auth_hardening.py
LATE_S = 15.0  # the end of the run every operation must be clean in
_SLOTS_FULL = ("remaining connection slots", "too many clients")  # fault-lock: share of reads on unrelated routes that may fail
LEAK_MARKERS = ("traceback", 'file "', "sqlalchemy", "asyncpg", "psycopg", "redis.exceptions",
                "connectionrefused", "operationalerror", "/app/", "site-packages")
READS = ("/auth/me", "/jobs", "/scrapers")


def _docker(*args: str) -> None:
    # fixed argv, docker on PATH as for run.py's own docker calls
    subprocess.run(["docker", *args], check=True, capture_output=True, timeout=120)  # noqa: S603, S607


def _wait_healthy(container: str, limit_s: float = 90.0) -> float:
    """Seconds until docker reports the container healthy again."""
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < limit_s:
        out = subprocess.run(["docker", "inspect", "-f", "{{.State.Health.Status}}", container],  # noqa: S603, S607
                             capture_output=True, text=True, timeout=30).stdout.strip()
        if out == "healthy":
            return time.perf_counter() - t0
        time.sleep(0.5)
    raise SystemExit(f"{container} did not come back healthy in {limit_s} s")


def body_check(resp: httpx.Response) -> dict:
    """For a 5xx: does it carry a ref, and does it leak internals? Only booleans are kept."""
    text = resp.text.lower()
    try:
        body = resp.json()
    except ValueError:
        body = None
    return {"has_ref": isinstance(body, dict) and bool(body.get("ref")),
            "leak": any(m in text for m in LEAK_MARKERS),
            "retry_after": resp.headers.get("retry-after")}


class Fault:
    """Inject and remove one fault; records when it really started and ended."""

    def __init__(self, name: str, owner_dsn: str, app_dsn: str | None) -> None:
        self.name, self.owner_dsn, self.app_dsn = name, owner_dsn, app_dsn
        self.started = self.down = self.ended = None
        self.info: dict = {}
        self._held: list = []
        self._lock_conn = None
        self._holder_pid: int | None = None
        self._watch: threading.Thread | None = None
        self._watch_stop = threading.Event()
        self._watch_error: str | None = None  # a watcher thread's failure invalidates the run
        # start() and release() never overlap: teardown of a cancelled run waits for an in-flight
        # start (a docker stop, connections being opened, the lock being taken) to finish first
        self._mu = threading.RLock()
        self._restored = False  # the stopped container is running and healthy again

    def start(self, t0: float) -> None:
        with self._mu:
            self._start(t0)

    def _start(self, t0: float) -> None:
        self.started = time.perf_counter() - t0  # the fault may bite from the moment it is issued
        if self.name in ("fault-redis", "fault-postgres"):
            _docker("stop", "-t", "1", f"bl-loadtest-{self.name[6:]}-1")
        elif self.name == "fault-exhaust":
            if not self._grab():  # until Postgres refuses the app role a new connection
                raise SystemExit("exhaust: Postgres never refused a connection (is max_connections 90?)")
            self.info["held_at_start"] = len(self._held)
            # keep it full: every slot the API frees is taken again, for the whole fault
            self._watch = threading.Thread(target=self._watched, args=(self._keep_full,), daemon=True)
            self._watch.start()
        elif self.name == "fault-lock":
            self._lock_conn = psycopg2.connect(self.owner_dsn, application_name="bl-loadtest-lock-holder",
                                               connect_timeout=10)
            with self._lock_conn.cursor() as cur:
                cur.execute("SET lock_timeout = '10s'")  # never wait forever behind someone else's lock
                cur.execute("LOCK TABLE jobs IN ACCESS EXCLUSIVE MODE")  # held until end()
            self._holder_pid = self._lock_conn.get_backend_pid()
            self.info["lock_waiters_max"] = 0
            self.info["api_lock_timeout_ms"] = int(subprocess.run(  # noqa: S603 - fixed argv
                ["docker", "exec", "bl-loadtest-api-1", "python", "-c",  # noqa: S607
                 "from src.config.settings import settings; print(settings.API_DB_LOCK_TIMEOUT_MS)"],
                capture_output=True, text=True, check=True, timeout=60).stdout.strip())
            self._watch = threading.Thread(target=self._watched, args=(self._watch_waiters,), daemon=True)
            self._watch.start()
        self.down = time.perf_counter() - t0  # surely in effect from here

    def _grab(self) -> bool:
        """Open app-role connections until one is refused; True once refused."""
        for _ in range(600):
            try:
                conn = psycopg2.connect(self.app_dsn, application_name="bl-loadtest-hold", connect_timeout=5)
                if self._watch_stop.is_set():  # released meanwhile: hold nothing past teardown
                    conn.close()
                    return True
                self._held.append(conn)
            except psycopg2.OperationalError as exc:
                msg = str(exc).strip().splitlines()[0]
                if not any(k in msg for k in _SLOTS_FULL):  # e.g. a wrong password: not a full server
                    raise SystemExit(f"exhaust: unexpected refusal: {msg[:160]}") from None
                self.info.setdefault("refusal", msg[:120])
                self.info["held_max"] = max(self.info.get("held_max", 0), len(self._held))
                return True
        return False

    def _watched(self, body) -> None:
        try:
            body()
        except BaseException as exc:  # noqa: BLE001 - SystemExit too: it would only end this thread
            self._watch_error = f"{type(exc).__name__}: {exc}"[:200]

    def _keep_full(self) -> None:
        while not self._watch_stop.wait(0.05):
            if not self._grab():
                raise SystemExit("exhaust: Postgres stopped refusing connections")

    def _watch_waiters(self) -> None:
        """Confirm requests really wait on the lock (not failing some other way)."""
        with psycopg2.connect(self.owner_dsn, application_name="bl-loadtest-watch") as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                while not self._watch_stop.wait(1.0):
                    # only sessions blocked by OUR lock holder count as evidence
                    cur.execute("SELECT count(*) FROM pg_stat_activity WHERE %s = ANY(pg_blocking_pids(pid))",
                                (self._holder_pid,))
                    n = cur.fetchone()[0]
                    self.info["lock_waiters_max"] = max(self.info["lock_waiters_max"], n)
                    self.info["lock_waiters_last"] = n

    def end(self, t0: float) -> None:
        self.ended = time.perf_counter() - t0  # recovery is timed from the moment the fix is issued
        if self.name in ("fault-redis", "fault-postgres"):
            self._restart()
            return
        self.release()
        # judged only once the watcher has stopped: a late failure, or one still running, counts
        if self._watch_error or (self._watch and self._watch.is_alive()):
            raise SystemExit(f"{self.name}: watcher failed, run invalid: "
                             f"{self._watch_error or 'still running after release'}")

    def _restart(self) -> None:
        container = f"bl-loadtest-{self.name[6:]}-1"
        with self._mu:
            if self._restored:
                return
            _docker("start", container)
            healthy = _wait_healthy(container)
            self._restored = True
        self.info.setdefault("healthy_after_s", round(healthy, 1))

    def release(self) -> None:
        """Always safe to call: frees whatever this fault still holds, and restarts a stopped
        container if the run was interrupted before end()."""
        with self._mu:
            self._release()

    def _release(self) -> None:
        if self.started is not None and not self._restored and self.name in ("fault-redis", "fault-postgres"):
            self._restart()  # interrupted, or end()'s restart failed: never leave it down
        self._watch_stop.set()
        if self._watch:
            self._watch.join(10)
        for conn in self._held:
            conn.close()
        self._held = []
        if self._lock_conn is not None:
            self._lock_conn.rollback()
            self._lock_conn.close()
            self._lock_conn = None


async def seed(client, secret: str, n: int, h) -> tuple[str, list[dict]]:
    run_id = uuid.uuid4().hex[:8]
    rec = h.Recorder()
    sem = asyncio.Semaphore(4)

    async def one(k):
        ip = h.ip_for(7000000 + k)
        async with sem:
            token, uid, _ = await h.signup(rec, client, secret, run_id, "fseed", k, op="seed", ip=ip)
        if not token:
            raise SystemExit(f"failure seed: signup {k} failed")
        return {"k": k, "ip": ip, "uid": uid, "access": token, "email": h.email_for(run_id, "fseed", k)}

    return run_id, list(await asyncio.gather(*(one(k) for k in range(n))))


async def scenario(base: str, secret: str, name: str, pool: list[dict], run_id: str, h,
                   owner_dsn: str, app_dsn: str | None, baseline: float, fault_s: float,
                   recovery: float) -> dict:
    rec = h.Recorder()
    stop = asyncio.Event()
    fault = Fault(name, owner_dsn, app_dsn)
    attempts: list[dict] = []  # one per signup attempt, reconciled after the run
    limits = httpx.Limits(max_connections=500, max_keepalive_connections=500, keepalive_expiry=2.0)
    timeout = httpx.Timeout(15.0)  # a hang past this is a result ("EXC:ReadTimeout"), not a wait

    async def call(client, op, method, path, **kw):
        resp = await rec.call(client, op, method, path, **kw)
        row = rec.rows[-1]
        if resp is not None and resp.status_code >= 500:
            row.update(body_check(resp))
        return resp

    async def reader(client, u):
        hdr = h.bff_headers(secret, u["ip"], u["access"])
        i = u["k"]
        await asyncio.sleep(2.0 * u["k"] / len(pool))
        while not stop.is_set():
            path = READS[i % len(READS)]
            i += 1
            await call(client, f"read{path}", "GET", path, headers=hdr)
            await asyncio.sleep(2.0)

    async def signer(client):
        i = 0
        while not stop.is_set():
            ip = h.ip_for(8000000 + i)
            email = h.email_for(run_id, f"f{name[6:]}", i)
            resp = await call(client, "signup", "POST", "/auth/register", headers=h.bff_headers(secret, ip),
                              json={"email": email, "password": h.PASSWORD, "first_name": "Load",
                                    "last_name": f"Fault{i}"})
            attempts.append({"email": email, "ip": ip, "t": rec.rows[-1]["t"],
                             "status": rec.rows[-1]["status"],
                             "outcome": ("acked" if resp is not None and resp.status_code == 201 else
                                         "unknown" if resp is None or resp.status_code >= 500 and
                                         resp.status_code != 503 else "refused")})
            i += 1
            await asyncio.sleep(1.0)

    async def loginer(client):
        i = 0
        while not stop.is_set():
            u = pool[i % len(pool)]
            i += 1
            await call(client, "login", "POST", "/auth/login", headers=h.bff_headers(secret, u["ip"]),
                       json={"email": u["email"], "password": h.PASSWORD})
            await asyncio.sleep(1.0)

    async def prober(client):
        while not stop.is_set():
            await call(client, "ready", "GET", "/ready")
            await asyncio.sleep(0.5)

    async with httpx.AsyncClient(base_url=base, timeout=timeout, limits=limits, trust_env=False) as client:
        t0 = rec.t0
        tasks = [asyncio.create_task(reader(client, u)) for u in pool]
        tasks += [asyncio.create_task(f(client)) for f in (signer, loginer, prober)]
        try:
            await asyncio.sleep(baseline)
            await asyncio.to_thread(fault.start, t0)
            await asyncio.sleep(fault_s)
            await asyncio.to_thread(fault.end, t0)
            await asyncio.sleep(recovery)
        finally:
            await asyncio.to_thread(fault.release)  # never leave the stack broken
            stop.set()
            await asyncio.gather(*tasks)
        end = time.perf_counter() - t0
        recon = await reconcile(client, secret, attempts, owner_dsn, h)
    return {"requested": len(pool), "created_user_ids": [u["uid"] for u in pool], "rows": rec.rows,
            "t0_abs": rec.t0, "window": [baseline, end], "attempts": attempts,
            "failure": verdict(name, rec.rows, fault, end, recon)}


async def reconcile(client, secret: str, attempts: list[dict], owner_dsn: str, h) -> dict:
    """Each signup attempt against what the database committed, then a retry of every
    unknown or refused-but-created one, which must be deterministic."""
    def rows():
        # emails are stored encrypted, found by HMAC: compute it with the app's own code in the
        # API container, so the key never leaves it
        proc = subprocess.run(  # noqa: S603 - fixed argv
            ["docker", "exec", "-i", "bl-loadtest-api-1", "python", "-c",  # noqa: S607
             "import sys\nfrom src.utils.crypto import blind_index\n"
             "for line in sys.stdin: print(blind_index(line.strip()))"],
            input="\n".join(a["email"] for a in attempts) + "\n", capture_output=True, text=True,
            check=True, timeout=120)
        hmacs = proc.stdout.split()
        if len(hmacs) != len(attempts):
            raise SystemExit(f"reconcile: {len(hmacs)} hashes for {len(attempts)} attempts")
        with psycopg2.connect(owner_dsn, application_name="bl-loadtest-reconcile") as conn, conn.cursor() as cur:
            found = {}
            for table in ("users", "pending_registrations"):
                cur.execute(f"SELECT email_hmac, count(*) FROM {table} WHERE email_hmac = ANY(%s) GROUP BY 1",  # noqa: S608
                            (hmacs,))
                for h_, n in cur.fetchall():
                    found[(table, h_)] = n
            # sessions the signup itself created (read before the reconcile login adds one)
            cur.execute("SELECT u.email_hmac, count(s.id) FROM users u LEFT JOIN user_sessions s "
                        "ON s.user_id = u.id WHERE u.email_hmac = ANY(%s) GROUP BY 1", (hmacs,))
            for h_, n in cur.fetchall():
                found[("sessions", h_)] = n
        return {a["email"]: (found.get(("users", hm), 0), found.get(("pending_registrations", hm), 0),
                             found.get(("sessions", hm), 0))
                for a, hm in zip(attempts, hmacs, strict=True)}

    found = await asyncio.to_thread(rows)
    out = {"acked": 0, "acked_missing": 0, "duplicates": 0, "refused": 0, "refused_but_created": 0,
           "unknown": 0, "unknown_created": 0, "pending_rows": 0, "login_failed": 0, "retry_mismatch": 0,
           "acked_no_session": 0}
    for a in attempts:
        n, pending, sessions = found[a["email"]]
        a["rows"], a["pending"] = n, pending
        out["pending_rows"] += pending
        out[a["outcome"]] += 1
        out["duplicates"] += n > 1
        if a["outcome"] == "acked" and n != 1:
            out["acked_missing"] += 1
        if a["outcome"] == "acked" and n == 1 and not sessions:  # 201 handed out tokens: their session must exist
            out["acked_no_session"] += 1
        if a["outcome"] == "refused" and n:
            out["refused_but_created"] += 1
        if a["outcome"] == "unknown" and n:
            out["unknown_created"] += 1
    for a in attempts:
        if a["rows"]:  # a committed account must be whole: it can log in
            r = await client.post("/auth/login", headers=h.bff_headers(secret, a["ip"]),
                                  json={"email": a["email"], "password": h.PASSWORD})
            a["login"] = r.status_code
            out["login_failed"] += r.status_code != 200
        if a["outcome"] == "unknown" or (a["outcome"] == "refused" and a["rows"]):
            r = await client.post("/auth/register", headers=h.bff_headers(secret, a["ip"]),
                                  json={"email": a["email"], "password": h.PASSWORD,
                                        "first_name": "Load", "last_name": "Retry"})
            a["retry"] = r.status_code
            out["retry_mismatch"] += r.status_code != (400 if a["rows"] else 201)
        await asyncio.sleep(0.25)  # stay inside the per-IP auth limits
    return out


def verdict(name: str, rows: list[dict], fault: Fault, end: float, recon: dict) -> dict:
    fs, fe = fault.started, fault.ended
    reads = [r for r in rows if r["op"].startswith("read/")]
    ok = lambda r: isinstance(r["status"], int) and 200 <= r["status"] < 300  # noqa: E731
    base_bad = [r for r in rows if r["t"] < fs and r["t"] + r["ms"] / 1000 < fs and not ok(r)]
    five = [r for r in rows if isinstance(r["status"], (int, str)) and str(r["status"])[:1] == "5"]
    no_ref = sum(1 for r in five if not r.get("has_ref"))
    no_ref_by = {}
    for r in five:
        if not r.get("has_ref"):
            no_ref_by[str(r["status"])] = no_ref_by.get(str(r["status"]), 0) + 1
    leaks = sum(1 for r in five if r.get("leak"))
    after = [r for r in reads if r["t"] >= fe]
    bad_after = [r for r in rows if r["t"] >= fe and not ok(r)]  # logins and signups must recover too
    # judged by when the failure ARRIVED: a read sent at 59 s that times out at 74 s failed at 74 s
    recovery_s = max(r["t"] + r["ms"] / 1000 for r in bad_after) - fe if bad_after else 0.0
    done_ok = [r["t"] + r["ms"] / 1000 for r in after if ok(r)]
    first_success_s = min(done_ok) - fe if done_ok else None
    # a request in flight when the fault started can still finish normally: judge from 3 s in
    # fail-open = a read that STARTED after the stop returned and FINISHED with a 2xx before the
    # start was issued: Redis was down for its whole life. One that waited and finished after
    # the start may have been checked against a live Redis.
    outage_reads = ([r for r in reads if fault.down <= r["t"] and r["t"] + r["ms"] / 1000 < fe]
                    if name == "fault-redis" else [])
    open_reads = [r for r in outage_reads if ok(r)]
    refused_reads = [r for r in outage_reads if str(r["status"]).startswith(REVOCATION_REFUSED)]
    late: dict = {}
    for r in rows:
        if r["t"] >= end - LATE_S:
            c = late.setdefault("read" if r["op"].startswith("read/") else r["op"], [0, 0])
            c[0 if ok(r) else 1] += 1

    def codes(op_prefix, lo, hi):
        c: dict = {}
        for r in rows:
            if r["op"].startswith(op_prefix) and lo <= r["t"] < hi:
                c[str(r["status"])] = c.get(str(r["status"]), 0) + 1
        return c

    windows = {w: {op: codes(op, lo, hi) for op in ("read/", "signup", "login", "ready")}
               for w, (lo, hi) in {"baseline": (0, fs), "fault": (fs, fe), "recovery": (fe, end)}.items()}
    lock = {}
    if name == "fault-lock":
        jobs = [r for r in reads if r["op"] == "read/jobs" and fault.down <= r["t"] < fe]  # sent once held
        other = [r for r in reads if r["op"] != "read/jobs" and fs <= r["t"] < fe]
        due_s = (fault.info.get("api_lock_timeout_ms") or 0) / 1000 + LOCK_SLACK_S
        lock = {"jobs_reads_in_fault": len(jobs),
                "jobs_timed_out": sum(1 for r in jobs if str(r["status"]).startswith("EXC")),
                "jobs_max_ms": max((r["ms"] for r in jobs), default=None),
                # the API's lock wait ran out: 503 with the lock's Retry-After, not a hang
                "jobs_done_in_fault": sum(1 for r in jobs if r["t"] + r["ms"] / 1000 < fe),
                "jobs_overdue": sum(1 for r in jobs if r["t"] + r["ms"] / 1000 >= fe and fe - r["t"] > due_s),
                "jobs_lock_503": sum(1 for r in jobs if str(r["status"]).startswith("503")
                                     and r.get("retry_after") == "3" and r["t"] + r["ms"] / 1000 < fe),
                "other_reads_in_fault": len(other),
                "other_not_2xx": sum(1 for r in other if not ok(r)),
                "other_p95_ms": sorted(r["ms"] for r in other)[int(0.95 * (len(other) - 1))] if other else None}
    problems = []
    if no_ref:
        problems.append(f"{no_ref} 5xx without a ref")
    if leaks:
        problems.append(f"{leaks} 5xx bodies with internals")
    if open_reads:
        problems.append(f"{len(open_reads)} signed-in reads succeeded with Redis down")
    if name == "fault-redis" and len(refused_reads) < MIN_OUTAGE_READS:
        problems.append(f"only {len(refused_reads)} of {len(outage_reads)} reads inside the outage got the "
                        f"revocation refusal: fail-closed not shown")
    if first_success_s is None:
        problems.append("no read succeeded after the fault")
    elif first_success_s > RECOVERY_LIMIT_S:
        problems.append(f"first read succeeded {first_success_s:.2f} s after the fault")
    if name == "fault-lock" and (lock["jobs_reads_in_fault"] < MIN_OUTAGE_READS
                                 or not fault.info.get("lock_waiters_max")):
        problems.append(f"lock not exercised: {lock['jobs_reads_in_fault']} jobs reads, "
                        f"{fault.info.get('lock_waiters_max')} waiters seen")
    if lock and not lock["other_reads_in_fault"]:
        problems.append("no reads of unrelated routes during the lock: collateral not shown")
    # a jobs read due while the lock was still held, with the API's lock_timeout on, must have
    # ended in the lock-timeout 503 (one sent near the end may still get its 200 after it)
    due = lock["jobs_done_in_fault"] + lock["jobs_overdue"] if lock else 0
    if lock and fault.info.get("api_lock_timeout_ms") and (
            due < MIN_OUTAGE_READS or lock["jobs_lock_503"] / due < 1 - COLLATERAL_LIMIT):
        problems.append(f"only {lock['jobs_lock_503']} of {due} jobs reads due got the "
                        f"lock-timeout 503 (Retry-After 3) with the API's lock_timeout on")
    if lock and lock["other_reads_in_fault"] and \
            lock["other_not_2xx"] / lock["other_reads_in_fault"] > COLLATERAL_LIMIT:
        problems.append(f"collateral: {lock['other_not_2xx']}/{lock['other_reads_in_fault']} "
                        f"reads of unrelated routes failed while jobs was locked")
    if recovery_s > RECOVERY_LIMIT_S:
        problems.append(f"requests still failing {recovery_s:.2f} s after the fault")
    for op in ("read", "signup", "login", "ready"):
        good, bad = late.get(op, [0, 0])
        if bad or not good:
            problems.append(f"{op}: {good} ok / {bad} failed in the last {LATE_S:.0f} s")
    for key in ("acked_missing", "acked_no_session", "duplicates", "login_failed", "retry_mismatch",
                "refused_but_created"):
        if recon[key]:
            problems.append(f"{key}={recon[key]}")
    # a fault nobody read through shows nothing about the application, whatever came after
    sent_in_fault = sum(1 for r in reads if fault.down <= r["t"] < fe)
    if sent_in_fault < MIN_OUTAGE_READS:
        problems.append(f"only {sent_in_fault} reads were sent while the fault was in effect")
    result = "INVALID" if base_bad or sent_in_fault < MIN_OUTAGE_READS else "FAIL" if problems else "PASS"
    return {"verdict": result, "problems": problems, "baseline_not_2xx": len(base_bad),
            "fault_window": [round(fs, 3), round(fe, 3)], "fault_down_at": round(fault.down, 3),
            "fault_info": fault.info, "no_ref_by_status": no_ref_by,
            "recovery_s": round(recovery_s, 1),
            "first_success_s": None if first_success_s is None else round(first_success_s, 1), "five_xx": len(five), "windows": windows,
            "outage_reads": len(outage_reads) if name == "fault-redis" else None,
            "outage_refused": len(refused_reads) if name == "fault-redis" else None,
            "late": {op: {"ok": g, "failed": b} for op, (g, b) in late.items()},
            "reconcile": recon, "lock": lock}
