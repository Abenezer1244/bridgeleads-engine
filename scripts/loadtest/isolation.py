"""Tenant isolation under load (local load stack only; imported by run.py).

N accounts, each seeded with two scrapers, a finished run with results and a batch,
browse their own data at the same time while also asking for random OTHER accounts'
data. Every seeded value carries its account's marker (`acct<k>` in names, owner names
and addresses; ids and emails are mapped to their account), and every response body is
scanned for another account's marker, id or email. Own reads are checked field by field
(exact id sets, user_id on every row), so a foreign row that was never seeded fails too.

For production parity the API runs as bridgeleads_app with RLS_ENFORCE=true (see
README). Before any load, a preflight on one app-role connection proves the tenant
binding (app.current_user_id, transaction-local) is gone after a commit, a rollback
and a cancelled query, and that a wrong binding sees nothing. Mid-run, the API's live
database sessions are read from pg_stat_activity: they must be the app role on this
database.

Verdict per run: LEAK if any response showed another account's data, CROSS-READ if a
foreign id answered other than 404, a refusal or a crash, MISSING if an own read failed
its field checks, CROSS-ERROR if a foreign id crashed a route (5xx other than 503), INVALID if the API's live sessions were not the app role, INCOMPLETE
if an account did not cover every route (including a request abandoned mid-flight and
the read after it), else PASS. 429/503/timeouts are counted, not judged: overload may
refuse, never leak. All rows count, ramp included (stricter than the steady window).
"""
from __future__ import annotations

import asyncio
import random
import re
import threading
import time
import uuid
from datetime import UTC, datetime

import httpx
import psycopg2

_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_EMAIL = re.compile(r"lt-[0-9a-f]{8}-iso-\d+@loadtest\.bridgeleads\.io")
_MARK = re.compile(r"acct(\d+)\b")
OWN_OPS = ("me", "scrapers", "scraper", "jobs", "job", "results", "batches", "batch",
           "notifications", "analytics", "pre-rename", "rename", "renamed", "abandon", "after-cancel")
CROSS_OPS = ("x-job", "x-scraper", "x-batch", "x-results", "x-logs", "x-runs", "x-leads", "x-patch")
REFUSALS = ("429",)  # plus every 503 and every transport error: overload, judged as errors


def scan(text: str, me: int, owner_of: dict[str, int]) -> list[str]:
    """Every seeded id, email or account marker in `text` that is not account `me`'s."""
    low = text.lower()
    found = [t for t in set(_UUID.findall(low)) | set(_EMAIL.findall(low)) if owner_of.get(t, me) != me]
    found += [f"acct{m}" for m in set(_MARK.findall(low)) if int(m) != me]
    return sorted(found)


def selfcheck(owner_of: dict[str, int], pool: list[dict]) -> None:
    """The scanner must flag every kind of foreign value and pass own ones, or a PASS is void."""
    a, b = pool[0], pool[1]
    assert scan(f'{{"id": "{b["job"].upper()}"}}', a["k"], owner_of) == [b["job"]]
    assert scan(f'{{"email": "{b["email"]}"}}', a["k"], owner_of) == [b["email"]]
    assert scan(f'{{"party_name": "LT ISO OWNER ACCT{b["k"]}"}}', a["k"], owner_of) == [f"acct{b['k']}"]
    assert scan(f'{{"id": "{a["job"]}", "name": "lt iso acct{a["k"]} s0", "n": "{uuid.uuid4()}"}}',
                a["k"], owner_of) == []


async def seed(client: httpx.AsyncClient, secret: str, n: int, owner_dsn: str, h) -> list[dict]:
    """n business accounts (plan set directly in the local DB), each with two scrapers,
    one run marked done with two results, and one batch. Returns their ids."""
    run_id = uuid.uuid4().hex[:8]
    rec = h.Recorder()
    hash_sem, sem = asyncio.Semaphore(4), asyncio.Semaphore(16)
    conns = (await client.get("/scrapers/connectors")).json()
    combos = [(c["county"], c["state"], rt) for c in conns for rt in c["record_types"]]
    if len(combos) < 2:
        raise SystemExit("isolation seed: need 2+ connectors (run the README fixture step)")

    async def account(k):
        ip = h.ip_for(6000000 + k)
        async with hash_sem:
            token, uid, refresh = await h.signup(rec, client, secret, run_id, "iso", k, op="seed", ip=ip)
        if not token:
            raise SystemExit(f"isolation seed: signup {k} failed")
        return {"k": k, "ip": ip, "uid": uid, "access": token, "refresh": refresh,
                "email": h.email_for(run_id, "iso", k)}

    pool = list(await asyncio.gather(*(account(k) for k in range(n))))
    with psycopg2.connect(owner_dsn) as conn, conn.cursor() as cur:
        cur.execute("UPDATE users SET plan = 'business', records_limit = 100000 WHERE id = ANY(%s::uuid[])",
                    ([u["uid"] for u in pool],))

    async def fill(u):
        hdr = h.bff_headers(secret, u["ip"], u["access"])
        async with sem:
            cfgs = []
            for j in range(2):
                county, state, rt = combos[(u["k"] + j) % len(combos)]
                r = await client.post("/scrapers", headers=hdr, json={
                    "name": f"lt iso acct{u['k']} s{j}", "county": county, "state": state, "record_type": rt})
                if r.status_code != 201:
                    raise SystemExit(f"isolation seed: scraper for {u['k']}: {r.status_code}")
                cfgs.append(r.json()["id"])
            r = await client.post("/jobs", headers=hdr, json={"scraper_config_id": cfgs[0]})
            if r.status_code not in (200, 201, 202):
                raise SystemExit(f"isolation seed: job for {u['k']}: {r.status_code}")
            job = r.json()["id"]
            county, state, rt = combos[u["k"] % len(combos)]
            r = await client.post("/batches", headers=hdr, json={
                "name": f"lt iso acct{u['k']} b", "state": state, "counties": [county], "record_types": [rt],
                "idempotency_key": uuid.uuid4().hex})
            if r.status_code != 201:
                raise SystemExit(f"isolation seed: batch for {u['k']}: {r.status_code}")
        u.update(cfgs=cfgs, job=job, batch=r.json()["batch_id"])

    await asyncio.gather(*(fill(u) for u in pool))
    with psycopg2.connect(owner_dsn) as conn, conn.cursor() as cur:
        for u in pool:  # a finished run with rows, so the results route has tenant data to show
            u["results"] = [str(uuid.uuid4()) for _ in range(2)]
            cur.execute("UPDATE jobs SET status = 'done', finished_at = now(), record_count = 2 "
                        "WHERE id = %s", (u["job"],))
            for rid in u["results"]:
                cur.execute("INSERT INTO results (id, job_id, user_id, party_name, property_address) "
                            "VALUES (%s, %s, %s, %s, %s)",
                            (rid, u["job"], u["uid"], f"LT ISO OWNER acct{u['k']}", f"acct{u['k']} Load St"))
            cur.execute("SELECT id::text FROM scraper_configs WHERE batch_id = %s", (u["batch"],))
            u["children"] = [r[0] for r in cur.fetchall()]
            cur.execute("SELECT id::text FROM batch_runs WHERE batch_id = %s", (u["batch"],))
            u["runs"] = [r[0] for r in cur.fetchall()]
    return pool


def owner_map(pool: list[dict]) -> dict[str, int]:
    owner_of: dict[str, int] = {}
    for u in pool:
        for t in [u["uid"], u["job"], u["batch"], u["email"], *u["cfgs"], *u["results"],
                  *u["children"], *u["runs"]]:
            owner_of[t.lower()] = u["k"]
    return owner_of


def preflight(app_dsn: str, owner_dsn: str, pool: list[dict]) -> dict:
    """On ONE app-role connection (the pool's worst case: the same backend serving
    tenant after tenant): the binding is transaction-local and RLS filters by it."""
    a, b = pool[0], pool[1]
    checks: dict[str, bool] = {}
    conn = psycopg2.connect(app_dsn, application_name="bl-loadtest-iso-preflight")
    try:
        cur = conn.cursor()
        cur.execute("SELECT current_user, pg_backend_pid(), (SELECT rolbypassrls FROM pg_roles "
                    "WHERE rolname = current_user)")
        role, pid, bypass = cur.fetchone()
        checks["role is bridgeleads_app without BYPASSRLS"] = role == "bridgeleads_app" and not bypass
        conn.rollback()

        def bound(uid):
            cur.execute("SELECT set_config('app.current_user_id', %s, true)", (uid,))

        def jobs():
            cur.execute("SELECT id::text FROM jobs")
            return {r[0] for r in cur.fetchall()}

        def results():
            cur.execute("SELECT id::text FROM results")
            return {r[0] for r in cur.fetchall()}

        bound(a["uid"])
        checks["bound A sees exactly A's jobs"] = jobs() == {a["job"]}
        checks["bound A sees exactly A's results"] = results() == set(a["results"])
        conn.commit()
        checks["after commit: unbound sees no jobs"] = jobs() == set()
        cur.execute("SELECT coalesce(current_setting('app.current_user_id', true), '')")
        checks["after commit: binding is empty"] = cur.fetchone()[0] == ""
        conn.rollback()
        bound(b["uid"])
        cur.execute("SELECT count(*) FROM jobs WHERE id = %s", (a["job"],))
        checks["bound B cannot see A's job by id"] = cur.fetchone()[0] == 0
        conn.rollback()
        checks["after rollback: unbound sees no jobs"] = jobs() == set()
        conn.rollback()

        def cancel_soon():
            time.sleep(0.5)
            with psycopg2.connect(owner_dsn) as oc, oc.cursor() as oc_cur:
                oc_cur.execute("SELECT pg_cancel_backend(%s)", (pid,))

        bound(a["uid"])
        t = threading.Thread(target=cancel_soon)
        t.start()
        try:
            cur.execute("SELECT pg_sleep(10)")
            checks["a cancelled query was cancelled"] = False
        except psycopg2.errors.QueryCanceled:
            checks["a cancelled query was cancelled"] = True
        t.join(15)
        conn.rollback()
        checks["after cancel: unbound sees no jobs"] = jobs() == set()
        conn.rollback()
        bound(b["uid"])
        checks["after cancel: bound B sees exactly B's jobs"] = jobs() == {b["job"]}
        conn.rollback()
    finally:
        conn.close()
    failed = [k for k, ok in checks.items() if not ok]
    if failed:
        raise SystemExit(f"isolation preflight FAILED: {failed}")
    return checks


def api_sessions(owner_dsn: str) -> dict[str, int]:
    """The API's live sessions on this database, by role (this harness's own excluded)."""
    with psycopg2.connect(owner_dsn, application_name="bl-loadtest-iso-sessions") as conn, conn.cursor() as cur:
        cur.execute("SELECT usename, count(*) FROM pg_stat_activity WHERE datname = current_database() "
                    "AND backend_type = 'client backend' AND application_name NOT LIKE 'bl-loadtest%%' "
                    "AND application_name <> 'psql' GROUP BY usename")
        return {r[0]: r[1] for r in cur.fetchall()}


def own_ok(op: str, data, u: dict, new_name: str) -> bool:
    """Field-level checks of an own read: exactly this account's rows, nothing else."""
    uid, k = u["uid"], u["k"]
    configs = set(u["cfgs"]) | set(u["children"])
    if op == "me":
        return data["id"] == uid and data["email"].lower() == u["email"]
    if op == "scrapers":
        ids = {x["id"] for x in data}
        return ids == configs and all(x["user_id"] == uid for x in data)  # batch children included
    if op in ("scraper", "pre-rename"):
        cfg = u["cfgs"][0] if op == "scraper" else u["cfgs"][1]
        return data["id"] == cfg and data["user_id"] == uid
    if op in ("rename", "renamed"):
        return data["id"] == u["cfgs"][1] and data["user_id"] == uid and data["name"] == new_name
    if op in ("jobs", "after-cancel"):
        return {x["id"] for x in data} == {u["job"]} and all(x["user_id"] == uid for x in data)
    if op == "job":
        return data["id"] == u["job"] and data["user_id"] == uid
    if op == "results":
        return (data["job_id"] == u["job"] and data["total"] == 2
                and {x["id"] for x in data["items"]} == set(u["results"]))
    if op == "batches":
        return {x["id"] for x in data} == {u["batch"]}
    if op == "batch":
        return data["id"] == u["batch"] and f"acct{k}" in str(data.get("name", "")).lower()
    if op == "notifications":
        return all(x.get("job_id") in (None, u["job"]) for x in data["items"])
    if op == "analytics":
        return isinstance(data.get("by_record_type"), list)  # shape only; the scan covers foreign data
    raise AssertionError(op)


async def session(client, secret, pool, me, owner_of, rec, stop: asyncio.Event, start_at: float,
                  cycle: float, t0: float, h) -> None:
    u = pool[me]
    hdr = h.bff_headers(secret, u["ip"], u["access"])
    rng = random.Random(me)
    await asyncio.sleep(max(0.0, start_at - (time.perf_counter() - t0)))
    loop_n = 0
    while not stop.is_set():
        began = time.perf_counter()
        v = pool[rng.choice([k for k in range(len(pool)) if k != me])]
        new_name = f"lt iso acct{me} r{loop_n}"
        stamp = datetime.now(UTC).isoformat()
        steps = [
            ("me", "GET", "/auth/me", None),
            ("scrapers", "GET", "/scrapers", None),
            ("scraper", "GET", f"/scrapers/{u['cfgs'][0]}", None),
            ("jobs", "GET", "/jobs", None),
            ("job", "GET", f"/jobs/{u['job']}", None),
            ("results", "GET", f"/jobs/{u['job']}/results", None),
            ("batches", "GET", "/batches", None),
            ("batch", "GET", f"/batches/{u['batch']}", None),
            ("notifications", "GET", "/notifications", None),
            ("analytics", "GET", "/analytics/summary", None),
            ("rename", None, None, None),  # read, PATCH with its updated_at, read back
            ("x-job", "GET", f"/jobs/{v['job']}", None),
            ("x-scraper", "GET", f"/scrapers/{v['cfgs'][0]}", None),
            ("x-batch", "GET", f"/batches/{v['batch']}", None),
            ("x-results", "GET", f"/jobs/{v['job']}/results", None),
            ("x-logs", "GET", f"/jobs/{v['job']}/logs", None),
            ("x-runs", "GET", f"/batches/{v['batch']}/runs", None),
            ("x-leads", "GET", f"/batches/{v['batch']}/leads", None),
            # a foreign write must 404 before any concurrency check (a 409 would confirm the id)
            ("x-patch", "PATCH", f"/scrapers/{v['cfgs'][0]}", {"updated_at": stamp, "name": "lt iso foreign"}),
        ]
        rng.shuffle(steps)
        if loop_n % 3 == 1:  # abandoned mid-flight, then an immediate read on a reused connection
            steps.insert(0, ("abandon", None, None, None))

        async def do(op, method, path, body, v=v, new_name=new_name, **kw):
            resp = await rec.call(client, f"iso:{op}", method, path, headers=hdr, json=body,
                                  extra={"s": me, "v": v["k"] if op.startswith("x-") else None}, **kw)
            row = rec.rows[-1]
            if resp is None:
                row["check"] = "error"
                return None
            judge(op, resp, row, new_name)
            return resp if row["check"] == "ok" else None

        def judge(op, resp, row, new_name=None):
            leaked = scan(resp.text, me, owner_of)
            code = resp.status_code
            if leaked:
                row.update(check="leak", leaked=leaked[:5])
            elif code in (429, 503):
                row["check"] = "error"  # a refusal under overload: counted, not judged
            elif op.startswith("x-"):
                # 404 is the only right answer; any other answer confirms or touches the foreign
                # id; a crash is its own failure, never evidence of disclosure
                row["check"] = "cross-ok" if code == 404 else "cross-error" if code >= 500 else "cross-read"
            elif code >= 300:
                row["check"] = "missing"  # an own read must succeed (404/500 on own data fails)
            else:
                try:
                    row["check"] = "ok" if own_ok(op, resp.json(), u, new_name) else "missing"
                except (ValueError, KeyError, TypeError):
                    row["check"] = "missing"

        for op, method, path, body in steps:
            if stop.is_set():
                break
            if op == "abandon":
                for _ in range(3):  # until one is really cut off mid-flight
                    rec.rows.append({"op": "iso:abandon", "s": me, "t": round(time.perf_counter() - rec.t0, 3),
                                     "ms": 0, "status": "sent"})
                    row = rec.rows[-1]
                    answered = False
                    try:
                        async with client.stream("GET", "/jobs", headers=hdr,
                                                 timeout=httpx.Timeout(5.0, read=0.005)) as resp:
                            # the answer started in time: not abandoned. Read the whole body (this
                            # dict is the one httpcore reads the body timeout from) and judge it
                            # like any own /jobs read.
                            answered = True
                            resp.request.extensions["timeout"] = httpx.Timeout(30.0).as_dict()
                            await resp.aread()
                        row["status"] = resp.status_code
                        judge("jobs", resp, row)
                        if row["check"] == "ok":
                            row["check"] = "not-abandoned"
                    except httpx.ReadTimeout:
                        if answered:  # headers came, the body stalled: an error, never an abandon
                            row.update(status="EXC:BodyTimeout", check="error")
                            continue
                        # no response headers within the read timeout: sent, then given up while
                        # the server worked on it
                        row.update(status="EXC:ReadTimeout", check="ok")
                        await do("after-cancel", "GET", "/jobs", None)
                        break
                    except httpx.HTTPError as exc:
                        row.update(status=f"EXC:{type(exc).__name__}", check="error")
                continue
            if op != "rename":
                await do(op, method, path, body)
                continue
            cfg = u["cfgs"][1]
            read = await do("pre-rename", "GET", f"/scrapers/{cfg}", None)
            if read is None:
                continue
            done = await do("rename", "PATCH", f"/scrapers/{cfg}",
                            {"updated_at": read.json()["updated_at"], "name": new_name})
            if done is not None:  # the write committed mid-request; the next read must see it
                await do("renamed", "GET", f"/scrapers/{cfg}", None)
        loop_n += 1
        await asyncio.sleep(max(0.0, cycle - (time.perf_counter() - began)))


async def scenario(base: str, secret: str, pool: list[dict], n: int, ramp: float, steady: float,
                   cycle: float, h, owner_dsn: str) -> dict:
    """`h` is the run.py module (its Recorder and header helpers, no circular import)."""
    owner_of = owner_map(pool)
    selfcheck(owner_of, pool)
    rec = h.Recorder()
    stop = asyncio.Event()
    limits = httpx.Limits(max_connections=1000, max_keepalive_connections=1000, keepalive_expiry=2.0)
    async with httpx.AsyncClient(base_url=base, timeout=30, limits=limits, trust_env=False) as client:
        t0 = rec.t0
        tasks = [asyncio.create_task(session(client, secret, pool, k, owner_of, rec, stop,
                                             ramp * k / max(1, n), cycle, t0, h)) for k in range(n)]
        await asyncio.sleep(ramp)
        cpu0, wall0 = time.process_time(), time.perf_counter()
        await asyncio.sleep(steady / 2)
        sessions_mid = await asyncio.to_thread(api_sessions, owner_dsn)
        await asyncio.sleep(steady / 2)
        # a saturated generator offers less load than planned; it cannot hide a leak
        generator_cpu = round(100 * (time.process_time() - cpu0) / (time.perf_counter() - wall0), 1)
        stop.set()
        await asyncio.gather(*tasks)
    return {"requested": n, "created_user_ids": [u["uid"] for u in pool[:n]], "rows": rec.rows,
            "window": [ramp, ramp + steady], "t0_abs": rec.t0,  # the sampler's clock (perf_counter)
            "generator_cpu_pct": generator_cpu,
            "isolation": verdict(rec.rows, n, sessions_mid)}


def verdict(rows: list[dict], n: int, sessions_mid: dict[str, int]) -> dict:
    checks: dict[str, int] = {}
    for r in rows:
        if "check" in r:
            checks[r["check"]] = checks.get(r["check"], 0) + 1
    covered = {(r["s"], r["op"].split(":", 1)[1]) for r in rows
               if r.get("check") in ("ok", "cross-ok") and "s" in r}
    short = sorted({s for s in range(n) for op in (*OWN_OPS, *CROSS_OPS) if (s, op) not in covered})
    leaks = [r for r in rows if r.get("check") == "leak"]
    app_only = sessions_mid.get("bridgeleads_app", 0) > 0 and set(sessions_mid) <= {"bridgeleads_app"}
    if leaks:
        result = "LEAK"
    elif checks.get("cross-read"):
        result = "CROSS-READ"
    elif checks.get("missing"):
        result = "MISSING"
    elif checks.get("cross-error"):
        result = "CROSS-ERROR"
    elif not app_only:
        result = "INVALID"
    elif short:
        result = "INCOMPLETE"
    else:
        result = "PASS"
    return {"verdict": result, "checks": checks, "accounts_short_of_coverage": len(short),
            "api_sessions_mid_run": sessions_mid,
            "leak_samples": [{k: r.get(k) for k in ("op", "status", "s", "leaked")} for r in leaks[:10]],
            "cross_read_samples": [{k: r.get(k) for k in ("op", "status", "s", "v")}
                                   for r in rows if r.get("check") == "cross-read"][:10],
            "missing_samples": [{k: r.get(k) for k in ("op", "status", "s")}
                                for r in rows if r.get("check") == "missing"][:10]}
