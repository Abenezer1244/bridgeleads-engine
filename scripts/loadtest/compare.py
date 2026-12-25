"""Compare two load-test artifact folders and check the fixed pass/fail thresholds.

    python scripts/loadtest/compare.py docs/loadtest/baseline docs/loadtest/phase1a --thresholds
    python scripts/loadtest/compare.py --tiers docs/loadtest/tiers

Prints one before/after row per scenario and operation. With --thresholds it also
judges the AFTER folder against the thresholds below (set in
tasks/gates-prelaunch-scale.md before any fix was measured) and exits 1 on a miss.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

THRESHOLDS = [
    # (scenario, description, predicate over the summary)
    ("signup-100", "100/100 accounts created", lambda s: s["created"] == 100),
    ("signup-100", "100 signups and the health probe sent, every answer 2xx",
     lambda s: sent(s, signup=100) and all_2xx(s)),
    ("signup-100", "health probe p99 < 250 ms during the burst", lambda s: op(s, "health-probe")["p99_ms"] < 250),
    ("mix", "100/100 accounts created", lambda s: s["created"] == 100),
    ("mix", "dashboard GET p95 < 1000 ms during the signup burst", lambda s: op(s, "dashboard")["p95_ms"] < 1000),
    # 500 = each of the 100 readers finishing at least one five-GET dashboard
    ("mix", "100 signups, 50 logins, 500+ dashboard GETs and the health probe sent, every answer 2xx",
     lambda s: sent(s, signup=100, login=50) and op(s, "dashboard")["count"] >= 500 and all_2xx(s)),
]


# Traffic tiers (traffic-N-rK.json), fixed before the first tier run (2026-12-12).
# A run is INVALID (neither pass nor fail) when the load generator itself lagged or a
# measurement is missing.
TIER_VALIDITY = [
    ("effective API DB cap recorded", lambda d, s, n, st: d.get("api_db_conns") is not None),
    ("generator CPU measured and < 85% of a core",
     lambda d, s, n, st: s["resources"]["generator_cpu_pct"] is not None and s["resources"]["generator_cpu_pct"] < 85),
    ("generator event-loop lag p99 < 100 ms", lambda d, s, n, st: op(s, "gen-lag")["p99_ms"] < 100),
    ("probe ticks missed by the generator <= 1% of schedule (each shard)",
     lambda d, s, n, st: max(missed(d, g) for g in shard_ids(d)) <= 0.01 * st / 0.05),
    # sharded runs (2026-12-15 on) record these; earlier runs have no shards and skip them
    ("every generator shard CPU < 85% of a core",
     lambda d, s, n, st: all(c < 85 for c in d.get("generator_cpu_pct_by_shard", [0]))),
    ("every shard started within 100 ms of the agreed instant",
     lambda d, s, n, st: all(x < 100 for x in d.get("late_start_ms_by_shard", [0]))),
    ("generator wake lateness p99 < 100 ms (each shard)",
     lambda d, s, n, st: "shards" not in d or max(late_p99(d, g) for g in shard_ids(d)) < 100),
    ("auth requests sent within 250 ms of their schedule (p99)",
     lambda d, s, n, st: "shards" not in d or dispatch_p99(d) < 250),
    ("no API process restarted, and every configured worker was serving",
     lambda d, s, n, st: "shards" not in d or (d["api_processes"]["restarted"] == []
                                              and d["api_processes"]["workers_seen"] == d.get("api_workers"))),
    ("API CPU and DB connection readings present",
     lambda d, s, n, st: s["resources"]["api_cpu_pct_mean"] is not None and s["resources"]["pg_conns_max"] is not None),
]
TIER_GATES = [
    ("every one of the N sessions ran a dashboard cycle in the window",
     lambda d, s, n, st: op(s, "dashboard-cycle").get("sessions") == n),
    ("dashboard GETs all 200", lambda d, s, n, st: only(s, "dashboard", {"200"})),
    ("each dashboard endpoint p95 < 1000 ms",
     lambda d, s, n, st: max(v if v is not None else float("inf")
                             for v in op(s, "dashboard").get("p95_ms_by_path", {"none": None}).values()) < 1000),
    ("full dashboard (5 GETs) all ok, p95 < 2500 ms",
     lambda d, s, n, st: only(s, "dashboard-cycle", {"ok"}) and op(s, "dashboard-cycle")["p95_ms"] < 2500),
    ("health probes all 200, >= 90% of schedule, p99 < 250 ms",
     lambda d, s, n, st: only(s, "health-probe", {"200"}) and op(s, "health-probe")["count"] >= 0.9 * st / 0.05
     and op(s, "health-probe")["p99_ms"] < 250),
    ("every planned signup and login was sent (and at least one of each)", lambda d, s, n, st: auth_sent(d, s)),
    ("signups 201 or 503 auth-busy only", lambda d, s, n, st: only(s, "signup", {"201", "503:auth-busy"})),
    ("every signup that got a 201 is an account of its own", lambda d, s, n, st: distinct_accounts(d)),
    ("logins 200 or 503 auth-busy only", lambda d, s, n, st: only(s, "login", {"200", "503:auth-busy"})),
    ("auth-busy <= 5% of signup+login attempts", lambda d, s, n, st: busy_share(s) <= 0.05),
]


def distinct_accounts(data: dict) -> bool:
    """As many different account ids as 201s in the whole run, none of them a seeded one."""
    created = data["created_user_ids"]
    acked = sum(1 for r in data["rows"] if r["op"] == "signup" and str(r["status"]) == "201")
    return len(set(created) - set(data["seeded_user_ids"])) == len(created) == acked


def auth_sent(data: dict, s: dict) -> bool:
    """Each event scheduled inside the window has its request row, matched by its scheduled
    time (plan_t), not its rounded actual start. Legacy rows without plan_t: count by start."""
    w, planned = data["window"], s["planned_auth_in_window"]
    for kind in ("signup", "login"):
        rows = [r for r in data["rows"] if r["op"] == kind]
        if rows and all("plan_t" in r for r in rows):
            sent = len({r["plan_t"] for r in rows if w[0] <= r["plan_t"] < w[1]})
        else:
            sent = op(s, kind)["count"]
        if not (sent == planned[kind] >= 1):
            return False
    return True


def shard_ids(data: dict) -> range:
    return range(data.get("shards", 1))


def in_window(data: dict, r: dict) -> bool:
    return data["window"][0] <= r["t"] < data["window"][1]


def missed(data: dict, shard: int | None = None) -> int:
    return int(sum(r["ms"] for r in data["rows"] if r["op"] == "probe-missed" and in_window(data, r)
                   and (shard is None or r.get("g", 0) == shard)))


def _p99(values: list[float]) -> float:
    values = sorted(values)
    return values[min(len(values) - 1, max(0, round(0.99 * len(values) + 0.5) - 1))] if values else float("inf")


def late_p99(data: dict, shard: int) -> float:
    return _p99([r["ms"] for r in data["rows"]
                 if r["op"] == "gen-late" and r.get("g", 0) == shard and in_window(data, r)])


def dispatch_p99(data: dict) -> float:
    w = data["window"]
    return _p99([(r["t"] - r["plan_t"]) * 1000 for r in data["rows"]
                 if r["op"] in ("signup", "login") and "plan_t" in r and w[0] <= r["plan_t"] < w[1]])


def served_rate_per_session(s: dict, n: int, steady: float | None = None) -> float:
    """Successful dashboard GETs per session per second over the window (from counts, not the
    rounded ok_rps, when the window length is given)."""
    d = op(s, "dashboard")
    if steady:
        return d["codes"].get("200", 0) / steady / n
    return (d.get("ok_rps") or 0) / n


def expect_config(folder: Path, data: dict, workers: int | None, cpus: float | None, shards: int | None,
                  mem: int | None = None) -> None:
    """The run must have used the configuration the tier was meant to measure."""
    for key, want in (("api_workers", workers), ("api_cpus", cpus), ("shards", shards), ("api_mem_bytes", mem)):
        if want is not None and data.get(key) != want:
            raise SystemExit(f"{folder}: {key}={data.get(key)!r}, expected {want!r}")


def op(summary: dict, name: str) -> dict:
    return summary["ops"].get(name, {"count": 0, "codes": {}, "p95_ms": float("inf"), "p99_ms": float("inf")})


def only(summary: dict, name: str, allowed: set[str]) -> bool:
    return set(op(summary, name)["codes"]) <= allowed


def busy_share(summary: dict) -> float:
    attempts = op(summary, "signup")["count"] + op(summary, "login")["count"]
    busy = sum(op(summary, k)["codes"].get("503:auth-busy", 0) for k in ("signup", "login"))
    return busy / attempts if attempts else 0.0


def judge_tiers(folder: Path, expect_repeats: int, expect_tiers: list[int], legacy: bool = False,
                min_rate: float | None = None, workers: int | None = None, cpus: float | None = None,
                shards: int | None = None, mem: int | None = None) -> list[float]:
    """One line per run and one verdict per tier. A tier PASSes only with exactly one run for
    each repeat 1..expect_repeats, all valid and passing; every expected tier must be there.
    Exits 1 unless every expected tier PASSes. Files without an invocation id (recorded before
    it existed) are judged only with legacy=True, which trusts that they are one run each.
    min_rate: also require served dashboard GETs per session per second >= min_rate (the
    scaling gate: a closed loop slows down instead of failing, so latency gates alone miss it)."""
    runs: dict[int, list[str]] = {}
    repeats: dict[int, list[int]] = {}
    caps, steadies = set(), set()
    invocations: dict[int, set] = {}
    rates: list[float] = []
    for path in sorted(folder.glob("traffic-*-r*.json")):
        data = json.loads(path.read_text())
        s, n, st = data["summary"], data["requested"], data["steady_s"]
        expect_config(path, data, workers, cpus, shards, mem)
        caps.add((data.get("api_db_conns"), data.get("api_workers"), data.get("api_cpus"), data.get("api_mem_bytes")))
        steadies.add((data["steady_s"], tuple(data["window"])))
        repeats.setdefault(n, []).append(data.get("repeat"))
        invocations.setdefault(n, set()).add(data.get("invocation"))
        invalid = [d for d, f in TIER_VALIDITY if not f(data, s, n, st)]
        failed = [d for d, f in TIER_GATES if not f(data, s, n, st)]
        rate = served_rate_per_session(s, n, st if "shards" in data else None)
        rates.append(rate)
        if min_rate is not None and not rate >= min_rate:
            failed.append(f"served dashboard GETs per session >= {min_rate}/s (got {rate:.4f})")
        verdict = "INVALID" if invalid else ("FAIL" if failed else "PASS")
        runs.setdefault(n, []).append(verdict)
        d, c, h = op(s, "dashboard"), op(s, "dashboard-cycle"), op(s, "health-probe")
        print(f"{path.stem:18} {verdict:7} dash p95={d['p95_ms']} by_path_max={max((v or 0) for v in d.get('p95_ms_by_path', {0: 0}).values())} "
              f"ok_rps={d.get('ok_rps')} cycle p95={c['p95_ms']} health p99={h['p99_ms']} busy={busy_share(s):.1%} "
              f"api_cpu={s['resources']['api_cpu_pct_mean']} pg_conns_max={s['resources']['pg_conns_max']} "
              f"gen_cpu={s['resources']['generator_cpu_pct']} missed={missed(data)} "
              f"rate/session={rate:.4f}")
        if "shards" in data:
            cpu = sorted(data["api_processes"]["cpu_s_in_window"].values(), reverse=True)
            print(f"    shards={data['shards']} late_p99={[late_p99(data, g) for g in shard_ids(data)]} "
                  f"dispatch_p99={dispatch_p99(data):.0f} api_proc_cpu_s={cpu}")
        for msg in invalid + failed:
            print(f"    - {msg}")
    if not runs:
        raise SystemExit(f"no traffic-*-r*.json in {folder}")
    if len(caps) != 1 or len(steadies) != 1:
        raise SystemExit(f"runs in {folder} mix configurations (caps {caps}, windows {steadies}): judge one at a time")
    cap, workers_, cpus_, mem_ = caps.pop()
    print(f"API_DB_CONNECTIONS_PER_PROCESS={cap} api_workers={workers_} api_cpus={cpus_} api_mem_bytes={mem_}")
    verdicts_all = []
    for n in sorted(set(expect_tiers) | set(runs)):
        verdicts = runs.get(n, [])
        if n not in expect_tiers:
            tier = "UNEXPECTED"
        elif (sorted(repeats.get(n, [])) != list(range(1, expect_repeats + 1)) or len(invocations[n]) != 1
              or (not all(invocations[n]) and not legacy)):
            tier = "INCOMPLETE"  # a missing repeat, or repeats from different run.py calls
        elif "INVALID" in verdicts:
            tier = "INVALID"
        else:
            tier = "PASS" if set(verdicts) == {"PASS"} else "FAIL"
        verdicts_all.append(tier)
        print(f"TIER {n:5} {tier} ({len(verdicts)} runs: {verdicts})")
    if set(verdicts_all) != {"PASS"}:
        raise SystemExit(1)
    return rates


def calibrate(single: Path, sharded: Path, shards: int) -> None:
    """Sharding is neutral only if the same tier PASSes 3/3 both ways on one API configuration
    with paired repeats and windows, and the sharded mean rate per session is within 5% of the
    single-generator one. Prints the single-generator mean: the scaling gate's baseline."""
    a = judge_tiers(single, 3, [100], shards=1)
    b = judge_tiers(sharded, 3, [100], shards=shards)
    cfg = set()
    for folder in (single, sharded):
        for path in sorted(folder.glob("traffic-100-r*.json")):
            d = json.loads(path.read_text())
            cfg.add((d["api_db_conns"], d["api_workers"], d["api_cpus"], d["api_mem_bytes"], tuple(d["window"])))
    if len(cfg) != 1:
        raise SystemExit(f"calibration folders differ in API configuration or window: {cfg}")
    cap, workers, cpus, mem, _ = next(iter(cfg))
    if not (cap and workers and cpus and mem):  # all measured from the container, none missing
        raise SystemExit(f"calibration needs measured cap, workers, CPU and memory limits: {cfg}")
    ma, mb = sum(a) / len(a), sum(b) / len(b)
    print(f"CALIBRATION single mean rate/session={ma:.4f} sharded={mb:.4f} diff={(mb - ma) / ma:+.1%}")
    if abs(mb - ma) > 0.05 * ma:
        raise SystemExit("CALIBRATION FAIL: sharding changes the measured rate by more than 5%")
    print(f"CALIBRATION PASS: scaling gate --min-rate {0.9 * ma:.4f}")


def sent(summary: dict, **counts: int) -> bool:
    return summary["burst_probed"] and all(op(summary, k)["count"] == n for k, n in counts.items())


def all_2xx(summary: dict) -> bool:
    """A 401 or 429 is a failed request as much as a 5xx: a refused reader loads nothing."""
    return all(code.startswith("2") for o in summary["ops"].values() for code in o["codes"])


def load(folder: Path) -> dict[str, dict]:
    out = {}
    for p in sorted(folder.glob("*.json")):
        data = json.loads(p.read_text())
        burst = min((r["t"] for r in data["rows"] if r["op"] == "signup"), default=float("inf"))
        out[p.stem] = {
            **data["summary"],
            # counted again from the ids: older summaries counted an account returned twice as two
            "created": len(set(data["created_user_ids"])),
            # probing starts 200 ms before the burst: a probe answered before it measured nothing
            "burst_probed": any(r["op"] == "health-probe" and r["t"] + r["ms"] / 1000 > burst for r in data["rows"])}
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("before", nargs="?")
    ap.add_argument("after", nargs="?")
    ap.add_argument("--thresholds", action="store_true")
    ap.add_argument("--tiers", metavar="FOLDER", help="judge traffic-tier runs in FOLDER and stop")
    ap.add_argument("--expect-repeats", type=int, default=3, help="runs each tier must have")
    ap.add_argument("--expect-tiers", default="100,150,250,500,1000", help="tiers that must all be present")
    ap.add_argument("--legacy", action="store_true", help="accept runs recorded before invocation ids existed")
    ap.add_argument("--min-rate", type=float, help="scaling gate: served dashboard GETs/s per session")
    ap.add_argument("--expect-workers", type=int)
    ap.add_argument("--expect-cpus", type=float)
    ap.add_argument("--expect-shards", type=int)
    ap.add_argument("--expect-mem-bytes", type=int)
    ap.add_argument("--calibrate", nargs=3, metavar=("SINGLE", "SHARDED", "K"),
                    help="check sharding is neutral at 100 sessions and print the scaling baseline")
    args = ap.parse_args()
    if args.calibrate:
        calibrate(Path(args.calibrate[0]), Path(args.calibrate[1]), int(args.calibrate[2]))
        return
    if args.tiers:
        judge_tiers(Path(args.tiers), args.expect_repeats, [int(x) for x in args.expect_tiers.split(",")],
                    args.legacy, args.min_rate, args.expect_workers, args.expect_cpus, args.expect_shards,
                    args.expect_mem_bytes)
        return
    if not (args.before and args.after):
        ap.error("before and after folders are required without --tiers")
    before, after = load(Path(args.before)), load(Path(args.after))
    print(f"{'scenario':14} {'op':14} {'metric':8} {'before':>10} {'after':>10}")
    for name in after:
        b, a = before.get(name), after[name]
        for op in a["ops"]:
            for metric in ("p50_ms", "p95_ms", "p99_ms", "max_ms"):
                bv = b["ops"].get(op, {}).get(metric) if b else None
                print(f"{name:14} {op:14} {metric:8} {str(bv):>10} {str(a['ops'][op][metric]):>10}")
            bc = b["ops"].get(op, {}).get("codes") if b else None
            print(f"{name:14} {op:14} {'codes':8} {str(bc):>10} -> {a['ops'][op]['codes']}")
        print(f"{name:14} {'created':14} {'':8} {str(b['created'] if b else None):>10} {a['created']:>10}")
    if not args.thresholds:
        return
    failures = 0
    for name, desc, pred in THRESHOLDS:
        for label, data in (("before", before), ("after", after)):
            ok = name in data and pred(data[name])
            print(f"[{'PASS' if ok else 'FAIL'}] {label:6} {name}: {desc}")
            failures += (label == "after" and not ok)
    if failures:
        raise SystemExit(1)
    print("THRESHOLDS PASS")


if __name__ == "__main__":
    main()
