# Local load tests

A repeatable load harness for the local stack, and for one approved staging target. It never
touches production: there is no URL argument, and `target.py` alone decides where it may go.

## Staging (`--target staging`): not approved yet, so it refuses
`target.py` holds `STAGING = None`. To approve a target, in one reviewed commit:
1. Create staging with its OWN database, Redis, BFF secret and Stripe TEST keys; no worker or
   beat; mail, skip trace, captcha, Regrid and ops alerts off, as in the local compose file.
2. In that database only, insert the marker (it never appears in a scenario: no record types):
   `INSERT INTO county_connectors (id, county, state, record_types, scraper_class, scraper_mode,
   render_mode, base_url, health_status, active) VALUES (gen_random_uuid(), 'loadtest-<uuid>',
   'ZZ', '[]', 'none', 'manual', 'static', 'https://loadtest.invalid', 'healthy', true);`
3. Pin the API host, the marker and the database host/user in `STAGING` (no secrets).
4. Set `LOADTEST_STAGING_BFF_SECRET`, `LOADTEST_STAGING_PG_PASSWORD` and `LOADTEST_STAGING_PG_CA`
   (the database's CA file) in the shell only.
5. `python scripts/loadtest/run.py --target staging --dry-run`: reads only. It must print
   `identity=marker proven`. Every real run, and every generator shard, repeats that proof first.

Step 1 cannot be checked from here: the marker proves WHICH deployment answers, not that its
mail and paid integrations are off. Isolation, fault scenarios and container telemetry stay
local; `compare.py` therefore calls a staging tier INVALID until the API's CPU, connection and
process figures are supplied from the host.

## What it can and cannot tell you
It runs one API container capped at 1 CPU (one Railway replica: a single uvicorn process)
against local Postgres and Redis, with mail and every paid service off and no Celery worker
(jobs are admitted and queued, never scraped). Use it for **before/after comparisons of the same
workload**. It says nothing about Railway capacity, Supabase/Supavisor connection limits,
Upstash, Resend or Stripe latency, or how many real users the product can hold.

## Run
```bash
# 1. fresh secrets for this shell only (never committed)
export LOADTEST_SECRET_KEY=$(python -c "import secrets;print(secrets.token_hex(32))")
export LOADTEST_BFF_SECRET=$(python -c "import secrets;print(secrets.token_hex(32))")
# 2. stack (builds the production Dockerfile)
docker compose -p bl-loadtest -f scripts/loadtest/docker-compose.loadtest.yml up -d --build
# 2b. fixture: a fresh database has never run the canary, so the public county picker
#     is empty; mark the active connectors healthy in THIS throwaway database only
docker compose -p bl-loadtest -f scripts/loadtest/docker-compose.loadtest.yml exec -T postgres   psql -U bl -d bl_loadtest -c "UPDATE county_connectors SET health_status='healthy' WHERE active"
# 3. scenarios -> raw JSON artifacts + printed summary
python scripts/loadtest/run.py --scenario all --out docs/loadtest/<label>
# 4. account correctness for any run, and the checker's own positive control
python scripts/loadtest/verify_db.py --run docs/loadtest/<label>/signup-100.json
python scripts/loadtest/verify_db.py --run docs/loadtest/<label>/signup-100.json --self-test
# 5. before/after table + fixed thresholds
python scripts/loadtest/compare.py docs/loadtest/baseline docs/loadtest/<label> --thresholds
# 6. tear down (drops the throwaway database)
docker compose -p bl-loadtest -f scripts/loadtest/docker-compose.loadtest.yml down -v
```
Restart the stack between a baseline and an after run (`down -v` then `up`) so both start from
an empty database and a fresh API process.

## Scenarios
| name | what |
|---|---|
| signup-10/25/50/100 | N registrations released at the same instant |
| signup-burst | 100 registrations spread over 1 s |
| mix | 100 signups + 50 logins at once while 100 users keep loading the dashboard (/auth/me, /jobs, /scrapers, /analytics/summary, /notifications) |
| jobs-one-user | one account sends 100 POST /jobs at once over its configs (admission only) |

| traffic-100/150/250/500/1000 | N signed-in sessions, each loading the dashboard (5 GETs) then reading 2-6 s; signups and logins arrive on their own at 2% of N per minute each. Seeded once with N accounts, each owning a scraper config and an admitted job |

### Traffic tiers
```bash
# API DB cap for the stack (0 = unbounded NullPool, production today; N = bounded pool)
export LOADTEST_API_DB_CONNS=10   # before step 2
python scripts/loadtest/run.py --scenario traffic --repeats 3 --ramp 10 --steady 300 --out docs/loadtest/<label>
python scripts/loadtest/compare.py --tiers docs/loadtest/<label> --expect-repeats 3 --expect-tiers 100,150,250,500,1000
# one tier only: --scenario traffic-150 ... then --expect-tiers 150
```
Only requests that START inside the steady window are judged (their outcomes count however
late). A run is INVALID, neither pass nor fail, when the generator itself lagged (event-loop
lag p99 >= 100 ms, missed probe ticks > 1%, CPU >= 85% of a core) or a measurement is missing.
A tier PASSes only with every repeat valid and passing; the gates are in `compare.py`. "N users"
means N concurrent sessions of this closed-loop workload on ONE 1-CPU API process: not a
production capacity figure.

### Tenant isolation under load (isolation-100 / isolation-250)
N business accounts, each seeded with two scrapers, a finished run with two results and a batch,
browse their own data at once (up to 25 requests per `--cycle` seconds: lists, details, results,
a PATCH with its read-back, every third loop a request abandoned mid-flight then an immediate read)
and ask for a random OTHER account's job, scraper, batch, results, logs, runs, leads, and PATCH its
scraper. Every seeded value carries its account's marker (`acct<k>`); every body is scanned for
another account's marker, id or email, and own reads are checked field by field. Verdict: LEAK,
CROSS-READ (a foreign id answered other than 404, a refusal or a crash), MISSING (an own read
failed its checks), CROSS-ERROR (a foreign id crashed a route), INVALID (the API's live DB sessions, read mid-run, were not the app role), INCOMPLETE (an
account did not cover every route), else PASS; exit 1 unless PASS. 429/503/timeouts are counted,
not judged. Runs only with the API on `bridgeleads_app` + `RLS_ENFORCE=true`, as in production,
after a one-connection preflight (binding gone after commit, rollback, cancel).
```bash
# once per fresh stack, as the owner (local throwaway passwords, kept outside the repo)
export LOADTEST_APP_PW=$(python -c "import secrets;print(secrets.token_hex(16))") \
       LOADTEST_SYS_PW=$(python -c "import secrets;print(secrets.token_hex(16))")
Q="docker compose -p bl-loadtest -f scripts/loadtest/docker-compose.loadtest.yml exec -T postgres psql -U bl -d bl_loadtest -q"
$Q -v app_pw="$LOADTEST_APP_PW" -v sys_pw="$LOADTEST_SYS_PW" < scripts/provision_rls_roles.sql
$Q < scripts/apply_rls_cutover_policies.sql
# the API as the app role (migrate stays the owner); LOADTEST_API_DB_CONNS as for the tiers
export LOADTEST_API_DB_USER=bridgeleads_app LOADTEST_API_DB_PW=$LOADTEST_APP_PW LOADTEST_RLS_ENFORCE=true
docker compose -p bl-loadtest -f scripts/loadtest/docker-compose.loadtest.yml up -d api
python scripts/loadtest/run.py --scenario isolation-100 --ramp 10 --steady 120 --out docs/loadtest/isolation/<label>
```
`--control` is the negative control: it allows the owner role (RLS bypassed); the preflight runs
only when the API is on the app role. Run it only against a deliberately broken build (e.g. a
route without its `user_id` filter): it must report LEAK, i.e. foreign data in a response (exit 1
otherwise), or the checker proves nothing.
Passwords are hex (no URL delimiters); run.py refuses an API database URL that is not the stack's
own `postgres/bl_loadtest`.

## Failure recovery under load

`--scenario fault-redis|fault-postgres|fault-exhaust|fault-lock` (docs/loadtest/FAILURES.md):
signed-in reads, signups and logins run while one fault is injected and removed (Redis or
Postgres container stopped and started, every free connection held by the app role, the jobs
table locked). The API must be on `bridgeleads_app` + `RLS_ENFORCE=true` (as for isolation).
Start the stack with `LOADTEST_PG_MAX_CONNECTIONS=90` (production's limit) for fault-exhaust.
`--accounts`, `--ramp` (baseline seconds), `--fault-s` and `--recovery` set the shape. Every
signup is reconciled by email against the database afterwards. Exit 1 unless PASS. These
faults stop and start the stack's own containers: run them on the local stack only.

Every scenario except the isolation ones also runs a `health-probe` (GET /health every 50 ms): its latency is how long the
API's event loop is blocked for everyone. Each virtual user gets its own client IP through the
BFF assertion headers, the way Vercel-proxied traffic is keyed in production.

## Public API and customer webhooks (`public_api.py`)
A second, separate stack (`bl-v1load`): no internet, no published port, a real webhook sender and
a stand-in customer server. `up` starts with a fresh database and `down` deletes it.
```bash
docker build -t bl-v1load:latest .
python scripts/loadtest/public_api.py up --pool 5 --concurrency 4
python scripts/loadtest/public_api.py run hooks-slow --out result.json
python scripts/loadtest/public_api.py down
```
Scenarios: `reads-<clients>`, `creates`, `limits`, `hooks-burst`, `hooks-slow` (some servers never
answer), `hooks-backlog`, `hooks-retry`. A run exits 1 if a check fails. The limits above apply:
compare two versions with it, do not read production capacity from it.
