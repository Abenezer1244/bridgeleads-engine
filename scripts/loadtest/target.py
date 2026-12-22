"""Where the load harness may send traffic: the local stack, or ONE approved staging.

There is no free-form URL. `STAGING` is a committed constant, so a new target takes a
reviewed commit, and while it is None every staging command refuses before touching the
network. Production must never be pinned; its domain is refused even if someone does.

A URL alone cannot prove what is behind it (an alias, a staging API wired to another
database), so before anything is sent the target must show its marker: a county_connectors
row that exists only in the staging database, seen both by direct SQL and through the API's
public connector list. Approving a target (see README, "Staging"):
  1. create the staging services with their own database, Redis, BFF secret and Stripe TEST
     keys, no worker, and mail, skip trace and ops alerts off;
  2. insert the marker row in that database only;
  3. pin the values below in a reviewed commit.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from urllib.parse import urlsplit

import httpx
import psycopg2
from psycopg2.extensions import make_dsn

PRODUCTION_DOMAIN = "bridgeleads.io"
LOCAL_API = "http://127.0.0.1:8100"
LOCAL_PG_DSN = "postgresql://bl:bl_loadtest_only@127.0.0.1:55460/bl_loadtest"

# Not approved yet. To approve, pin exactly these keys (no secrets):
#   {"api": "https://<host>", "marker": "loadtest-<uuid>",
#    "db": {"host": "<host>", "port": 5432, "user": "<user>", "dbname": "postgres"}}
STAGING: dict | None = None

# libpq reads these ahead of, or on top of, an explicit DSN
_PG_REROUTE = ("PGHOST", "PGHOSTADDR", "PGPORT", "PGDATABASE", "PGSERVICE", "PGSERVICEFILE", "PGSYSCONFDIR")


# One plain DNS name: libpq would try each host of a comma-separated list
_HOSTNAME = re.compile(r"[a-z0-9-]+(\.[a-z0-9-]+)+")


@dataclass(frozen=True)
class Target:
    name: str
    api: str
    dsn: str = field(repr=False)  # holds a password
    bff_secret: str = field(repr=False)
    marker: str | None  # None: the local stack, identified by its containers and port

    def client(self, **kw) -> httpx.AsyncClient:
        """The only way a scenario gets a client: any other origin is refused."""
        return httpx.AsyncClient(base_url=self.api, trust_env=False, follow_redirects=False,
                                 event_hooks={"request": [self._refuse_other_origins]}, **kw)

    async def _refuse_other_origins(self, request: httpx.Request) -> None:
        want = httpx.URL(self.api)
        got = request.url
        if (got.scheme, got.host, got.port) != (want.scheme, want.host, want.port):
            raise SystemExit(f"refusing a request to {got.host}: the target is {want.host}")


def _need(var: str) -> str:
    return os.environ.get(var) or _refuse(f"set {var}")


def _refuse(why: str):
    raise SystemExit(f"refusing: {why}")


def _is_production(host: str) -> bool:
    return host == PRODUCTION_DOMAIN or host.endswith("." + PRODUCTION_DOMAIN)


def resolve(name: str) -> Target:
    """The approved target called `name`. Opens no connection."""
    rerouting = [v for v in _PG_REROUTE if os.environ.get(v)]
    if rerouting:
        _refuse(f"unset {rerouting} (they can reroute the database connection)")
    if name == "local":
        return Target("local", LOCAL_API, LOCAL_PG_DSN, _need("LOADTEST_BFF_SECRET"), None)
    if name != "staging":
        _refuse(f"unknown target {name!r}")
    if STAGING is None:
        _refuse("no staging target is approved (scripts/loadtest/target.py STAGING is None)")
    api, marker, db = STAGING["api"], STAGING["marker"], STAGING["db"]
    url = urlsplit(api)
    if api != f"https://{url.hostname}" or not _HOSTNAME.fullmatch(url.hostname):
        _refuse("the staging API must be pinned as exactly https://<host>")
    if not _HOSTNAME.fullmatch(db["host"]):
        _refuse("the staging database must be pinned as one lower-case host name")
    if _is_production(url.hostname) or _is_production(db["host"]):
        _refuse("a production host is pinned as staging")
    if not marker.startswith("loadtest-") or len(marker) < 40:
        _refuse("the staging marker must be loadtest-<uuid>")
    # Built from the pin; only the secrets come from the shell. Its own variable names, so
    # neither the local stack's nor production's values can be picked up by accident.
    dsn = make_dsn(host=db["host"], port=db["port"], user=db["user"], dbname=db["dbname"],
                   password=_need("LOADTEST_STAGING_PG_PASSWORD"), sslmode="verify-full",
                   sslrootcert=_need("LOADTEST_STAGING_PG_CA"), connect_timeout=10)
    return Target("staging", api, dsn, _need("LOADTEST_STAGING_BFF_SECRET"), marker)


def local_app_dsn(password: str) -> str:
    """The local stack as bridgeleads_app. Not an f-string: a password with URL delimiters
    in it would change the host."""
    return make_dsn(LOCAL_PG_DSN, user="bridgeleads_app", password=password)


def prove_database(cur, marker: str | None) -> None:
    """This connection reached the approved target's database. Run it first on every
    connection that is then used: a host name can lead elsewhere the next time."""
    if marker is None:  # the local stack
        return
    cur.execute("SELECT count(*) FROM county_connectors WHERE county = %s", (marker,))
    if cur.fetchone()[0] != 1:
        _refuse("the database does not hold the approved target's marker")


async def prove_identity(client: httpx.AsyncClient, dsn: str, marker: str) -> None:
    """Read-only. The marker must be in the database the harness checks AND in what the API
    serves, or the API is not the approved one or uses another database."""
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        prove_database(cur, marker)
    resp = await client.get("/scrapers/connectors")
    rows = resp.json() if resp.status_code == 200 else []
    if [c["county"] for c in rows].count(marker) != 1:
        _refuse(f"the API does not serve the approved target's marker (status {resp.status_code})")


async def preflight(target: Target) -> None:
    """Every check a remote target must pass before any scenario or shard sends load."""
    if target.marker is None:
        return
    async with target.client(timeout=30) as client:
        await prove_identity(client, target.dsn, target.marker)
