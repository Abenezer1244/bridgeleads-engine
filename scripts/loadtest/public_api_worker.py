"""The two stand-ins of the public API load test (docker-compose.public-api.yml).

`worker N`: the production webhook worker, with one change: it may send to the `receiver`
container, whose private address the SSRF checks refuse, and to nothing else.
`receiver`: a customer's server. The first path segment is how it behaves:
/fast answers 200 after 50 ms, /hang never answers, /flaky answers 500 to the first
attempt of each event and 200 after. GET /seen returns every arrival.
"""
from __future__ import annotations

import asyncio
import json
import socket
import sys
import time

RECEIVER = ("receiver", 9000)


def refuse_unless_sealed() -> None:
    from sqlalchemy.engine import make_url
    from src.config import settings

    db, redis = make_url(settings.DATABASE_URL_SYNC), settings.REDIS_URL
    if (db.host, db.database, redis) != ("postgres", "bl_loadtest", "redis://redis:6379/0"):
        sys.exit("refusing: this is not the load stack")
    for address in (("1.1.1.1", 443), ("8.8.8.8", 53)):
        try:
            socket.create_connection(address, 2).close()
        except OSError:
            continue
        sys.exit("refusing: this container can reach the internet")


def worker(concurrency: str) -> None:
    refuse_unless_sealed()
    import src.workers.tasks  # noqa: F401 - first, as in the real worker: a cycle otherwise
    from src.workers import app

    from src.utils import pinned_http
    from src.utils import webhooks as wh

    allowed = socket.gethostbyname(RECEIVER[0])

    def check_url(url: str) -> None:
        if not url.startswith(f"http://{RECEIVER[0]}:{RECEIVER[1]}/"):
            raise ValueError("not the load test's receiver")

    wh.check_url = check_url
    pinned_http._PinnedConnectionMixin._is_blocked = staticmethod(lambda a: str(a) != allowed)
    app.worker_main(["worker", "--loglevel=warning", "--queues=webhooks", f"--concurrency={concurrency}",
                     "--max-tasks-per-child=200"])


async def receiver() -> None:
    seen: list[dict] = []
    tried: set[tuple[str, str]] = set()

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode()
            method, path, _ = head.split("\r\n", 1)[0].split(" ")
            headers = dict(line.lower().split(": ", 1) for line in head.split("\r\n")[1:] if ": " in line)
            await reader.readexactly(int(headers.get("content-length", 0)))
            status, body = 200, b""
            if method == "GET":
                body = json.dumps(seen).encode()
            else:
                event, mode = headers["webhook-id"], path.split("/")[1]
                again = (path, event) in tried
                tried.add((path, event))
                status = 500 if mode == "flaky" and not again else 200
                seen.append({"at": time.time(), "path": path, "event": event,
                             "status": None if mode == "hang" else status})
                await asyncio.sleep(60 if mode == "hang" else 0.05)
            writer.write(b"HTTP/1.1 %d X\r\nContent-Length: %d\r\nConnection: close\r\n\r\n" % (status, len(body)) + body)
            await writer.drain()
        except (OSError, asyncio.IncompleteReadError):
            pass  # the sender gave up
        finally:
            writer.close()

    async with await asyncio.start_server(serve, "0.0.0.0", RECEIVER[1], backlog=1024) as server:  # noqa: S104
        await server.serve_forever()


if __name__ == "__main__":
    worker(sys.argv[2]) if sys.argv[1] == "worker" else asyncio.run(receiver())
