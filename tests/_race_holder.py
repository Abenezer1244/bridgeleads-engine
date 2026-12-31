"""Force a create race: insert a row on another connection, hold its transaction open
so a request started meanwhile cannot see it, and commit as soon as that request is
seen waiting on the insert (well inside the API's lock_timeout).

    with InsertHolder(job):  # finished on the way out, also when the request raises
        resp = await client.post(...)
    # then assert on resp: anything the holder hit was re-raised first
"""
import threading
import time

from sqlalchemy import text

from src.db.session import SyncSessionLocal

_WAITING_ON = text(
    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
    "AND wait_event_type = 'Lock' AND wait_event = 'transactionid' "
    "AND :p = ANY(pg_blocking_pids(pid))")


class InsertHolder(threading.Thread):
    def __init__(self, row, max_hold_s: float = 10.0):
        super().__init__(daemon=True)
        self._row, self._max_hold_s = row, max_hold_s
        self._inserted = threading.Event()
        self._error: BaseException | None = None

    def run(self) -> None:
        try:
            with SyncSessionLocal() as s:
                s.add(self._row)
                s.flush()
                pid = s.execute(text("SELECT pg_backend_pid()")).scalar_one()
                self._inserted.set()
                deadline = time.monotonic() + self._max_hold_s
                with SyncSessionLocal() as probe:
                    while not probe.execute(_WAITING_ON, {"p": pid}).scalar_one():
                        probe.rollback()
                        if time.monotonic() >= deadline:
                            raise AssertionError(
                                f"the request never waited on the held insert ({self._max_hold_s} s)")
                        time.sleep(0.01)
                s.commit()
        except BaseException as exc:  # handed to the test thread by finish()
            self._error = exc
        finally:
            self._inserted.set()  # the test never waits on a holder that failed first

    def begin(self, timeout: float = 10.0) -> None:
        self.start()
        assert self._inserted.wait(timeout), "the holder never inserted"
        if self._error is not None:
            raise self._error

    def finish(self, timeout: float = 15.0) -> None:
        self.join(timeout)
        assert not self.is_alive(), f"the holder was still running after {timeout} s"
        if self._error is not None:
            raise self._error

    def __enter__(self) -> "InsertHolder":
        self.begin()
        return self

    def __exit__(self, *exc_info) -> None:
        self.finish()
