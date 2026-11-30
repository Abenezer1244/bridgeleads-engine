"""King Phase 2c (second batch): partial notice issues, tax amounts and deadlines.

- T1: a notice issue where some notices failed to save no longer marks the cache
  fresh, and alerts.
"""
from __future__ import annotations

import pytest
from sqlalchemy import text

from src.workers import nts_crawler, ops_alerts
from src.workers.nts_crawler import _barren_alert_reason

_COUNTY = "phase2c_nts_test"
_SOURCE = "phase2c_nts_test_src"


@pytest.fixture
def crawl(monkeypatch):
    """The real crawl decision; discovery, download and per-notice ingest are stubbed
    (network + PDF). `failed` notices of the issue fail to save, the rest save."""
    from src.db.session import SyncSessionLocal
    from src.scrapers.trustee_sale import nts_crawl_heartbeat_key

    sent: list[str] = []
    monkeypatch.setattr(ops_alerts.settings, "OPS_ALERT_EMAIL", "")
    monkeypatch.setattr(ops_alerts.settings, "OPS_ALERT_WEBHOOK_URL", "")
    monkeypatch.setattr(nts_crawler, "_discover_latest_legals_pdf", lambda *_a: "https://x/l.pdf")
    monkeypatch.setattr(nts_crawler, "_fetch_legals_issue", lambda _u: (["a", "b", "c"], True))

    def _wipe():
        with SyncSessionLocal() as s:
            s.execute(text("DELETE FROM external_source_health WHERE source_key = :k"),
                      {"k": nts_crawl_heartbeat_key(_COUNTY)})
            s.commit()

    def run(failed: int, undated: int = 0) -> dict:
        def _ingest(db, model, blocks, *, summary, **_k):
            summary["errored"] += failed
            summary["dropped_undated"] = summary.get("dropped_undated", 0) + undated
            return len(blocks) - failed - undated

        monkeypatch.setattr(nts_crawler, "_ingest_pdf_blocks", _ingest)
        monkeypatch.setattr(nts_crawler, "_alert_if_crawl_barren",
                            lambda *a, **k: sent.append(_barren_alert_reason(
                                k["discovered"], k["upserted"], True, k.get("errored", 0),
                                k.get("alert_on_partial", False))))
        return nts_crawler._crawl_pacific_publishing_pdf(
            page_url="https://x", pdf_path_prefix="/l", source=_SOURCE, county=_COUNTY)

    _wipe()
    yield run, sent
    _wipe()


def test_a_partly_saved_issue_is_not_fresh_and_alerts(crawl):
    run, sent = crawl
    summary = run(failed=1)
    assert summary["heartbeat"] is False
    assert sent[-1] and "1 failed to save" in sent[-1]


def test_a_fully_saved_issue_is_fresh_and_quiet(crawl):
    run, sent = crawl
    summary = run(failed=0)
    assert summary["heartbeat"] is True
    assert sent[-1] is None


def test_partial_alert_is_opt_in():
    # Other crawlers pass errored with other meanings (Benton detail fetches).
    assert _barren_alert_reason(5, 4, errored=1) is None
    assert _barren_alert_reason(5, 4, errored=1, alert_on_partial=True) is not None


# ─── X1: an unreadable charge amount never ships a short balance ─────────────

def _tax_row(acct, year, rtype, billed, paid):
    return {"account_number": acct, "bill_year": str(year), "receivable_type": rtype,
            "billed_amount": billed, "paid_amount": paid}


def test_a_parcel_with_an_unreadable_charge_is_quarantined():
    from src.scrapers.king_wa_tax_delinquent import aggregate_delinquent_rows

    rows = [
        _tax_row("012345678900", 2024, "R", "0000100000", "0000000000"),
        _tax_row("012345678900", 2023, "R", "garbled", "0000000000"),  # same parcel
        _tax_row("022222222200", 2024, "R", "0000050000", "0000000000"),  # clean parcel
    ]
    records, stats = aggregate_delinquent_rows(rows, start_year=2020, effective_end_year=2024)
    assert [r.parcel_id for r in records] == ["0222222222"]
    assert stats["quarantined_amount_parcels"] == 1


def test_an_unreadable_line_of_an_excluded_type_does_not_quarantine():
    from src.scrapers.king_wa_tax_delinquent import (
        _CHARGE_TYPE_ABATEMENT,
        aggregate_delinquent_rows,
    )

    rows = [
        _tax_row("012345678900", 2024, "R", "0000100000", "0000000000"),
        _tax_row("012345678900", 2023, _CHARGE_TYPE_ABATEMENT, "garbled", "0000000000"),
    ]
    records, stats = aggregate_delinquent_rows(rows, start_year=2020, effective_end_year=2024)
    assert [r.parcel_id for r in records] == ["0123456789"]
    assert stats["quarantined_amount_parcels"] == 0


# ─── X2: the tax scan stops at its own deadline ──────────────────────────────
# The worker's asyncio.wait_for cannot interrupt the synchronous Socrata fetch.
# safe_get is the external Socrata call; it is replaced so nothing leaves the test.

def test_a_spent_scan_budget_stops_before_the_next_request(monkeypatch):
    import time

    from src.scrapers import king_wa_tax_delinquent as king_tax

    calls: list[float] = []
    monkeypatch.setattr(king_tax, "safe_get", lambda *a, **k: calls.append(k["timeout"]))
    s = king_tax.KingWATaxDelinquentScraper()
    s._deadline = time.monotonic() - 1
    with pytest.raises(RuntimeError, match="25-minute budget"):
        s._fetch_page({}, 2000, 2)
    assert calls == []


def test_a_nearly_spent_budget_caps_the_request_timeout(monkeypatch):
    import time

    from src.scrapers import king_wa_tax_delinquent as king_tax

    seen: list[float] = []

    class _Resp:
        def raise_for_status(self):
            return None

        def json(self):
            return []

    def _get(*_a, **k):
        seen.append(k["timeout"])
        return _Resp()

    monkeypatch.setattr(king_tax, "safe_get", _get)
    s = king_tax.KingWATaxDelinquentScraper()
    s._deadline = time.monotonic() + 3
    assert s._fetch_page({}, 0, 0) == []
    assert 0 < seen[0] <= 3


def test_budget_spent_during_an_outage_stays_retryable(monkeypatch):
    import time

    import requests

    from src.scrapers import king_wa_tax_delinquent as king_tax
    from src.scrapers.reliability import TransientScrapeError

    s = king_tax.KingWATaxDelinquentScraper()

    def _get(*_a, **_k):
        s._deadline = time.monotonic() - 1  # the outage eats the rest of the budget
        raise requests.exceptions.ReadTimeout("read timed out")

    monkeypatch.setattr(king_tax, "safe_get", _get)
    monkeypatch.setattr(king_tax.time, "sleep", lambda _s: None)
    s._deadline = time.monotonic() + 60
    with pytest.raises(TransientScrapeError, match="budget"):
        s._fetch_page({}, 0, 0)


def test_a_scan_that_emits_nothing_because_amounts_are_unreadable_fails_loud():
    from src.scrapers.king_wa_tax_delinquent import (
        _CANARY_MIN_ROWS,
        aggregate_delinquent_rows,
        is_parse_break,
    )

    rows = []
    for i in range(_CANARY_MIN_ROWS):
        acct = f"{i:010d}00"
        rows.append(_tax_row(acct, 2024, "R", "0000100000", "0000000000"))
        rows.append(_tax_row(acct, 2019, "R", "garbled", "0000000000"))  # historical line
    records, stats = aggregate_delinquent_rows(rows, start_year=2020, effective_end_year=2024)
    assert records == [] and stats["aggregated_parcels"] > 0
    assert is_parse_break(stats, len(records))


def test_parcels_with_only_unreadable_lines_are_counted():
    from src.scrapers.king_wa_tax_delinquent import aggregate_delinquent_rows

    rows = [_tax_row("012345678900", 2024, "R", "garbled", "0000000000")]
    _, stats = aggregate_delinquent_rows(rows, start_year=2020, effective_end_year=2024)
    assert stats["quarantined_amount_parcels"] == 1


def test_an_unreadable_line_before_the_window_cannot_fail_an_empty_scan():
    from src.scrapers.king_wa_tax_delinquent import (
        _CANARY_MIN_ROWS,
        aggregate_delinquent_rows,
        is_parse_break,
    )

    rows = [_tax_row(f"{i:010d}00", 2024, "R", "0000100000", "0000100000")  # fully paid
            for i in range(_CANARY_MIN_ROWS)]
    rows.append(_tax_row("099999999900", 2019, "R", "garbled", "0000000000"))  # pre-window only
    rows.append(_tax_row(f"{0:010d}00", 2019, "R", "garbled", "0000000000"))  # same paid parcel
    records, stats = aggregate_delinquent_rows(rows, start_year=2024, effective_end_year=2024)
    assert records == [] and stats["quarantined_amount_parcels"] == 0
    assert not is_parse_break(stats, 0)


def test_an_unreadable_in_window_line_quarantines_an_otherwise_old_parcel():
    from src.scrapers.king_wa_tax_delinquent import aggregate_delinquent_rows

    rows = [
        _tax_row("012345678900", 2019, "R", "0000100000", "0000000000"),  # readable, old
        _tax_row("012345678900", 2024, "R", "garbled", "0000000000"),     # unreadable, in window
    ]
    records, stats = aggregate_delinquent_rows(rows, start_year=2024, effective_end_year=2024)
    assert records == [] and stats["quarantined_amount_parcels"] == 1
    assert stats["out_of_window"] == 0


# ─── safe_get body deadline (used by the tax scan) ───────────────────────────

class _DripResponse:
    """A streamed body that arrives one small receive at a time."""

    def __init__(self, parts):
        self.headers = {}
        self.closed = False
        parts = list(parts)

        class _Raw:
            def read1(self, _n, decode_content=True):
                return parts.pop(0) if parts else b""

        self.raw = _Raw()

    def close(self):
        self.closed = True


def test_a_body_past_its_deadline_stops_with_a_read_timeout():
    import time

    import requests

    from src.utils.safe_http import _read_capped

    resp = _DripResponse([b"[", b"1", b"]"])
    with pytest.raises(requests.exceptions.ReadTimeout):
        _read_capped(resp, 1024, deadline=time.monotonic() - 1)
    assert resp.closed


def test_a_body_inside_its_deadline_is_read_whole():
    import time

    from src.utils.safe_http import _read_capped

    resp = _read_capped(_DripResponse([b"[", b"1", b"]"]), 1024, deadline=time.monotonic() + 60)
    assert resp._content == b"[1]"  # noqa: SLF001


def test_a_late_end_of_body_still_overruns(monkeypatch):
    import requests

    from src.utils import safe_http

    clock = iter([10.0, 20.0])  # in time after the body arrives, late at end of body
    monkeypatch.setattr(safe_http.time, "monotonic", lambda: next(clock))
    resp = _DripResponse([b"[1]"])
    with pytest.raises(requests.exceptions.ReadTimeout):
        safe_http._read_capped(resp, 1024, deadline=15.0)
    assert resp.closed


def test_a_stalled_read_keeps_the_requests_exception_type():
    import time

    import requests
    import urllib3.exceptions

    from src.utils.safe_http import _read_capped

    resp = _DripResponse([])

    class _Stalled:
        def read1(self, _n, decode_content=True):
            raise urllib3.exceptions.ReadTimeoutError(None, None, "read timed out")

    resp.raw = _Stalled()
    with pytest.raises(requests.exceptions.ConnectionError):
        _read_capped(resp, 1024, deadline=time.monotonic() + 60)



def test_an_issue_with_an_undated_real_sale_is_not_fresh(crawl):
    # A notice with a trustee-sale number but an unreadable date is a lost sale.
    run, sent = crawl
    summary = run(failed=0, undated=1)
    assert summary["heartbeat"] is False
    assert sent[-1] and "1 failed to save" in sent[-1]


def test_quarantined_parcels_warn_the_customer(monkeypatch):
    import asyncio

    from src.scrapers import king_wa_tax_delinquent as king_tax

    rows = [
        _tax_row("012345678900", 2025, "R", "0000100000", "0000000000"),
        _tax_row("022222222200", 2025, "R", "garbled", "0000000000"),
    ]
    s = king_tax.KingWATaxDelinquentScraper()
    monkeypatch.setattr(s, "_iter_api_rows", lambda _where: iter(rows))  # Socrata is external
    records = asyncio.run(s.scrape("01/01/2025", "12/31/2025"))
    assert [r.parcel_id for r in records] == ["0123456789"]
    assert s.scrape_warnings == [
        "1 property was left out of these results: the county's tax data for it "
        "could not be read, so the balance would have been wrong."
    ]
