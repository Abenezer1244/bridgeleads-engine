"""Sammamish code-compliance cases from the city's public permit map (ArcGIS MapServer).

Off until the city agrees (KING_CV_SAMMAMISH_ENABLED): the layer needs no login and states
no licence either way.

Verified live 2026-12-26: 143 cases, one per IDENTIFIER, each with an address, an epoch-ms
APPLIED date and the parcel's own outline. It prints no King PIN, so a point inside the
outline goes with the case and king_parcel_locate finds the parcel, as for Seattle.
The layer also publishes contact names, phones and e-mails. They are never requested.
"""
from __future__ import annotations

import hashlib
from datetime import UTC, date, datetime

from src.api.middleware.security import add_scrape_domain
from src.scrapers.base_scraper import ScrapedRecord
from src.scrapers.king_cv_sources import SAMMAMISH
from src.scrapers.king_cv_sources.base import CodeViolationSource, arcgis_query_all
from src.scrapers.king_cv_sources.burien import label
from src.utils.logger import setup_logger

_logger = setup_logger("scraper.king_cv_sources.sammamish")

_HOST = "maps.sammamishwa.gov"
_QUERY_URL = (f"https://{_HOST}/arcgis/rest/services/DevelopmentActivityMap/"
              "Development_Activity_Map_Trakit_Prod_V2/MapServer/0/query")
add_scrape_domain(_HOST)

_OUT_FIELDS = "OBJECTID,IDENTIFIER,STATUS,PRIMARYTYPE,SUBTYPE,APPLIED,CLOSED,SITE_LOCATION"
_PAGE_SIZE = 1000  # the layer's maxRecordCount


def _day(epoch_ms: object) -> date | None:
    if isinstance(epoch_ms, bool) or not isinstance(epoch_ms, (int, float)):
        return None
    try:
        return datetime.fromtimestamp(epoch_ms / 1000, tz=UTC).date()
    except (OverflowError, OSError, ValueError):
        return None


def point_inside(geometry: object) -> tuple[float, float] | None:
    """(latitude, longitude) of the first outline's centre, or None when that centre falls
    outside it (a bent lot), since it would then name the neighbour's parcel."""
    rings = geometry.get("rings") if isinstance(geometry, dict) else None
    try:
        ring = [(float(x), float(y)) for x, y, *_ in rings[0]]
    except (TypeError, ValueError, IndexError):
        return None
    if len(ring) < 4:
        return None
    x0, y0 = ring[0]  # relative to a corner: the areas are ~1e-7 square degrees
    area = cx = cy = 0.0
    edges = list(zip(ring, ring[1:], strict=False))
    for (ax, ay), (bx, by) in edges:
        cross = (ax - x0) * (by - y0) - (bx - x0) * (ay - y0)
        area += cross
        cx += (ax + bx - 2 * x0) * cross
        cy += (ay + by - 2 * y0) * cross
    if not area:
        return None
    x, y = x0 + cx / (3 * area), y0 + cy / (3 * area)
    crossings = sum((ay > y) != (by > y) and x < (bx - ax) * (y - ay) / (by - ay) + ax
                    for (ax, ay), (bx, by) in edges)
    return (y, x) if crossings % 2 else None


class SammamishSource(CodeViolationSource):
    key = SAMMAMISH
    jurisdiction = "Sammamish"

    async def fetch(self, date_from: str, date_to: str) -> list[ScrapedRecord]:
        start = datetime.strptime(date_from, "%m/%d/%Y").date()
        end = datetime.strptime(date_to, "%m/%d/%Y").date()
        rows = arcgis_query_all(
            _QUERY_URL,
            {"where": "STATUS LIKE '%Code Compliance%'", "outFields": _OUT_FIELDS,
             "returnGeometry": "true", "outSR": "4326", "orderByFields": "OBJECTID ASC"},
            page_size=_PAGE_SIZE, what=f"{self.key} query", on_page=self._progress, geometry=True)

        records: list[ScrapedRecord] = []
        seen: set[str] = set()
        parsed = 0
        for attrs in rows:
            case, applied = label(attrs.get("IDENTIFIER")), _day(attrs.get("APPLIED"))
            if not case or applied is None:
                continue
            parsed += 1
            if case in seen or not start <= applied <= end:
                continue
            seen.add(case)
            street = label(attrs.get("SITE_LOCATION"))
            closed, point = _day(attrs.get("CLOSED")), point_inside(attrs.get("geometry"))
            record = ScrapedRecord(
                date_recorded=applied.strftime("%m/%d/%Y"),
                party_name=None,
                legal_description=case,
                property_address=f"{street}, Sammamish WA" if street else None,
                raw_html_hash=hashlib.sha256(f"{self.key}|{case}".encode()).hexdigest()[:32],
            )
            record.enrichment_data = {
                "source": self.key,
                "case_number": case,
                "status": label(str(attrs.get("STATUS") or "").replace("(Code Compliance)", "")),
                "violation_category": label(attrs.get("PRIMARYTYPE")),
                "case_type": label(attrs.get("SUBTYPE")),
                "applied_date": applied.isoformat(),
                "closed_date": closed.isoformat() if closed else None,
                **({"latitude": point[0], "longitude": point[1]} if point else {}),
            }
            records.append(record)
        self.check_canary(len(rows), parsed)
        _logger.info("Sammamish code compliance: %d cases from %d rows", len(records), len(rows))
        return records
