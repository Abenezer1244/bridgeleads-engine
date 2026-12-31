"""Cowlitz County (WA) -- tax-delinquent parcels in the Treasurer's tax foreclosure.

Source: the Treasurer's yearly "<YYYY> Foreclosure" page (linked from the Foreclosure
index) and the listing PDF it links, "Foreclosure Property Information":

    Foreclosure Property Information
    Last Update 11/5/2026 1:40:24 PM  Count = 7
    Cause Number 26-2-00582-08
    Parcel/Prop ID  Record Title Holder  Address  Acreage  Value  ...  Minimum Bid
    WL2408005 3018024 BLEVINS TERESA JANELLE ETAL 5228 OCEAN BEACH HWY LONGVIEW, WA ...
    ...
    3018024: https://apps.co.cowlitz.wa.us/Foreclosures/2026/3018024_WL2408005.pdf

The Certificate of Delinquency named 13 parcels (taxes from 2023 or earlier, RCW 84.64);
the listing is re-issued as parcels redeem (live 2026-11-15: 7 left, updated 11/5).
So the listing itself is the current status: a parcel on it is still in foreclosure as
of its "Last Update", and a stale listing is refused rather than read as current.

The cycle page states the sale: "The tentative auction date for all parcels, except for
parcel number 080980081, is December 7, 2026." An excepted parcel has no date yet. Once a
listed parcel's (tentative) date has passed, the listing no longer says what happened to
it (sold, redeemed, postponed), so the run FAILS until the Treasurer publishes the
outcome or the next cycle: never a quiet zero.

Owner: the record title holder the Treasurer printed, confirmed against the county
Assessor's own parcel layer (DEED_HOLDER_NAME for the same parcel). A row whose parsed
holder the layer does not confirm fails the run (a parse that split a name wrongly, or
a changed owner, must not ship as verified).

Amount: the minimum bid is the statutory redemption total (taxes, interest, penalties
and costs, RCW 84.64.080), stored with that basis. The oldest unpaid year per parcel is
not published, so it is left empty rather than guessed. Real property only.

The bid is read by its position on the page, not by text order: the Treasurer re-issued
the 11/5 listing (same "Last Update") with accrued amounts, and pypdf then emitted the
first two rows' bids after the page footer. A bid is the one amount in the Minimum Bid
column just above its row's parcel id. A bid printed unreadably (live 2026-11-24:
"4.447.43") holds that parcel rather than being guessed (Codex); anything else that does
not reconcile fails the run.
"""
from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from urllib.parse import urljoin
from zoneinfo import ZoneInfo

from src.api.middleware.security import add_scrape_domain
from src.config import settings
from src.scrapers.base_scraper import BridgeScraper, ScrapedRecord
from src.scrapers.sources.nts_pdf import PdfTextItem, extract_pdf_items, extract_pdf_text
from src.utils.logger import setup_logger
from src.utils.safe_http import safe_get

_logger = setup_logger("scraper.cowlitz_wa_tax_delinquent")

SOURCE = "cowlitz_county_tax_foreclosure"
_HOST = "www.co.cowlitz.wa.us"
INDEX_URL = f"https://{_HOST}/1010/Foreclosure"
_HEADERS = {"User-Agent": "Mozilla/5.0 BridgeLeads/1.0"}
_COUNTY_TZ = ZoneInfo("America/Los_Angeles")
_MAX_PDF_BYTES = 5_000_000
# The listing is re-issued as parcels redeem; one not touched for this long is not
# evidence of current status.
MAX_LISTING_AGE_DAYS = 45

add_scrape_domain(_HOST)
add_scrape_domain("apps.co.cowlitz.wa.us")

_CYCLE_LINK_RE = re.compile(r'href="(/\d+/(\d{4})-Foreclosure)"', re.I)
_LISTING_LINK_RE = re.compile(r'href="(/DocumentCenter/View/\d+/[^"]*Foreclosure-Property-Information[^"]*)"', re.I)
_SALE_RE = re.compile(
    r"auction date for all parcels(?:,\s*except for parcels?(?: numbers?)?\s+([\w ,and]+?))?,\s*is\s+"
    r"([A-Z][a-z]+ \d{1,2}, \d{4})", re.I)
# After the first sale (live 2026-12-31): "A second tax foreclosure auction is scheduled for
# January 11, 2027". It covers every parcel still listed.
_SCHEDULED_RE = re.compile(r"foreclosure auction is scheduled for\s+([A-Z][a-z]+ \d{1,2}, \d{4})", re.I)
_UPDATED_RE = re.compile(r"Last Update\s+(\d{1,2}/\d{1,2}/\d{4})")
_COUNT_RE = re.compile(r"Count\s*=\s*(\d+)")
_CAUSE_RE = re.compile(r"Cause Number\s+([\w-]+)")
_TITLE_LINK_RE = re.compile(r"(\d+):\s*https://apps\.co\.cowlitz\.wa\.us/Foreclosures/\d{4}/(\d+)_(\w+)\.pdf")
# A bid as the Treasurer prints it: 4388.20 or 4,179.45 (ASCII digits, comma groups only).
_AMOUNT_RE = re.compile(r"(?:\d{1,3}(?:,\d{3})+|\d+)\.\d{2}", re.ASCII)
# Digits with dots or commas that are not such a bid ("4.447.43"): printed, but unreadable.
_AMOUNTISH_RE = re.compile(r"[\d.,]*\d[\d.,]*", re.ASCII)
_NO_BID_YET = "Starting bid TBD"   # printed beside the parcel excepted from the sale date
# Geometry, in PDF points, measured on the live listings (2026-11-24 and 2026-12-31): a bid
# starts 15.8-26.7 right of the "Minimum Bid" header and from 11.0 above its row's parcel id
# to 4.0 below it (same-length amounts start at different x, so their right edge is not a
# usable alignment); the property id sits 9.0-11.0 below the parcel id; the TBD note sits 14
# left of the header and 3.8 below the parcel id; rows are 44+ apart, so no amount can sit
# in two rows' boxes; the link list's ids are 5.4-16 left of the Parcel/Prop ID column, the
# table's own ids at most 1.3. Anything in the column's wider reach that is not where a bid or
# the excepted parcel's note belongs fails the run.
_BID_DX = (10.0, 35.0)
_BID_RISE = (-6.0, 13.0)
_COLUMN_REACH = (30.0, 80.0)
_NOTE_REACH = 15.0
_PROP_DROP = 15.0
_ID_COL_TOLERANCE = 8.0
_LINK_MARGIN = 3.0
_GIS_LINK_RE = re.compile(r"^(\w+):\s*https://gis\.cowlitzwa\.gov/")


def _parcno(parcel: str) -> str:
    """How the GIS map link names its parcel (on the line after the link starts)."""
    return f"PARCNO%3D%27{parcel}%27"
_STREET_START_RE = re.compile(r"\s(\d+\s+[A-Z0-9])")


@dataclass
class ListedParcel:
    parcel: str
    property_id: str
    holder: str
    situs: str | None
    minimum_bid: Decimal | None   # None: printed but unreadable, so the parcel is held
    title_report_url: str


@dataclass
class Cycle:
    year: int
    sale_date: date | None
    excepted: set[str] = field(default_factory=set)
    listing_url: str = ""
    scheduled: bool = False   # the county calls the date scheduled, not tentative


@dataclass
class Listing:
    parcels: list[ListedParcel]
    last_update: date
    cause_number: str | None
    year: int | None = None   # the title reports' cycle folder (/Foreclosures/<year>/)


def newest_cycle_url(index_html: str) -> tuple[int, str]:
    """The newest "<YYYY> Foreclosure" page linked from the index, or raise."""
    found = {int(y): path for path, y in _CYCLE_LINK_RE.findall(index_html)}
    if not found:
        raise RuntimeError("Cowlitz Treasurer index links no yearly foreclosure page")
    year = max(found)
    return year, urljoin(INDEX_URL, found[year])


def parse_cycle(page_html: str, year: int, page_url: str) -> Cycle:
    """Sale date (and parcels excepted from it) and the listing link, or raise. A page that
    states two different dates is not guessed at."""
    text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", page_html.replace("&nbsp;", " ")))
    link = _LISTING_LINK_RE.search(page_html)
    if link is None:
        raise RuntimeError(f"Cowlitz {year} foreclosure page links no property listing")
    sales = list(_SALE_RE.finditer(text))
    sale = sales[0] if sales else None
    scheduled = set(_SCHEDULED_RE.findall(text))
    if len(scheduled) + len({(m.group(1), m.group(2)) for m in sales}) > 1:
        raise RuntimeError(f"Cowlitz {year} foreclosure page states more than one auction date")
    if scheduled:
        return Cycle(year=year, sale_date=datetime.strptime(scheduled.pop(), "%B %d, %Y").date(),
                     listing_url=urljoin(page_url, link.group(1)), scheduled=True)
    if sale is None:
        raise RuntimeError(f"Cowlitz {year} foreclosure page states no auction date")
    excepted = set(re.findall(r"\b(?=\w*\d)\w{5,}\b", sale.group(1) or ""))
    return Cycle(year=year, sale_date=datetime.strptime(sale.group(2), "%B %d, %Y").date(),
                 excepted=excepted, listing_url=urljoin(page_url, link.group(1)))


def parse_listing(text: str, bids: dict[str, Decimal | None]) -> Listing:
    """The listing PDF's text and its bids (``read_bids``) -> its parcels, or ValueError
    when it does not reconcile: the row count, the stated Count, the title-report links
    and the bids must all agree."""
    updated = _UPDATED_RE.search(text)
    count = _COUNT_RE.search(text)
    if updated is None or count is None:
        raise ValueError("Cowlitz foreclosure listing: no 'Last Update' or 'Count' header")
    links, raw_links = _title_links(text)
    if set(bids) != set(links):
        raise ValueError("Cowlitz foreclosure listing: the bids read do not cover the listed parcels")
    lines = [ln.strip() for ln in text.splitlines()]
    starts = [i for i in range(len(lines) - 1)
              if lines[i] in links and lines[i + 1].split()[:1] == [links[lines[i]][0]]]
    stated = int(count.group(1))
    if not (len(starts) == len(links) == stated):
        raise ValueError(f"Cowlitz foreclosure listing states {stated} parcels; "
                         f"{len(starts)} rows and {len(links)} title reports parsed")
    if len({lines[i] for i in starts}) != len(starts):
        raise ValueError("Cowlitz foreclosure listing: a parcel is listed in two rows")
    # The table ends where the link list begins, after its last row: "<parcel>:
    # https://gis..." for a listed parcel, the next line naming that same parcel.
    tail = next((i for i, ln in enumerate(lines[:-1])
                 if i > starts[-1] and (m := _GIS_LINK_RE.match(ln)) and m.group(1) in links
                 and _parcno(m.group(1)) in lines[i + 1]), None) if starts else len(lines)
    if tail is None:
        raise ValueError("Cowlitz foreclosure listing: no parcel link list after the table")
    parcels = []
    for n, i in enumerate(starts):
        # The holder can start on the property id's own line (live 2026-12-31).
        beside = lines[i + 1].partition(links[lines[i]][0])[2].strip()
        block = [beside, *lines[i + 2:(starts[n + 1] if n + 1 < len(starts) else tail)]]
        parcels.append(_row(lines[i], links[lines[i]], block, bids[lines[i]]))
    years = {path.split("/")[0] for _p, _q, path in raw_links}
    return Listing(parcels=parcels,
                   last_update=datetime.strptime(updated.group(1), "%m/%d/%Y").date(),
                   cause_number=(_CAUSE_RE.search(text) or [None, None])[1],
                   year=int(years.pop()) if len(years) == 1 else None)


def _title_links(text: str) -> tuple[dict[str, tuple[str, str]], list[tuple[str, str, str]]]:
    """parcel -> (property id, title report URL), in listing order, or ValueError when a
    parcel or property id appears twice."""
    raw_links = [(lm.group(3), lm.group(2), lm.group(0).split("/Foreclosures/")[1])
                 for lm in _TITLE_LINK_RE.finditer(text)]
    links = {parcel: (prop, f"https://apps.co.cowlitz.wa.us/Foreclosures/{path}")
             for parcel, prop, path in raw_links}
    if len(links) != len(raw_links) or len({prop for _p, prop, _x in raw_links}) != len(raw_links):
        raise ValueError("Cowlitz foreclosure listing: a parcel or property id appears twice")
    return links, raw_links


def listed_parcels(text: str) -> dict[str, str]:
    """parcel -> property id, for every parcel the listing links a title report for."""
    return {parcel: prop for parcel, (prop, _url) in _title_links(text)[0].items()}


def read_bids(items: list[PdfTextItem], parcels: dict[str, str],
              excepted: set[str]) -> dict[str, Decimal | None]:
    """parcel -> its Minimum Bid, read by position on the listing PDF (``extract_pdf_items``).
    ``parcels``: parcel -> property id (``listed_parcels``); ``excepted``: the parcels the
    cycle page excepts from the sale date (the only ones a "Starting bid TBD" may sit by).

    A row is the parcel id in the Parcel/Prop ID column with its property id just below
    it, between the header and the link list, on the header's page. Its bid is the one
    entry where a bid sits: just right of the Minimum Bid header, level with the parcel id.
    None: the entry is printed but is not a well-formed amount ("4.447.43"), so the parcel
    is held, not guessed. ValueError when the table does not reconcile: no single header,
    no link list after the table, a parcel that is not exactly one row, a row with no bid
    or two, a number in the column's reach that is not in a row's bid position, a TBD note
    by a parcel the cycle does not except, or any other text there."""
    heads = [i for i in items if i.text == "Minimum Bid"]
    id_heads = [i for i in items if i.text == "Parcel/Prop ID"]
    if len(heads) != 1 or len(id_heads) != 1 or heads[0].page != id_heads[0].page:
        raise ValueError("Cowlitz foreclosure listing: no single 'Minimum Bid' and "
                         "'Parcel/Prop ID' header on one page")
    head, id_head = heads[0], id_heads[0]
    page = [i for i in items if i.page == head.page]
    top = min(head.y, id_head.y)   # the table starts below its header ...

    def starts_the_link_list(link: PdfTextItem) -> bool:
        """A GIS map link labelled, left of the table's id column, by a listed parcel,
        and continued on the very next line below it (in that label's margin), which
        names the same parcel."""
        margin = id_head.x - _LINK_MARGIN
        labels = [i for i in page if i.text.rstrip(":") in parcels and abs(i.y - link.y) <= 1
                  and i.x < min(link.x, margin)]
        below = [i.y for i in page if i.y < link.y - 1]
        if not labels or not below:
            return False
        next_line = [i for i in page if abs(i.y - max(below)) <= 1 and i.x < margin]
        return any(_parcno(label.text.rstrip(":")) in i.text for label in labels for i in next_line)

    # ... and ends at the link list.
    link_rows = [i.y for i in page if i.text.startswith("https://gis.cowlitzwa.gov/")
                 and i.y < top and starts_the_link_list(i)]
    if not link_rows:
        raise ValueError(f"Cowlitz foreclosure listing: no parcel link list after the table "
                         f"on page {head.page + 1}")
    bottom = max(link_rows)

    def in_table(i: PdfTextItem) -> bool:
        return bottom < i.y < top

    def in_id_column(i: PdfTextItem) -> bool:
        return in_table(i) and abs(i.x - id_head.x) <= _ID_COL_TOLERANCE

    anchors: dict[str, float] = {}
    for parcel, prop in parcels.items():
        found = [i for i in page if i.text == parcel and in_id_column(i)]
        props = [i for i in page if i.text == prop and in_id_column(i)
                 and len(found) == 1 and found[0].y - _PROP_DROP <= i.y < found[0].y]
        if len(found) != 1 or len(props) != 1:
            # A row the page break carried over, or a table laid out anew: never guessed.
            raise ValueError(f"Cowlitz foreclosure listing: parcel {parcel} is not exactly one "
                             f"row of the table on page {head.page + 1}")
        anchors[parcel] = found[0].y
    entries: dict[str, list[str]] = {parcel: [] for parcel in parcels}
    for i in page:
        dx = i.x - head.x
        # Below the header to the foot of the page, not just to the link list: whatever
        # is taken for the link list, nothing in the column escapes the checks (Codex).
        if not (i.y < top and -_COLUMN_REACH[0] <= dx <= _COLUMN_REACH[1]):
            continue
        if i.text == _NO_BID_YET:
            near = [parcel for parcel, y in anchors.items() if abs(i.y - y) <= _NOTE_REACH]
            if len(near) != 1 or near[0] not in excepted:
                raise ValueError("Cowlitz foreclosure listing: a 'Starting bid TBD' note by no "
                                 "parcel the cycle excepts from the sale date")
            continue
        if not _AMOUNTISH_RE.fullmatch(i.text):
            raise ValueError(f"Cowlitz foreclosure listing: unexpected {i.text!r} in the Minimum Bid column")
        rows = [parcel for parcel, y in anchors.items()
                if _BID_DX[0] <= dx <= _BID_DX[1] and _BID_RISE[0] <= i.y - y <= _BID_RISE[1]]
        if len(rows) != 1:
            raise ValueError(f"Cowlitz foreclosure listing: {i.text} at ({i.x}, {i.y}) is not in "
                             "any row's bid position")
        entries[rows[0]].append(i.text)
    bids: dict[str, Decimal | None] = {}
    for parcel, found in entries.items():
        if len(found) != 1:
            raise ValueError(f"Cowlitz foreclosure listing: row {parcel} has {len(found)} minimum bids")
        bids[parcel] = Decimal(found[0].replace(",", "")) if _AMOUNT_RE.fullmatch(found[0]) else None
    return bids


def _row(parcel: str, link: tuple[str, str], block: list[str], bid: Decimal | None) -> ListedParcel:
    """One listing row: holder lines until the situs street ("<number> <street>", on
    its own line or after the name) or "Bare Land" / "Jurisdiction:"."""
    holder: list[str] = []
    situs: list[str] = []
    for ln in block:
        end = re.search(r"Jurisdiction:|Bare Land", ln)
        if end:
            holder.append(ln[:end.start()])   # a parcel with no street: the name's own line
            break
        m = _STREET_START_RE.search(" " + ln)
        if m:
            holder.append(ln[:m.start(1) - 1])
            situs = [ln[m.start(1) - 1:]]  # the street only; city and ZIP come from GIS
            break
        holder.append(ln)
    name = " ".join(" ".join(holder).split())
    if not name:
        raise ValueError(f"Cowlitz foreclosure listing: row {parcel} has no holder")
    return ListedParcel(parcel=parcel, property_id=link[0], holder=name,
                        situs=" ".join(" ".join(situs).split()) or None,
                        minimum_bid=bid, title_report_url=link[1])


def _norm_name(name: str | None) -> str:
    return " ".join(re.sub(r"[^A-Z0-9& ]", " ", (name or "").upper()).split())


def _holder_confirmed(holder: str, deed_holder: str | None) -> bool:
    """The parsed holder IS the Assessor's deed holder for the same parcel: equal once
    an "ETAL" / "ET AL" suffix is set aside. A prefix is not enough: "ABC" against
    "ABC 123 HOLDINGS LLC" is the mis-split this check exists to catch (Codex P1)."""
    def core(name: str | None) -> str:
        return re.sub(r"\s+ET\s*AL$", "", _norm_name(name))

    a, b = core(holder), core(deed_holder)
    return bool(a) and a == b


_GIS_LAYER = "https://gis.cowlitzwa.gov/ccserver/rest/services/Assessor/Parcels/MapServer/0/query"


_GIS_BATCH = 100


def read_deed_holders(parcels: list[str]) -> dict[str, set[str] | None]:
    """Every asked parcel -> the DEED_HOLDER_NAMEs the Cowlitz Assessor's parcel layer shows for
    exactly that PARCNO ("" when blank), or None when it lists no such parcel. Raises when the
    layer does not answer in full: a cut-off answer is never read as a missing parcel."""
    from src.scrapers.enrichment.county_gis import _arcgis_literal

    out: dict[str, set[str] | None] = dict.fromkeys(parcels)
    for start in range(0, len(parcels), _GIS_BATCH):
        batch = parcels[start:start + _GIS_BATCH]
        params = {"where": f"PARCNO IN ({','.join(_arcgis_literal(p) for p in batch)})",
                  "outFields": "PARCNO,DEED_HOLDER_NAME", "returnGeometry": "false", "f": "json"}
        resp = safe_get(_GIS_LAYER, params=params, require_allowlisted=False, timeout=settings.DEFAULT_TIMEOUT)
        resp.raise_for_status()
        data = resp.json()
        if not isinstance(data, dict) or data.get("error") or not isinstance(data.get("features"), list):
            raise RuntimeError("Cowlitz Assessor parcel layer did not answer")
        if data.get("exceededTransferLimit"):
            raise RuntimeError("Cowlitz Assessor parcel layer cut its answer short")
        for feature in data["features"]:
            parcel = feature["attributes"]["PARCNO"]
            if parcel not in batch:
                raise RuntimeError("Cowlitz Assessor parcel layer answered for another parcel")
            name = (feature["attributes"].get("DEED_HOLDER_NAME") or "").strip()
            out[parcel] = (out[parcel] or set()) | {name}
    return out


def fetch_deed_holders(parcels: list[str]) -> dict[str, str]:
    """parcel -> its one DEED_HOLDER_NAME; a parcel with none, or several, is left out (so its
    holder is not confirmed)."""
    return {p: next(iter(names)) for p, names in read_deed_holders(parcels).items()
            if names and len(names) == 1}


def county_today(now: datetime) -> date:
    """The county's own calendar day: in UTC the sale day ends at 4 p.m. Pacific (Codex)."""
    return now.astimezone(_COUNTY_TZ).date()


def build_records(cycle: Cycle, listing: Listing, today: date,
                  deed_holders: dict[str, str]) -> tuple[list[ScrapedRecord], dict]:
    """Current leads: every listed parcel with a readable bid (the rest counted in the
    returned skips), its holder confirmed by the Assessor layer
    (``deed_holders``: parcel -> DEED_HOLDER_NAME). Raises when the listing is not
    current status (stale, future-dated, another cycle's, or past a parcel's sale
    date) or a holder is not confirmed."""
    age = (today - listing.last_update).days
    if not 0 <= age <= MAX_LISTING_AGE_DAYS:
        raise RuntimeError(f"Cowlitz foreclosure listing last updated {listing.last_update} "
                           f"({age} days): too old (or future-dated) to be current status")
    if listing.year != cycle.year:
        raise RuntimeError(f"Cowlitz foreclosure listing is for {listing.year}, the page for {cycle.year}")
    passed = [p.parcel for p in listing.parcels
              if p.parcel not in cycle.excepted and cycle.sale_date < today]
    if passed:
        raise RuntimeError(f"Cowlitz {cycle.year} tax sale date {cycle.sale_date} has passed but "
                           f"{len(passed)} parcels are still listed: outcome not published")
    # A bid printed unreadably holds its parcel (counted) until the Treasurer corrects it;
    # a held parcel is not a lead, so its holder is neither looked up nor required.
    held = [p for p in listing.parcels if p.minimum_bid is None]
    if listing.parcels and len(held) == len(listing.parcels):
        raise RuntimeError("Cowlitz foreclosure listing: every listed minimum bid is unreadable")
    leads = [p for p in listing.parcels if p.minimum_bid is not None]
    unconfirmed = [p.parcel for p in leads
                   if not _holder_confirmed(p.holder, deed_holders.get(p.parcel))]
    if unconfirmed:
        raise RuntimeError("Cowlitz foreclosure listing: title holder not confirmed by the "
                           f"Assessor layer for parcel(s) {', '.join(unconfirmed)}")
    records: list[ScrapedRecord] = []
    skipped: dict[str, int] = {"minimum_bid_unreadable": len(held)} if held else {}
    for p in leads:
        sale = None if p.parcel in cycle.excepted else cycle.sale_date
        rec = ScrapedRecord()
        rec.parcel_id = p.parcel
        rec.party_name = BridgeScraper.clean(p.holder)
        rec.property_address = p.situs
        rec.date_recorded = None  # a foreclosure listing has a cycle, not a filing date
        rec.enrichment_data = {
            "source": SOURCE,
            # No balance owed: the listing publishes only the minimum bid (the redemption
            # total, costs included), which is not one. It goes out as the Foreclosure
            # Minimum Bid, never under "Tax Balance Owed" (as Benton's bid does).
            "bill_year": None,
            "as_of_date": listing.last_update.strftime("%m/%d/%Y"),
            "account_number": p.property_id,
            "county": "cowlitz",
            "state": "WA",
            "owner_verified": True,  # Treasurer's title holder = the Assessor's deed holder
            "owner_role": "record_title_holder",
            # A date the county calls "tentative" is never presented as scheduled.
            "foreclosure_status": ("tax_foreclosure_sale_date_pending" if not sale
                                   else "tax_foreclosure_sale_scheduled" if cycle.scheduled
                                   else "tax_foreclosure_sale_tentative"),
            "listed_as_of": listing.last_update.strftime("%m/%d/%Y"),
            "foreclosure_minimum_bid": str(p.minimum_bid),
            "foreclosure_sale_dates": [sale.strftime("%m/%d/%Y")] if sale else [],
            "foreclosure_cause_number": listing.cause_number,
            "foreclosure_listing_updated": listing.last_update.strftime("%m/%d/%Y"),
            "foreclosure_listing_url": cycle.listing_url,
            "title_report_url": p.title_report_url,
        }
        records.append(rec)
    return records, skipped


class CowlitzWATaxDelinquentScraper(BridgeScraper):
    """Cowlitz tax-foreclosure parcels still listed and not yet sold. Pure HTTP."""

    @classmethod
    def collection_scope(cls, record_type: str):
        from src.scrapers.doc_scope import dataset

        if record_type != "tax_delinquent":
            return None
        return dataset(
            "Collected from the Cowlitz County Treasurer's current tax-foreclosure property "
            "listing (parcels three or more years delinquent), as last updated by the Treasurer."
        )

    def __init__(self, record_type: str = "tax_delinquent") -> None:
        super().__init__()

    def _get(self, url: str, **kw):
        resp = safe_get(url, require_allowlisted=True, headers=_HEADERS,
                        timeout=settings.DEFAULT_TIMEOUT, **kw)
        resp.raise_for_status()
        return resp

    async def scrape(self, date_from: str, date_to: str) -> list[ScrapedRecord]:
        # A current snapshot: the listing has no date range.
        del date_from, date_to
        self.report_stage("searching")
        year, cycle_url = newest_cycle_url(self._get(INDEX_URL).text)
        cycle = parse_cycle(self._get(cycle_url).text, year, cycle_url)
        pdf = self._get(cycle.listing_url, max_bytes=_MAX_PDF_BYTES)
        text = extract_pdf_text(pdf.content)
        bids = read_bids(extract_pdf_items(pdf.content), listed_parcels(text), cycle.excepted)
        listing = parse_listing(text, bids)
        holders = await asyncio.to_thread(
            fetch_deed_holders, [p.parcel for p in listing.parcels if p.minimum_bid is not None])
        records, skipped = build_records(cycle, listing, county_today(datetime.now(UTC)), holders)
        _logger.info("Cowlitz tax foreclosure %d: %d listed (updated %s), %d leads, skipped %s",
                     year, len(listing.parcels), listing.last_update, len(records), skipped)
        if self.on_progress:
            self.on_progress(0, 0, len(records))
        return records

    async def __aenter__(self) -> CowlitzWATaxDelinquentScraper:
        return self

    async def __aexit__(self, *args) -> None:
        pass
