"""What a King tax balance means on the day the county published it.

King's open dataset is a receivable roll: it says what is billed and paid, not whether a
charge is due yet, in foreclosure, or already sold. This module turns those amounts, the
dataset's own publication date and the county's foreclosure filing into one state per
parcel. Pure (no I/O): the fetches live in sources/king_tax_foreclosure.py and the scraper.

Due dates (RCW 84.56.020): the first half is due April 30 and, once missed, the full year
is delinquent; when the first half was paid, the second half is due October 31. A deadline
on a weekend moves to the Monday (RCW 1.12.070; no legal holiday falls next to either). A charge
that is not due yet is never part of a "delinquent" balance.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import date, timedelta
from zoneinfo import ZoneInfo

SOURCE = "king_county_delinquent_taxes"
COUNTY_TZ = ZoneInfo("America/Los_Angeles")

NOT_YET_DUE = "not_yet_due"
PAST_DUE = "past_due"
MULTI_YEAR = "multi_year"
FORECLOSURE = "foreclosure"
AUCTION_SCHEDULED = "auction_scheduled"
PAST_SALE = "past_sale"
PAID = "paid"

CURRENT = "Current"
OUT_OF_DATE = "Out of date"
NO_DATE = "Date not recorded"

TAX_STATE_LABELS = {
    NOT_YET_DUE: "Not yet due",
    PAST_DUE: "Past due",
    MULTI_YEAR: "Past due, more than one year",
    FORECLOSURE: "In tax foreclosure",
    AUCTION_SCHEDULED: "Tax auction scheduled",
    PAST_SALE: "Past tax sale date",
    PAID: "Paid",
}

# King republishes the dataset about weekly. Past this many days the balance is shown as
# out of date, never as what is owed now.
BALANCE_STALE_DAYS = 45


def _deadline(day: date) -> date:
    return day + timedelta(days=max(0, 7 - day.weekday()) if day.weekday() > 4 else 0)


def line_is_due(bill_year: int, billed_cents: int, paid_cents: int, as_of: date) -> bool:
    """Whether an unpaid charge line was already past its due date on ``as_of``."""
    if bill_year != as_of.year:
        return bill_year < as_of.year
    if as_of <= _deadline(date(bill_year, 4, 30)):
        return False
    first_half_paid = billed_cents > 0 and paid_cents * 2 >= billed_cents
    return not first_half_paid or as_of > _deadline(date(bill_year, 10, 31))


def unpaid_years(net_cents_by_year: Mapping[int, int]) -> list[int]:
    """The years that still owe money, oldest first. A year whose lines net to zero (or to
    a credit) is a paid year and never counts, whatever else the parcel owes."""
    return sorted(y for y, cents in net_cents_by_year.items() if cents > 0)


def tax_state(years_owed: Iterable[int], *, as_of: date, in_foreclosure: bool = False,
              sale_date: date | None = None, not_yet_due: bool = False) -> str:
    """The parcel's state on ``as_of``. ``years_owed`` are past-due years only.
    ``in_foreclosure`` is only ever True for a parcel the county itself lists in its
    Certificate of Delinquency."""
    years = list(years_owed)
    if not years:
        return NOT_YET_DUE if not_yet_due else PAID
    if in_foreclosure:
        if sale_date is None:
            return FORECLOSURE
        return PAST_SALE if sale_date < as_of else AUCTION_SCHEDULED
    return MULTI_YEAR if len(years) > 1 else PAST_DUE


def parse_as_of(value: object) -> date | None:
    """The stored balance date (ISO, or the MM/DD/YYYY other counties store), else None."""
    if not isinstance(value, str):
        return None
    text = value.strip()
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        pass
    parts = text.split("/")
    try:
        return date(int(parts[2]), int(parts[0]), int(parts[1])) if len(parts) == 3 else None
    except ValueError:
        return None


def balance_status(as_of: date | None, today: date) -> str:
    """What the balance may be called today. Only CURRENT may be read as owed now."""
    if as_of is None:
        return NO_DATE
    return OUT_OF_DATE if (today - as_of).days > BALANCE_STALE_DAYS else CURRENT


def stored_fields(parcel: str, years: list[int], *, as_of: date | None, on: date, action) -> dict:
    """The enrichment_data keys a King tax row carries about its balance. The sale date is
    the county's for this cycle; without the filing nothing is said about foreclosure."""
    listed = action is not None and parcel in action.parcels
    fields = {
        "payment_status": "unpaid" if years else "paid",
        "tax_state": tax_state(years, as_of=on, in_foreclosure=listed,
                               sale_date=action.sale_date if listed else None),
        "foreclosure_checked": action is not None,
    }
    if as_of is not None:
        fields["as_of_date"] = as_of.isoformat()
    if listed and action.sale_date is not None:
        fields["tax_sale_date"] = action.sale_date.isoformat()
    return fields


def shown_fields(enrichment: object, today: date) -> dict:
    """What a customer is told about a King tax balance TODAY; all None for any other row.

    The state is stored as of the scrape, so what time changes is judged here: a sale date
    that has passed, and a balance too old to be called unpaid."""
    if not isinstance(enrichment, Mapping) or enrichment.get("source") != SOURCE:
        return dict.fromkeys(SHOWN)
    as_of = parse_as_of(enrichment.get("as_of_date"))
    status = balance_status(as_of, today)
    state, sale = enrichment.get("tax_state"), parse_as_of(enrichment.get("tax_sale_date"))
    if state == AUCTION_SCHEDULED and sale is not None and sale < today:
        state = PAST_SALE
    paid = enrichment.get("payment_status") == "paid"
    return {
        "tax_balance_as_of": as_of,
        "tax_balance_status": status,
        # An old "unpaid" is not evidence that it is unpaid now.
        "tax_payment_status": "Paid" if paid else "Unpaid" if status == CURRENT else "Not confirmed",
        "tax_state": TAX_STATE_LABELS.get(state) if isinstance(state, str) else None,
        "tax_sale_date": sale,
    }


_STORED = ("source", "as_of_date", "payment_status", "tax_state", "tax_sale_date")


def stored_sql(doc: str) -> str:
    """The keys shown_fields reads, from the enrichment SQL expression ``doc``, for a query
    whose row stands for several; NULL for any row that is not a King tax balance."""
    pairs = ", ".join(f"'{k}', {doc}->>'{k}'" for k in _STORED)
    return f"CASE WHEN {doc}->>'source' = '{SOURCE}' THEN json_build_object({pairs}) END"


SHOWN = ("tax_balance_as_of", "tax_balance_status", "tax_payment_status", "tax_state", "tax_sale_date")
