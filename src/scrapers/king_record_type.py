"""Does a King document belong to the lead type it was collected for?

The recorder's search is asked for one document category and every row it returned used to
be kept, so a guardianship, a sealed filing or a transfer-on-death deed that a living owner
signed would be sold as a death. A row is refused only on a positive sign that it is
something else. A label nobody has seen before is kept: refusing it would turn a renamed
category into an empty run.

The guardianship and estate cause codes are the Superior Court Clerk's.
No court source is collected today;
the rule is here so that none can be added without it.
"""
from __future__ import annotations

import re

from src.scrapers.probate import ProbateSignal, classify_probate_signal

DEATH_TYPES = frozenset({"probate", "death_certificate"})

# GR 22/31(e) and chapters 11.130, 13.50 and 26.33 RCW: never collected, whatever the type.
_RESTRICTED = re.compile(
    r"\bSEALED\b|\bCONFIDENTIAL\b|\bJUVENILE\b|\bADOPTION\b|\bPATERNITY\b|\bPARENTAGE\b"
    r"|\bMINOR\s+(?:CHILD|SETTLEMENT)\b|\bINVOLUNTARY\s+(?:TREATMENT|COMMITMENT)\b", re.IGNORECASE)
_GUARDIANSHIP = re.compile(
    r"\bGUARDIAN(?:S|SHIP)?\b|\bCONSERVATOR(?:S|SHIP)?\b|\bINCAPACITATED\b"
    r"|^\s*(?:GDN|GDP|GDE|G/E|LGD|LGE|LGP|MGD)\s*$", re.IGNORECASE)
_NOT_A_DEATH = re.compile(
    r"\bMARRIAGE\b|\bDISSOLUTION\b|\bDIVORCE\b|\bBIRTH\b|\bLIS\s+PENDENS\b|\bTRUSTEE'?S?\s+(?:SALE|DEED)\b"
    r"|\bDEED\s+OF\s+TRUST\b|\bRECONVEYANCE\b|\bPOWER\s+OF\s+ATTORNEY\b|\bLIEN\b", re.IGNORECASE)


def wrong_type(record_type: str, doc_type: str | None) -> str | None:
    """Why this document must not be delivered as ``record_type``, or None to keep it."""
    label = (doc_type or "").strip()
    if _RESTRICTED.search(label):
        return "restricted record"
    if record_type not in DEATH_TYPES:
        return None
    # A death certificate recorded with a deed still proves the death.
    signal = classify_probate_signal(label)
    if _GUARDIANSHIP.search(label):
        return "guardianship"
    if signal is ProbateSignal.TOD_LIVING_OWNER:
        return "living owner"
    if signal is not ProbateSignal.DEATH_INHERITANCE and _NOT_A_DEATH.search(label):
        return "not a death record"
    return None
