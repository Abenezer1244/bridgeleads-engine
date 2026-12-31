"""Does a lead's named party match an assessor's owner of record? Pure, no I/O.

Used as EVIDENCE for strict lead qualification (Snohomish first): a notice grantor or a
treasurer taxpayer is a source-reported party, and the assessor's Owner entry is the
legal owner of record. Token overlap alone is not verification (Codex 2026-11-28): a
shared surname matches spouses, heirs and strangers alike, and trust or company text can
overlap a person who holds no title. So:

  verified  one parsed person (or entity) on each side has the SAME significant name
            tokens (two or more), the same kind (person/entity), no conflicting middle
            initial or generational suffix, and, for an entity, the same word order
  review    some significant token is shared, but no full match (married names, initials
            only, aliases, conflicting initials or suffixes, person vs trust)
  mismatch  nothing in common

Person names ignore word order, because the assessor writes "LAST FIRST" and notices
write "FIRST LAST". A co-owner joined by "&" or "AND" who is written with a first name
only ("SMITH JOHN & JANE", "JOHN AND JANE SMITH") inherits the household surname; a
comma, semicolon or slash is a hard boundary and nothing is inherited across it.

Parsed parties can be HASHED (``hasher``) so a stored owner index never holds plain
names: every comparison here is equality on tokens, which a keyed hash preserves.
"""
from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass

VERIFIED = "verified"
REVIEW = "review"
MISMATCH = "mismatch"

_HARD_SPLIT = re.compile(r"\s*[,;/]\s*")
_SOFT_SPLIT = re.compile(r"\s*(?:&|\bAND\b)\s*")
_TOKEN = re.compile(r"[A-Z0-9]+")
_SUFFIXES = frozenset({"JR", "SR", "II", "III", "IV", "V"})
_NOISE = frozenset({"ET", "AL", "ETAL", "ETUX", "UX", "VIR", "THE", "OF", "AN", "A"})
_ENTITY = frozenset({
    "LLC", "INC", "CORP", "CORPORATION", "COMPANY", "CO", "LP", "LLP", "LTD", "BANK",
    "ASSOCIATION", "ASSN", "CHURCH", "PARTNERSHIP", "HOLDINGS", "PROPERTIES", "INVESTMENTS",
    "TRUST", "TRUSTEE", "TRUSTEES", "TTEE", "TRS", "ESTATE", "FOUNDATION", "FUND",
})


def _identity(token: str) -> str:
    return token


@dataclass(frozen=True)
class Party:
    """One named person or entity, as comparable (optionally hashed) token groups."""

    tokens: frozenset[str]
    initials: frozenset[str]
    suffixes: frozenset[str]
    entity: bool
    sequence: tuple[str, ...]   # significant tokens in written order (entities compare it)

    def to_json(self) -> list:
        return [sorted(self.tokens), sorted(self.initials), sorted(self.suffixes),
                self.entity, list(self.sequence)]

    @classmethod
    def from_json(cls, value: list) -> Party:
        tokens, initials, suffixes, entity, sequence = value
        return cls(frozenset(tokens), frozenset(initials), frozenset(suffixes),
                   bool(entity), tuple(sequence))


def _words(text: str) -> list[str]:
    # A single letter is always an initial ("JOHN A SMITH"), never the article "A".
    return [t for t in _TOKEN.findall(text) if len(t) == 1 or t not in _NOISE]


def _person(words: list[str], surname: str | None, h: Callable[[str], str]) -> Party | None:
    significant = [w for w in words if len(w) >= 2 and w not in _SUFFIXES]
    if not significant:
        return None
    tokens = set(significant)
    if len(tokens) == 1 and surname:
        tokens.add(surname)
    return Party(
        tokens=frozenset(h(t) for t in tokens),
        initials=frozenset(h(w) for w in words if len(w) == 1),
        suffixes=frozenset(h(w) for w in words if w in _SUFFIXES),
        entity=False,
        sequence=tuple(h(t) for t in significant),
    )


def parse_parties(name: str | None, *, surname_first: bool,
                  hasher: Callable[[str], str] = _identity) -> list[Party]:
    """Every named person or entity in ``name``.

    ``surname_first`` says where a shared surname sits: the assessor's "SMITH JOHN &
    JANE" leads with it, a notice's "JOHN AND JANE SMITH" ends with it."""
    text = (name or "").upper()
    if any(t in _ENTITY for t in _TOKEN.findall(text)):
        # Every word counts for an entity, single letters included ("A & B HOLDINGS").
        words = _words(text)
        if not words:
            return []
        return [Party(frozenset(hasher(t) for t in words), frozenset(), frozenset(),
                      True, tuple(hasher(t) for t in words))]
    out: list[Party] = []
    groups: list[str] = []
    for group in _HARD_SPLIT.split(text):
        # A suffix written after a comma ("JOHN SMITH, JR") belongs to the person before
        # it; dropping it would let a father verify against his son (Codex).
        if groups and _words(group) and all(w in _SUFFIXES for w in _words(group)):
            groups[-1] = f"{groups[-1]} {group}"
        else:
            groups.append(group)
    for group in groups:
        parts = [_words(p) for p in _SOFT_SPLIT.split(group)]
        parts = [p for p in parts if any(len(w) >= 2 and w not in _SUFFIXES for w in p)]
        if not parts:
            continue
        sig = lambda p: [w for w in p if len(w) >= 2 and w not in _SUFFIXES]  # noqa: E731
        surname = sig(parts[0])[0] if surname_first else sig(parts[-1])[-1]
        for p in parts:
            party = _person(p, surname, hasher)
            if party:
                out.append(party)
    return out


def _conflict(a: frozenset[str], b: frozenset[str]) -> bool:
    """Both sides state it and neither contains the other: "A" vs "A B" is one side
    saying less, "A B" vs "A C" is two people (Codex). One side silent never conflicts."""
    return bool(a) and bool(b) and not (a <= b or b <= a)


def match_parties(lead: list[Party], owners: list[Party]) -> str:
    """How the lead's parties relate to the assessor's Owner parties for the same parcel."""
    if not lead or not owners:
        return MISMATCH
    for lp in lead:
        for op in owners:
            if (lp.entity == op.entity and len(lp.tokens) >= 2 and lp.tokens == op.tokens
                    and not _conflict(lp.initials, op.initials)
                    and not _conflict(lp.suffixes, op.suffixes)
                    and (not lp.entity or lp.sequence == op.sequence)):
                return VERIFIED
    lead_tokens = set().union(*(p.tokens for p in lead))
    owner_tokens = set().union(*(p.tokens for p in owners))
    return REVIEW if lead_tokens & owner_tokens else MISMATCH


def match_owner(party_name: str | None, owner_names: list[str] | tuple[str, ...]) -> str:
    """Plain-name convenience: ``party_name`` in "FIRST LAST" order (notice, tax roll)
    against assessor Owner entries in "LAST FIRST" order."""
    owners = [p for n in owner_names for p in parse_parties(n, surname_first=True)]
    return match_parties(parse_parties(party_name, surname_first=False), owners)
