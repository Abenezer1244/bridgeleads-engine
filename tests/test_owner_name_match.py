"""Owner-of-record matching for strict qualification (src/utils/owner_name_match.py).

The assessor writes "LAST FIRST [MIDDLE] & FIRST2"; notices and tax rolls write
"FIRST [MIDDLE] LAST AND FIRST2 LAST". Verification needs a full match on one person,
never a shared surname alone (Codex 2026-11-28).
"""
import pytest

from src.utils.owner_name_match import MISMATCH, REVIEW, VERIFIED, match_owner


@pytest.mark.parametrize("party, owners, expected", [
    # Same person, opposite order, middle initial on one side only.
    ("JOHN A SMITH", ["SMITH JOHN"], VERIFIED),
    ("JOHN SMITH AND JANE SMITH", ["SMITH JOHN & JANE"], VERIFIED),
    # Shared surname written once on each side.
    ("JOHN AND JANE SMITH", ["SMITH JANE M & JOHN"], VERIFIED),
    # Punctuation and generational suffixes do not matter.
    ("ROBERT T. LEE, JR.", ["LEE ROBERT"], VERIFIED),
    # A second assessor Owner row for the same parcel.
    ("MARIA GARCIA", ["NGUYEN THANH", "GARCIA MARIA"], VERIFIED),
    # Same company on both sides.
    ("CASCADE HOMES LLC", ["CASCADE HOMES LLC"], VERIFIED),
    ("THE OAK FAMILY TRUST", ["OAK FAMILY TRUST"], VERIFIED),
])
def test_full_matches_verify(party, owners, expected):
    assert match_owner(party, owners) == expected


@pytest.mark.parametrize("party, owners", [
    # Shared surname, different person: a spouse, an heir, a stranger.
    ("JANE SMITH", ["SMITH JOHN"]),
    # Married name: same first name, different surname.
    ("JANE DOE", ["SMITH JANE"]),
    # Initial only: one significant token can never verify.
    ("J SMITH", ["SMITH JOHN"]),
    # A person against the trust that now holds title.
    ("JOHN SMITH", ["SMITH JOHN TRUST"]),
    # Company text overlapping a person.
    ("CASCADE HOMES LLC", ["CASCADE JOHN"]),
    # ET AL hides other owners: the named one must still match fully.
    ("WILLIAM BROWN ET AL", ["BROWN WILMA"]),
])
def test_partial_overlap_goes_to_review(party, owners):
    assert match_owner(party, owners) == REVIEW


@pytest.mark.parametrize("party, owners", [
    ("JOHN SMITH", ["NGUYEN THANH"]),
    ("JOHN SMITH", []),
    ("", ["SMITH JOHN"]),
    (None, ["SMITH JOHN"]),
    ("ET AL", ["SMITH JOHN"]),
])
def test_nothing_in_common_is_a_mismatch(party, owners):
    assert match_owner(party, owners) == MISMATCH


def test_et_al_does_not_block_a_full_match():
    assert match_owner("WILLIAM BROWN ET AL", ["BROWN WILLIAM"]) == VERIFIED


# ─── Codex 2a review: false VERIFIED regressions ─────────────────────────────

@pytest.mark.parametrize("party, owners", [
    # Same first and last name, different stated middle initial: two people.
    ("JOHN A SMITH", ["SMITH JOHN B"]),
    # Father and son.
    ("JOHN SMITH JR", ["SMITH JOHN SR"]),
    ("JOHN A SMITH JR", ["SMITH JOHN B SR"]),
    # A slash is a hard boundary: "JANE" does not become "JANE BROWN".
    ("JOHN BROWN / JANE", ["BROWN JANE"]),
    # Entity words in a different order are a different entity.
    ("CASCADE NORTH HOLDINGS LLC", ["NORTH CASCADE HOLDINGS LLC"]),
])
def test_conflicts_and_hard_boundaries_never_verify(party, owners):
    assert match_owner(party, owners) == REVIEW


def test_one_side_silent_on_the_initial_still_verifies():
    assert match_owner("JOHN SMITH", ["SMITH JOHN B"]) == VERIFIED
    assert match_owner("JOHN SMITH JR", ["SMITH JOHN"]) == VERIFIED


def test_hashed_parties_compare_exactly_like_plain_ones():
    import hashlib

    from src.utils.owner_name_match import Party, match_parties, parse_parties

    def h(token):
        return hashlib.sha256(b"k" + token.encode()).hexdigest()[:16]

    cases = [("JOHN A SMITH", "SMITH JOHN"), ("JOHN A SMITH", "SMITH JOHN B"),
             ("CASCADE HOMES LLC", "CASCADE HOMES LLC"), ("JANE DOE", "SMITH JANE"),
             ("JOHN SMITH", "NGUYEN THANH")]
    for party, owner in cases:
        stored = [Party.from_json(p.to_json())     # through the index's JSON form
                  for p in parse_parties(owner, surname_first=True, hasher=h)]
        hashed = match_parties(parse_parties(party, surname_first=False, hasher=h), stored)
        assert hashed == match_owner(party, [owner]), (party, owner)
        assert not any("SMITH" in t for p in stored for t in p.tokens)


# ─── Codex 2a review R2 ──────────────────────────────────────────────────────

@pytest.mark.parametrize("party, owners", [
    ("JOHN SMITH, JR", ["SMITH JOHN SR"]),          # comma-detached suffix
    ("JOHN SMITH, JR.", ["SMITH JOHN III"]),
    ("JOHN A B SMITH", ["SMITH JOHN A C"]),         # overlapping but conflicting initials
    ("A & B HOLDINGS LLC", ["A & C HOLDINGS LLC"]),  # entity single letters count
])
def test_r2_conflicts_never_verify(party, owners):
    assert match_owner(party, owners) == REVIEW


def test_one_side_stating_fewer_initials_still_verifies():
    assert match_owner("JOHN A SMITH", ["SMITH JOHN A B"]) == VERIFIED
    assert match_owner("JOHN SMITH, JR", ["SMITH JOHN JR"]) == VERIFIED
    assert match_owner("A & B HOLDINGS LLC", ["A & B HOLDINGS LLC"]) == VERIFIED
