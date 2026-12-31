"""Which billing claims a run's lead is checked against: the record-type scope.

A claim (delivered_records) records the record type it was made for (migration 179) and
is unique per (user_id, dedup_hash, record_type) since the cutover (migration 180; owner
decision 2026-11-30): each record type is its own lead. A claim blocks only its own type,
plus every legacy claim (scope '*', a claim made before the change that no route could
type), so nothing billed before the change bills twice.

There is no switch back: the old (user_id, dedup_hash) key no longer exists, so code from
before the cutover cannot run against this schema (its claim insert fails with 42P10).
"""

LEGACY_SCOPE = "*"
# The ON CONFLICT arbiter of every claim insert (migration 180's unique key).
CONFLICT_TARGET = "(user_id, dedup_hash, record_type)"


def run_type_sql(job_expr: str) -> str:
    """The record type of the run ``job_expr`` (one job = one config = one type)."""
    return ("(SELECT sc.record_type FROM jobs j JOIN scraper_configs sc "  # noqa: S608 - callers pass SQL expressions
            "ON sc.id = j.scraper_config_id AND sc.user_id = j.user_id "
            f"WHERE j.id = {job_expr})")


def applies_sql(alias: str, rt_expr: str = ":rt") -> str:
    """True for a claim row ``alias`` that blocks a lead of type ``rt_expr`` (SQL)."""
    return f"{alias}.record_type IN ({rt_expr}, '{LEGACY_SCOPE}')"


def same_type_sql(alias: str, rt_expr: str = ":rt") -> str:
    """True for a claim of exactly type ``rt_expr``: a DONOR of property data. A legacy
    '*' claim blocks every type but cannot prove which type its row was, so it never
    donates an amount or an address across types (Codex)."""
    return f"{alias}.record_type = {rt_expr}"


def no_legacy_claim_sql(user_expr: str, hash_expr: str) -> str:
    """True when no legacy claim holds this property: the guard on every claim INSERT.

    The composite unique key cannot see a '*' claim, so without this a typed claim could
    sit beside it. Race-free: no '*' claim is written after the cutover, so one can only
    disappear (released), never appear, between this check and the insert."""
    return (f"NOT EXISTS (SELECT 1 FROM delivered_records lg WHERE lg.user_id = {user_expr} "  # noqa: S608 - callers pass SQL expressions, never values
            f"AND lg.dedup_hash = {hash_expr} AND lg.record_type = '{LEGACY_SCOPE}')")


def insert_claims(db, *, job_id: str, user_id: str, record_type: str, rows) -> set[str]:
    """Claim each row's property for this user (the run's "first delivery" step).

    ``rows`` carry id, dedup_hash, parcel_id and property_address. ON CONFLICT DO NOTHING
    is the atomic "claim first delivery" primitive: the unique key guarantees one winner
    per lead per user. Returns the hashes THIS call claimed (RETURNING); a row whose hash
    is not returned lost to an earlier claim. Batches of 500 keep the statement sane.
    """
    import uuid

    from sqlalchemy import text

    claimed: set[str] = set()
    rows = list(rows)
    for j in range(0, len(rows), 500):
        chunk = rows[j:j + 500]
        values_sql = ",".join(
            f"(CAST(:id_{k} AS uuid), CAST(:hash_{k} AS varchar), CAST(:rid_{k} AS uuid), "
            f"CAST(:parcel_{k} AS varchar), CAST(:addr_{k} AS varchar))"
            for k in range(len(chunk))
        )
        params = {"uid": user_id, "jid": job_id, "rt": record_type}
        for k, row in enumerate(chunk):
            params[f"id_{k}"] = str(uuid.uuid4())
            params[f"hash_{k}"] = row.dedup_hash
            params[f"rid_{k}"] = str(row.id)
            params[f"parcel_{k}"] = row.parcel_id
            params[f"addr_{k}"] = row.property_address
        result = db.execute(
            text(f"""
                INSERT INTO delivered_records
                    (id, user_id, dedup_hash, first_result_id, first_job_id,
                     parcel_id, property_address, first_delivered_at, record_type)
                SELECT v.id, CAST(:uid AS uuid), v.dedup_hash, v.rid, CAST(:jid AS uuid),
                       v.parcel_id, v.property_address, NOW(), CAST(:rt AS varchar)
                FROM (VALUES {values_sql}) AS v(id, dedup_hash, rid, parcel_id, property_address)
                WHERE {no_legacy_claim_sql('CAST(:uid AS uuid)', 'v.dedup_hash')}
                ON CONFLICT {CONFLICT_TARGET} DO NOTHING
                RETURNING dedup_hash
            """),  # noqa: S608 - splices only this module's constants; values are bound
            params,
        )
        claimed.update(r.dedup_hash for r in result.fetchall())
    return claimed


# Counties whose scraper read no parcel before 2026-12-29 and now does.
PARCEL_GAINED_COUNTIES = frozenset({"grant", "island"})


def parcelless_claims_by_filing(db, *, user_id: str, county: str, state: str, record_type: str,
                                instruments) -> dict[str, str]:
    """{recording number: dedup_hash} of filings already DELIVERED to this user without a parcel.

    Such a claim is keyed on name and date. The same filing scraped again with its parcel
    hashes to a different key, so it would be delivered and billed a second time; the caller
    gives the new row the claim's own key instead. Only the county's recording number proves
    it is the same filing: a name and a date do not (Codex). A claim that was released (a
    lead held back for having no address) is gone, so that lead is still new.
    """
    if (county or "").lower() not in PARCEL_GAINED_COUNTIES:
        return {}
    rows = _claims_by_filing(db, user_id=user_id, county=county, state=state,
                             record_type=record_type, instruments=instruments, parcelless=True)
    return {r.instrument: r.dedup_hash for r in rows}


def delivered_claims_by_recording(db, *, user_id: str, county: str, state: str,
                                  record_type: str, instruments) -> dict[tuple[str, str], str]:
    """{(recording number, date recorded): dedup_hash} of Benton recordings already DELIVERED
    to this user, whatever parcel they were delivered with.

    A recording once pinned to the first of several parcels now comes back with none, and an
    operator may then approve another of them: the same recording must not bill twice. The
    number restarts every year, so the recording date has to agree as well."""
    if (county or "").lower() != "benton":
        return {}
    rows = _claims_by_filing(db, user_id=user_id, county=county, state=state,
                             record_type=record_type, instruments=instruments, parcelless=False)
    return {(r.instrument, r.date_recorded): r.dedup_hash for r in rows if r.date_recorded}


def _claims_by_filing(db, *, user_id: str, county: str, state: str, record_type: str,
                      instruments, parcelless: bool) -> list:
    from sqlalchemy import text

    wanted = sorted({i for i in instruments if i})
    if not wanted:
        return []
    ins = ("CASE WHEN COALESCE(pg_input_is_valid(r.enrichment_data::text, 'jsonb'), true) "
           "THEN r.enrichment_data::jsonb ->> 'instrument_number' END")
    no_parcel = "AND COALESCE(d.parcel_id, '') = '' " if parcelless else ""
    return db.execute(
        text(f"SELECT {ins} AS instrument, r.date_recorded, d.dedup_hash "  # noqa: S608 - this module's constants; values are bound
             "FROM delivered_records d "
             "JOIN results r ON r.id = d.first_result_id AND r.user_id = d.user_id "
             "JOIN jobs j ON j.id = r.job_id AND j.user_id = d.user_id "
             "JOIN scraper_configs c ON c.id = j.scraper_config_id AND c.user_id = d.user_id "
             "WHERE d.user_id = CAST(:uid AS uuid) "
             f"  AND {applies_sql('d')} AND c.record_type = :rt "
             "  AND lower(c.county) = lower(:county) AND upper(c.state) = upper(:state) "
             f"  {no_parcel}AND NOT r.is_duplicate "
             f"  AND {ins} = ANY(CAST(:wanted AS text[]))"),
        {"uid": user_id, "rt": record_type, "county": county, "state": state, "wanted": wanted},
    ).fetchall()


def resolved_type_sql(alias: str) -> str:
    """The record type claim ``alias`` was made for, read from its provenance: its first
    job's config, else its first result's job's config, each on the claim's OWN user
    (another tenant never lends its type); '*' (legacy) when neither route answers.

    The cutover (migration 179) types every claim with exactly this rule; a test keeps
    the two texts identical."""
    return (
        "COALESCE("  # noqa: S608 - callers pass an alias, never a value
        "(SELECT sc.record_type FROM jobs j JOIN scraper_configs sc "
        "ON sc.id = j.scraper_config_id AND sc.user_id = j.user_id "
        f"WHERE j.id = {alias}.first_job_id AND j.user_id = {alias}.user_id), "
        "(SELECT sc.record_type FROM results r JOIN jobs j "
        "ON j.id = r.job_id AND j.user_id = r.user_id JOIN scraper_configs sc "
        "ON sc.id = j.scraper_config_id AND sc.user_id = j.user_id "
        f"WHERE r.id = {alias}.first_result_id AND r.user_id = {alias}.user_id), "
        f"'{LEGACY_SCOPE}')"
    )
