"""Which billing claims a run's lead is checked against: the record-type scope.

A claim (delivered_records) records the record type it was made for (migration 179).
With DEDUP_SCOPE_BY_RECORD_TYPE off (today) a claim of ANY type blocks the same property
for that user, exactly as before: the unique key is (user_id, dedup_hash). With it on
(owner decision 2026-11-30, only after the cutover migration builds the composite key),
each record type is its own lead: a claim blocks only its own type, plus every legacy
claim (scope '*', a claim made before the change that no route could type), so nothing
billed before the change bills twice.

Every claim writer stamps the run's type in BOTH modes, so the cutover only has to type
claims written before this code shipped.
"""
from src.config.settings import settings

LEGACY_SCOPE = "*"


def scoped() -> bool:
    return bool(settings.DEDUP_SCOPE_BY_RECORD_TYPE)


def conflict_target() -> str:
    """The ON CONFLICT arbiter of a claim insert."""
    return "(user_id, dedup_hash, record_type)" if scoped() else "(user_id, dedup_hash)"


def run_type_sql(job_expr: str) -> str:
    """The record type of the run ``job_expr`` (one job = one config = one type)."""
    return ("(SELECT sc.record_type FROM jobs j JOIN scraper_configs sc "  # noqa: S608 - callers pass SQL expressions
            "ON sc.id = j.scraper_config_id AND sc.user_id = j.user_id "
            f"WHERE j.id = {job_expr})")


def applies_sql(alias: str, rt_expr: str = ":rt") -> str:
    """True for a claim row ``alias`` that blocks a lead of type ``rt_expr`` (SQL)."""
    if not scoped():
        return "TRUE"
    return f"{alias}.record_type IN ({rt_expr}, '{LEGACY_SCOPE}')"


def same_type_sql(alias: str, rt_expr: str = ":rt") -> str:
    """True for a claim of exactly type ``rt_expr``: a DONOR of property data. A legacy
    '*' claim blocks every type but cannot prove which type its row was, so it never
    donates an amount or an address across types (Codex)."""
    if not scoped():
        return "TRUE"
    return f"{alias}.record_type = {rt_expr}"


def no_legacy_claim_sql(user_expr: str, hash_expr: str) -> str:
    """True when no legacy claim holds this property: the guard on every claim INSERT.

    The composite unique key cannot see a '*' claim, so without this a typed claim could
    sit beside it. Race-free: no '*' claim is written after the cutover, so one can only
    disappear (released), never appear, between this check and the insert."""
    if not scoped():
        return "TRUE"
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
                ON CONFLICT {conflict_target()} DO NOTHING
                RETURNING dedup_hash
            """),  # noqa: S608 - splices only this module's constants; values are bound
            params,
        )
        claimed.update(r.dedup_hash for r in result.fetchall())
    return claimed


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
