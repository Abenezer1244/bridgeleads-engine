"""Account deletion clears client idempotency keys (195; Public API P3c-2c-1).

Deletion keeps anonymized jobs, scraper_configs and scraper_batches rows. Their
idempotency_key (migrations 181, 187, 194) is text the client chose, so it can name a
person or an order, and request_fingerprint is a hash of the deleted request: both
outlived the account. This migration:

  * purge_account_data() sets them to NULL with the columns it already blanks;
  * complete_account_deletion() refuses (BLD36) while any is left;
  * zz_account_deletion_fence pins them on the three tables, so no ordinary write puts
    one back once the owner is purging or deleted. CREATE OR REPLACE TRIGGER, then
    ENABLE ALWAYS again, in this one transaction: the fence is never absent;
  * bridgeleads_purge may UPDATE exactly those columns
    (scripts/provision_rls_roles.sql grants the same).

Both functions are rewritten from their live definitions by exact replacements that must
each match once, as their owner through 113's temporary hand-over, then checked (body,
owner, SECURITY DEFINER and ACL as intended), as migrations 120 and 193 did. Any failed
check raises. Accounts whose deletion completed before this migration are not reopened.

Downgrade puts both functions and the triggers back and revokes the column grants.

Revision ID: 195
Revises: 194
Create Date: 2026-12-21
"""
from alembic import op
from sqlalchemy import text

revision = "195"
down_revision = "194"
branch_labels = None
depends_on = None

_PURGE = "public.purge_account_data(uuid,uuid,text[],integer)"
_COMPLETE = "public.complete_account_deletion(uuid,uuid)"
# function -> (text as 113 wrote it, text now). Each left side must appear exactly once.
_EDITS = {
    _PURGE: (
        ("UPDATE public.jobs SET export_key = NULL, error_message = NULL\n"
         "     WHERE user_id = v_uid AND (export_key IS NOT NULL OR error_message IS NOT NULL);",
         "UPDATE public.jobs SET export_key = NULL, error_message = NULL, idempotency_key = NULL\n"
         "     WHERE user_id = v_uid AND (export_key IS NOT NULL OR error_message IS NOT NULL\n"
         "       OR idempotency_key IS NOT NULL);"),
        ("include_living_owner_tod = NULL, active = false\n",
         "include_living_owner_tod = NULL, active = false,\n"
         "           idempotency_key = NULL, request_fingerprint = NULL\n"),
        ("           status = 'archived'\n     WHERE user_id = v_uid;",
         "           status = 'archived', idempotency_key = NULL, request_fingerprint = NULL\n"
         "     WHERE user_id = v_uid;"),
    ),
    _COMPLETE: (
        ("(j.export_key IS NOT NULL OR j.error_message IS NOT NULL)",
         "(j.export_key IS NOT NULL OR j.error_message IS NOT NULL\n"
         "                    OR j.idempotency_key IS NOT NULL)"),
        ("(c.name <> 'deleted' OR c.active OR c.doc_types IS NOT NULL",
         "(c.name <> 'deleted' OR c.active OR c.doc_types IS NOT NULL\n"
         "                    OR c.idempotency_key IS NOT NULL OR c.request_fingerprint IS NOT NULL"),
        ("(b.name IS DISTINCT FROM 'deleted' OR b.status <> 'archived'",
         "(b.name IS DISTINCT FROM 'deleted' OR b.status <> 'archived'\n"
         "                    OR b.idempotency_key IS NOT NULL OR b.request_fingerprint IS NOT NULL"),
    ),
}
_GRANTS = (
    ("idempotency_key", "public.jobs"),
    ("idempotency_key, request_fingerprint", "public.scraper_configs"),
    ("idempotency_key, request_fingerprint", "public.scraper_batches"),
)
_TRIGGER = "zz_account_deletion_fence"
# table -> (columns 113 pinned, columns added here)
_PINNED = {
    "jobs": (("export_key", "error_message"), ("idempotency_key",)),
    "scraper_configs": (("name", "fields", "enrichment", "schedule", "deliver", "doc_types",
                         "include_living_owner_tod", "active"),
                        ("idempotency_key", "request_fingerprint")),
    "scraper_batches": (("name", "fields", "enrichment", "schedule", "deliver",
                         "delivery_mode", "status"),
                        ("idempotency_key", "request_fingerprint")),
}


def _fail(msg: str) -> None:
    raise RuntimeError(f"195: {msg}; nothing was changed")


def _fn_state(bind, fn: str) -> tuple[str, str, bool, str]:
    return tuple(bind.execute(text(
        f"SELECT pg_get_functiondef('{fn}'::regprocedure), pg_get_userbyid(proowner), prosecdef,"
        f" array_to_string(coalesce(proacl, acldefault('f', proowner)), ',') FROM pg_proc WHERE oid = '{fn}'::regprocedure"
    )).one())


def _replace_as_owner(bind, definition: str) -> None:
    """CREATE OR REPLACE the function as bridgeleads_purge, 113's hand-over (owner, ACL kept)."""
    superuser = bind.execute(text("SELECT rolsuper FROM pg_roles WHERE rolname = current_user")).scalar()
    if not superuser:
        op.execute("GRANT bridgeleads_purge TO CURRENT_USER WITH SET TRUE, INHERIT FALSE")
    op.execute("GRANT CREATE ON SCHEMA public TO bridgeleads_purge")
    op.execute("SET LOCAL ROLE bridgeleads_purge")
    op.execute(definition)
    op.execute("RESET ROLE")
    op.execute("REVOKE CREATE ON SCHEMA public FROM bridgeleads_purge")
    if not superuser:
        op.execute("REVOKE bridgeleads_purge FROM CURRENT_USER")
    stray = bind.execute(text(
        "SELECT count(*) FROM pg_auth_members m WHERE m.roleid = 'bridgeleads_purge'::regrole"
        " AND (m.member <> current_user::regrole OR m.set_option OR m.inherit_option)"
    )).scalar()
    if stray:
        _fail("unexpected membership in bridgeleads_purge")


def _rewrite(bind, fn: str, *, back: bool) -> None:
    before, owner, secdef, acl = _fn_state(bind, fn)
    # The function must still be the purge role's definer function, never executable by
    # PUBLIC (an ACL entry starting with "=").
    if owner != "bridgeleads_purge" or secdef is not True or any(
            e.startswith("=") for e in acl.split(",") if e):
        _fail(f"{fn} is not locked down as 113 left it ({owner}, {secdef}, {acl})")
    after = before
    for old, new in _EDITS[fn]:
        if back:
            old, new = new, old
        if after.count(old) != 1:
            _fail(f"expected once in {fn}, found {after.count(old)}: {old[:60]!r}")
        after = after.replace(old, new)
    _replace_as_owner(bind, after)
    now = _fn_state(bind, fn)
    if now != (after, owner, secdef, acl):
        _fail(f"{fn} did not come back as intended (owner/secdef/acl {now[1:]}"
              f" vs {(owner, secdef, acl)})")


def _trigger(bind, table: str) -> tuple[str, str] | None:
    row = bind.execute(text(
        "SELECT pg_get_triggerdef(oid), tgenabled::text FROM pg_trigger"
        f" WHERE tgname = '{_TRIGGER}' AND tgrelid = 'public.{table}'::regclass")).first()
    return tuple(row) if row else None


def _trigger_sql(table: str, columns: tuple[str, ...], create: str = "CREATE") -> str:
    # pg_get_triggerdef's own rendering, but for the function's schema.
    return (f"{create} TRIGGER {_TRIGGER} BEFORE INSERT OR UPDATE ON public.{table}"
            " FOR EACH ROW EXECUTE FUNCTION public.account_deletion_fence("
            + ", ".join(f"'{c}'" for c in columns) + ")")


def _pin(bind, *, back: bool) -> None:
    for table, (old, added) in _PINNED.items():
        want, was = (old, old + added) if back else (old + added, old)

        def state(columns, table=table):
            return (_trigger_sql(table, columns).replace("FUNCTION public.", "FUNCTION "), "A")

        def live(table=table):
            found = _trigger(bind, table)
            return found and (found[0].replace("FUNCTION public.", "FUNCTION "), found[1])

        if live() != state(was):
            _fail(f"{_TRIGGER} on {table} is not as expected: {live()}")
        op.execute(_trigger_sql(table, want, "CREATE OR REPLACE"))
        op.execute(f"ALTER TABLE public.{table} ENABLE ALWAYS TRIGGER {_TRIGGER}")
        if live() != state(want):
            _fail(f"{_TRIGGER} on {table} did not come back as intended: {live()}")


def _grant() -> None:
    for columns, table in _GRANTS:
        op.execute(f"GRANT UPDATE ({columns}) ON {table} TO bridgeleads_purge")


def upgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    _grant()
    for fn in _EDITS:
        _rewrite(op.get_bind(), fn, back=False)
    _pin(op.get_bind(), back=False)


def downgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    _pin(op.get_bind(), back=True)
    for fn in _EDITS:
        _rewrite(op.get_bind(), fn, back=True)
    for columns, table in _GRANTS:
        op.execute(f"REVOKE UPDATE ({columns}) ON {table} FROM bridgeleads_purge")
