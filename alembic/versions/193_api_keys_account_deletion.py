"""Account deletion covers api_keys (193; Public API P2a-2).

Account deletion keeps the users row (tombstoned, deletion_state 'deleted'), so the
ON DELETE CASCADE on api_keys never fires: without this migration a deleted
account's key names, scopes, hashes and usage times would outlive it. Like every
other per-user credential table (user_sessions, password_history, ...):

  * purge_account_data() (113) deletes the owner's api_keys. The function is
    rewritten from its live definition with exactly one line added, as its owner
    through 113's temporary hand-over, then checked (body, owner, SECURITY DEFINER
    and ACL as intended), as migration 120 did. Any failed check raises.
  * bridgeleads_purge may SELECT and DELETE api_keys, with a purge policy.
  * zz_account_deletion_fence: once the owner is purging or deleted, a new key is
    refused (BLD20). (A key can never change owner anyway: 192's api_keys_guard
    trigger fires first and refuses that with 42501.) The purge holds the users
    row FOR UPDATE and every key insert takes FOR KEY SHARE on it, so no key can
    appear after the purge has run.

Downgrade reverses all three, putting the purge function back without the line.

Revision ID: 193
Revises: 192
Create Date: 2026-12-19
"""
from alembic import op
from sqlalchemy import text

revision = "193"
down_revision = "192"
branch_labels = None
depends_on = None

_FN = "public.purge_account_data(uuid,uuid,text[],integer)"
_LINE = "DELETE FROM public.api_keys WHERE user_id = v_uid;"
_ANCHOR = "DELETE FROM public.user_sessions WHERE user_id = v_uid;"
_TRIGGER = "zz_account_deletion_fence"


def _fail(msg: str) -> None:
    raise RuntimeError(f"193: {msg}; nothing was changed")


def _fn_state(bind) -> tuple[str, str, bool, str]:
    return tuple(bind.execute(text(
        f"SELECT pg_get_functiondef('{_FN}'::regprocedure), pg_get_userbyid(proowner), prosecdef,"
        f" array_to_string(coalesce(proacl, acldefault('f', proowner)), ',') FROM pg_proc WHERE oid = '{_FN}'::regprocedure"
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


def _rewrite(bind, edit) -> None:
    before, owner, secdef, acl = _fn_state(bind)
    # Keep what is there only if it is right: the purge must stay the purge role's
    # definer function, never executable by PUBLIC (an ACL entry starting with "=").
    if owner != "bridgeleads_purge" or secdef is not True or any(
            e.startswith("=") for e in acl.split(",") if e):
        _fail(f"purge_account_data is not locked down as 113 left it ({owner}, {secdef}, {acl})")
    after = edit(before)
    _replace_as_owner(bind, after)
    now = _fn_state(bind)
    if now != (after, owner, secdef, acl):
        _fail(f"purge_account_data did not come back as intended (owner/secdef/acl {now[1:]}"
              f" vs {(owner, secdef, acl)})")


def _with_line(definition: str) -> str:
    lines = definition.split("\n")
    hits = [i for i, ln in enumerate(lines) if ln.strip() == _ANCHOR]
    if len(hits) != 1 or "public.api_keys" in definition:
        _fail("expected one user_sessions DELETE and no api_keys DELETE in purge_account_data")
    indent = lines[hits[0]][: len(lines[hits[0]]) - len(lines[hits[0]].lstrip())]
    lines.insert(hits[0] + 1, indent + _LINE)
    return "\n".join(lines)


def _without_line(definition: str) -> str:
    lines = definition.split("\n")
    hits = [i for i, ln in enumerate(lines) if ln.strip() == _LINE]
    if len(hits) != 1:
        _fail(f"expected the api_keys DELETE once in purge_account_data, found {len(hits)}")
    del lines[hits[0]]
    return "\n".join(lines)


def upgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.execute("GRANT SELECT, DELETE ON public.api_keys TO bridgeleads_purge")
    op.execute(
        "CREATE POLICY api_keys_purge ON public.api_keys FOR ALL TO bridgeleads_purge"
        " USING (true) WITH CHECK (true)"
    )
    op.execute(
        f"CREATE TRIGGER {_TRIGGER} BEFORE INSERT OR UPDATE ON public.api_keys"
        " FOR EACH ROW EXECUTE FUNCTION public.account_deletion_fence()"
    )
    op.execute(f"ALTER TABLE public.api_keys ENABLE ALWAYS TRIGGER {_TRIGGER}")
    _rewrite(op.get_bind(), _with_line)


def downgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    _rewrite(op.get_bind(), _without_line)
    op.execute(f"DROP TRIGGER IF EXISTS {_TRIGGER} ON public.api_keys")
    op.execute("DROP POLICY IF EXISTS api_keys_purge ON public.api_keys")
    op.execute("REVOKE SELECT, DELETE ON public.api_keys FROM bridgeleads_purge")
