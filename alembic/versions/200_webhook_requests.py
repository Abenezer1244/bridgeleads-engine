"""Webhook create/rotate retries, and delivery history for the app (Public API P4c-2).

webhook_requests remembers each Idempotency-Key an API client used to add an endpoint or
rotate its secret, with a keyed fingerprint of the request (it covers the URL, which can
hold a credential) and the endpoint it was about. endpoint_id is no foreign key: the
record must outlive the endpoint, so a late retry cannot restore one its owner deleted.
Kept 30 days. The app adds and reads its own; the worker only expires them.

The app role may now read its own events and deliveries, by named column: never the lease.

RLS, the deletion fence and account deletion as in 196, mirrored in
scripts/provision_rls_roles.sql and scripts/apply_rls_cutover_policies.sql.

Revision ID: 200
Revises: 199
Create Date: 2026-12-22
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import UUID

revision = "200"
down_revision = "199"
branch_labels = None
depends_on = None

_TABLE = "webhook_requests"
_TRIGGER = "zz_account_deletion_fence"
_TENANT = "user_id = NULLIF(current_setting('app.current_user_id', true), '')::uuid"
_API_ROLES = ("anon", "authenticated", "service_role", "bridgeleads_app")
_HISTORY = {
    "webhook_events": "id, user_id, type, data, created_at",
    "webhook_deliveries": "id, user_id, event_id, endpoint_id, status, attempts, next_attempt_at,"
                          " last_status_code, last_error, created_at, delivered_at",
}

_PURGE = "public.purge_account_data(uuid,uuid,text[],integer)"
_COMPLETE = "public.complete_account_deletion(uuid,uuid)"
_EVENTS = "    DELETE FROM public.webhook_events WHERE user_id = v_uid;\n"
_LEFT = "       OR EXISTS (SELECT 1 FROM public.webhook_events e WHERE e.user_id = v_uid)\n"
# function -> (text now, text wanted). Each left side must appear exactly once.
_EDITS = {
    _PURGE: (_EVENTS, _EVENTS + f"    DELETE FROM public.{_TABLE} WHERE user_id = v_uid;\n"),
    _COMPLETE: (_LEFT, _LEFT + f"       OR EXISTS (SELECT 1 FROM public.{_TABLE} q WHERE q.user_id = v_uid)\n"),
}


def _fail(msg: str) -> None:
    raise RuntimeError(f"200: {msg}; nothing was changed")


def _fn_state(bind, fn: str) -> tuple[str, str, bool, str]:
    return tuple(bind.execute(text(
        f"SELECT pg_get_functiondef('{fn}'::regprocedure), pg_get_userbyid(proowner), prosecdef,"
        f" array_to_string(coalesce(proacl, acldefault('f', proowner)), ',')"
        f" FROM pg_proc WHERE oid = '{fn}'::regprocedure"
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
    # Still the purge role's definer function, never executable by PUBLIC ("=..." entry).
    if owner != "bridgeleads_purge" or secdef is not True or any(
            e.startswith("=") for e in acl.split(",") if e):
        _fail(f"{fn} is not locked down as 113 left it ({owner}, {secdef}, {acl})")
    old, new = reversed(_EDITS[fn]) if back else _EDITS[fn]
    if before.count(old) != 1 or (not back and _TABLE in before):
        _fail(f"{fn} is not the function this migration knows")
    after = before.replace(old, new)
    _replace_as_owner(bind, after)
    now = _fn_state(bind, fn)
    if now != (after, owner, secdef, acl):
        _fail(f"{fn} did not come back as intended (owner/secdef/acl {now[1:]})")


def _guarded(role: str, sql: str) -> None:
    op.execute(f"""DO $g$ BEGIN
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN {sql} END IF;
    END $g$;""")


def upgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    op.create_table(
        _TABLE,
        sa.Column("user_id", UUID(as_uuid=False), sa.ForeignKey("users.id", ondelete="CASCADE"),
                  primary_key=True),
        sa.Column("idempotency_key", sa.String(64), primary_key=True),
        sa.Column("fingerprint", sa.String(64), nullable=False),
        sa.Column("endpoint_id", UUID(as_uuid=False), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )
    op.create_index("ix_webhook_requests_created", _TABLE, ["created_at"])
    # The history page's order, id as the tiebreak: replaces 196's (endpoint_id, created_at).
    op.drop_index("ix_webhook_deliveries_endpoint", table_name="webhook_deliveries")
    op.create_index("ix_webhook_deliveries_endpoint", "webhook_deliveries",
                    ["endpoint_id", text("created_at DESC"), text("id DESC")])

    op.execute(f"ALTER TABLE public.{_TABLE} ENABLE ROW LEVEL SECURITY")
    op.execute(f"REVOKE ALL ON public.{_TABLE} FROM PUBLIC")
    for role in (*_API_ROLES, "bridgeleads_system"):
        _guarded(role, f"REVOKE ALL ON public.{_TABLE} FROM {role};")
    _guarded("bridgeleads_app", f"""
        GRANT SELECT, INSERT ON public.{_TABLE} TO bridgeleads_app;
        CREATE POLICY {_TABLE}_app_select ON public.{_TABLE}
            FOR SELECT TO bridgeleads_app USING ({_TENANT});
        CREATE POLICY {_TABLE}_app_insert ON public.{_TABLE}
            FOR INSERT TO bridgeleads_app WITH CHECK ({_TENANT});
    """)
    for table, columns in _HISTORY.items():
        _guarded("bridgeleads_app", f"""
            GRANT SELECT ({columns}) ON public.{table} TO bridgeleads_app;
            CREATE POLICY {table}_app_select ON public.{table}
                FOR SELECT TO bridgeleads_app USING ({_TENANT});
        """)
    _guarded("bridgeleads_system", f"""
        GRANT SELECT, DELETE ON public.{_TABLE} TO bridgeleads_system;
        CREATE POLICY {_TABLE}_system ON public.{_TABLE}
            FOR ALL TO bridgeleads_system USING (true) WITH CHECK (true);
    """)
    op.execute(f"CREATE TRIGGER {_TRIGGER} BEFORE INSERT OR UPDATE ON public.{_TABLE}"
               " FOR EACH ROW EXECUTE FUNCTION public.account_deletion_fence()")
    op.execute(f"ALTER TABLE public.{_TABLE} ENABLE ALWAYS TRIGGER {_TRIGGER}")
    op.execute(f"GRANT SELECT, DELETE ON public.{_TABLE} TO bridgeleads_purge")
    op.execute(f"CREATE POLICY {_TABLE}_purge ON public.{_TABLE} FOR ALL TO bridgeleads_purge"
               " USING (true) WITH CHECK (true)")
    for fn in _EDITS:
        _rewrite(op.get_bind(), fn, back=False)


def downgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    for fn in _EDITS:
        _rewrite(op.get_bind(), fn, back=True)
    for table, columns in _HISTORY.items():
        op.execute(f"DROP POLICY IF EXISTS {table}_app_select ON public.{table}")
        _guarded("bridgeleads_app", f"REVOKE SELECT ({columns}) ON public.{table} FROM bridgeleads_app;")
    op.drop_index("ix_webhook_deliveries_endpoint", table_name="webhook_deliveries")
    op.create_index("ix_webhook_deliveries_endpoint", "webhook_deliveries",
                    ["endpoint_id", text("created_at DESC")])
    op.drop_table(_TABLE)
