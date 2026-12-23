"""Customer webhooks: endpoints, events, deliveries (Public API P4a).

An endpoint is where one account wants its events sent; an event is one thing that
happened (migration 197 records them); a delivery is one event for one endpoint, with
its retry state. Nothing is sent or creatable yet: P4b sends, P4c adds the routes.

URLs and signing secrets are ciphertext (EncryptedString in the model). Event data is
ids, counts and dates only, never lead rows.

RLS: the application role gets nothing here (P4c grants what its routes need). The
system role gets exactly what fan-out, delivery and retention need and cannot invent an
event or an endpoint. Role-guarded like 192, mirrored in scripts/provision_rls_roles.sql
and scripts/apply_rls_cutover_policies.sql.

Account deletion (like 193): purge_account_data() deletes endpoints and events
(deliveries cascade), complete_account_deletion() refuses while any is left, and
zz_account_deletion_fence refuses new rows once the owner is purging or deleted. The two
functions are rewritten from their live definitions by replacements that must each match
once, then checked. Any failed check raises.

Downgrade restores both functions and drops the tables: endpoints and history are lost.

Revision ID: 196
Revises: 195
Create Date: 2026-12-22
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "196"
down_revision = "195"
branch_labels = None
depends_on = None

_TABLES = ("webhook_endpoints", "webhook_events", "webhook_deliveries")
_SUBSCRIBABLE = ("run.completed", "run.failed", "run.cancelled", "batch.completed", "batch.failed")
_API_ROLES = ("anon", "authenticated", "service_role", "bridgeleads_app")
_SYSTEM_GRANTS = (
    "SELECT ON public.webhook_endpoints, public.webhook_events, public.webhook_deliveries",
    "UPDATE (enabled, disabled_reason, failing_since) ON public.webhook_endpoints",
    "UPDATE (fanned_out_at), DELETE ON public.webhook_events",
    "INSERT, UPDATE (status, attempts, next_attempt_at, claimed_at, claim_token,"
    " last_status_code, last_error, delivered_at) ON public.webhook_deliveries",
)
_TRIGGER = "zz_account_deletion_fence"

_PURGE = "public.purge_account_data(uuid,uuid,text[],integer)"
_COMPLETE = "public.complete_account_deletion(uuid,uuid)"
_SESSIONS = "    DELETE FROM public.user_sessions WHERE user_id = v_uid;\n"
_BATCHES = "       OR EXISTS (SELECT 1 FROM public.scraper_batches b WHERE b.user_id = v_uid\n"
# function -> (text now, text wanted). Each left side must appear exactly once.
_EDITS = {
    _PURGE: (_SESSIONS, _SESSIONS
             + "    DELETE FROM public.webhook_endpoints WHERE user_id = v_uid;\n"
             + "    DELETE FROM public.webhook_events WHERE user_id = v_uid;\n"),
    _COMPLETE: (_BATCHES,
                "       OR EXISTS (SELECT 1 FROM public.webhook_endpoints w WHERE w.user_id = v_uid)\n"
                "       OR EXISTS (SELECT 1 FROM public.webhook_events e WHERE e.user_id = v_uid)\n"
                + _BATCHES),
}


def _fail(msg: str) -> None:
    raise RuntimeError(f"196: {msg}; nothing was changed")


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
    if before.count(old) != 1 or (not back and "public.webhook_" in before):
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


def _id() -> sa.Column:
    return sa.Column("id", UUID(as_uuid=False), primary_key=True)


def _user() -> sa.Column:
    return sa.Column("user_id", UUID(as_uuid=False),
                     sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=False)


def _ts(name: str, **kw) -> sa.Column:
    return sa.Column(name, sa.DateTime(timezone=True), **kw)


def upgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    now = sa.func.now()
    op.create_table(
        "webhook_endpoints",
        _id(), _user(),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("description", sa.String(120)),
        sa.Column("event_types", JSONB(), nullable=False),
        sa.Column("secret", sa.Text(), nullable=False),
        sa.Column("prev_secret", sa.Text()),
        _ts("prev_secret_expires_at"),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default=sa.true()),
        sa.Column("disabled_reason", sa.String(32)),
        _ts("failing_since"),
        _ts("created_at", server_default=now, nullable=False),
        sa.UniqueConstraint("id", "user_id", name="uq_webhook_endpoints_id_user"),
        # An empty list never means "everything"; webhook.test is not subscribed to.
        sa.CheckConstraint(
            "CASE WHEN jsonb_typeof(event_types) = 'array' THEN jsonb_array_length(event_types) > 0"
            " AND event_types <@ '[" + ", ".join(f'"{t}"' for t in _SUBSCRIBABLE) + "]'::jsonb"
            " ELSE false END", name="ck_webhook_endpoints_event_types"),
        sa.CheckConstraint("(prev_secret IS NULL) = (prev_secret_expires_at IS NULL)",
                           name="ck_webhook_endpoints_prev_secret"),
    )
    op.create_index("ix_webhook_endpoints_user", "webhook_endpoints", ["user_id"])

    op.create_table(
        "webhook_events",
        _id(), _user(),
        sa.Column("type", sa.String(32), nullable=False),
        sa.Column("source_id", UUID(as_uuid=False), nullable=False),
        sa.Column("data", JSONB(), nullable=False),
        _ts("created_at", server_default=now, nullable=False),
        _ts("fanned_out_at"),
        # One event per thing that happened: a repeated write records nothing new.
        sa.UniqueConstraint("user_id", "type", "source_id", name="uq_webhook_events_source"),
        sa.UniqueConstraint("id", "user_id", name="uq_webhook_events_id_user"),
        sa.CheckConstraint(
            "type IN (" + ", ".join(f"'{t}'" for t in (*_SUBSCRIBABLE, "webhook.test")) + ")",
            name="ck_webhook_events_type"),
        sa.CheckConstraint("jsonb_typeof(data) = 'object'", name="ck_webhook_events_data"),
    )
    op.create_index("ix_webhook_events_unfanned", "webhook_events", ["created_at"],
                    postgresql_where=text("fanned_out_at IS NULL"))
    op.create_index("ix_webhook_events_created", "webhook_events", ["created_at"])

    op.create_table(
        "webhook_deliveries",
        _id(), _user(),
        sa.Column("event_id", UUID(as_uuid=False), nullable=False),
        sa.Column("endpoint_id", UUID(as_uuid=False), nullable=False),
        sa.Column("status", sa.String(16), nullable=False, server_default="pending"),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        _ts("next_attempt_at", server_default=now),
        _ts("claimed_at"),
        sa.Column("claim_token", UUID(as_uuid=False)),
        sa.Column("last_status_code", sa.Integer()),
        sa.Column("last_error", sa.String(64)),
        _ts("created_at", server_default=now, nullable=False),
        _ts("delivered_at"),
        sa.UniqueConstraint("event_id", "endpoint_id", name="uq_webhook_deliveries_event_endpoint"),
        # Same owner on all three rows, whatever a caller passes.
        sa.ForeignKeyConstraint(["event_id", "user_id"], ["webhook_events.id", "webhook_events.user_id"],
                                name="fk_webhook_deliveries_event", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["endpoint_id", "user_id"],
                                ["webhook_endpoints.id", "webhook_endpoints.user_id"],
                                name="fk_webhook_deliveries_endpoint", ondelete="CASCADE"),
        sa.CheckConstraint("status IN ('pending', 'sending', 'delivered', 'exhausted', 'cancelled')",
                           name="ck_webhook_deliveries_status"),
        sa.CheckConstraint("attempts >= 0", name="ck_webhook_deliveries_attempts"),
        sa.CheckConstraint("status <> 'pending' OR next_attempt_at IS NOT NULL",
                           name="ck_webhook_deliveries_due"),
        sa.CheckConstraint("(status = 'sending') = (claimed_at IS NOT NULL)"
                           " AND (claimed_at IS NULL) = (claim_token IS NULL)",
                           name="ck_webhook_deliveries_lease"),
        sa.CheckConstraint("(status = 'delivered') = (delivered_at IS NOT NULL)",
                           name="ck_webhook_deliveries_delivered"),
    )
    op.create_index("ix_webhook_deliveries_due", "webhook_deliveries", ["next_attempt_at"],
                    postgresql_where=text("status = 'pending'"))
    op.create_index("ix_webhook_deliveries_leased", "webhook_deliveries", ["claimed_at"],
                    postgresql_where=text("status = 'sending'"))
    op.create_index("ix_webhook_deliveries_endpoint", "webhook_deliveries",
                    ["endpoint_id", text("created_at DESC")])

    for table in _TABLES:
        op.execute(f"ALTER TABLE public.{table} ENABLE ROW LEVEL SECURITY")
        op.execute(f"REVOKE ALL ON public.{table} FROM PUBLIC")
        for role in (*_API_ROLES, "bridgeleads_system"):
            _guarded(role, f"REVOKE ALL ON public.{table} FROM {role};")
        _guarded("bridgeleads_system",
                 f"CREATE POLICY {table}_system ON public.{table} FOR ALL TO bridgeleads_system"
                 " USING (true) WITH CHECK (true);")
        op.execute(f"CREATE TRIGGER {_TRIGGER} BEFORE INSERT OR UPDATE ON public.{table}"
                   " FOR EACH ROW EXECUTE FUNCTION public.account_deletion_fence()")
        op.execute(f"ALTER TABLE public.{table} ENABLE ALWAYS TRIGGER {_TRIGGER}")
    for grant in _SYSTEM_GRANTS:
        _guarded("bridgeleads_system", f"GRANT {grant} TO bridgeleads_system;")
    for table in _TABLES[:2]:
        op.execute(f"GRANT SELECT, DELETE ON public.{table} TO bridgeleads_purge")
        op.execute(f"CREATE POLICY {table}_purge ON public.{table} FOR ALL TO bridgeleads_purge"
                   " USING (true) WITH CHECK (true)")
    for fn in _EDITS:
        _rewrite(op.get_bind(), fn, back=False)


def downgrade() -> None:
    op.execute(text("SET LOCAL lock_timeout = '5s'"))
    for fn in _EDITS:
        _rewrite(op.get_bind(), fn, back=True)
    for table in reversed(_TABLES):
        op.drop_table(table)
