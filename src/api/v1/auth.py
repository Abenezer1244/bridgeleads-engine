"""Scoped API key authentication for /api/v1.

Order (Codex P2c consult): bearer present -> per-IP budget before any SQL -> strict
token parse (a JWT or a legacy `bl_` key is refused here) -> key lookup -> per-key
budget -> plan -> scope -> the shared per-account budget -> legal re-acceptance ->
tenant bound for RLS -> last-used stamp. Refused plan and scope requests spend the
key's own budget but not the account's, which the owner's dashboard shares.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from typing import Annotated

from fastapi import Depends, HTTPException, Request, Security
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from src.api import public_keys as pk
from src.api.auth import charge_account
from src.api.deps import bind_rls
from src.api.legal_acceptance import refuse_if_acceptance_required
from src.api.middleware.rate_limit import rate_limit
from src.api.v1.errors import V1Error
from src.db.session import get_db

# One session per request, shared by this dependency and every v1 route that uses
# `Db`: the tenant binding below is on this session only.
Db = Annotated[AsyncSession, Depends(get_db, scope="function")]

_bearer = HTTPBearer(auto_error=False, scheme_name="ApiKey",
                     description="A BridgeLeads API key: Authorization: Bearer blk_live_...")
# Seconds to wait for the rate limiter; a slower answer counts as a Redis outage (each
# zone's outage policy applies), so a stalled Redis never holds a database connection.
_LIMIT_BOUND_S = 0.5


def _invalid_key() -> V1Error:
    return V1Error(401, "invalid_api_key", "The API key is not valid.",
                   headers={"WWW-Authenticate": "Bearer"})


async def still_allowed(db: AsyncSession, auth: pk.AuthenticatedKey, scope: str) -> None:
    """In the transaction that writes, before it does: the key may have been revoked, or the
    account signed out, while the request waited. Held to the commit."""
    try:
        await pk.lock_presenting_key(db, auth.user.id, auth.key_id, scope, share=True)
    except pk.KeyRefusedError as exc:
        await db.rollback()
        if exc.code == "plan":
            raise V1Error(403, "plan_required", exc.message) from None
        if exc.code == "insufficient_scope":
            raise V1Error(403, "insufficient_scope", exc.message) from None
        raise _invalid_key() from None


def require_api_key(scope: str | None = None, *, contacts_param: bool = False):
    """Dependency: the authenticated key, holding `scope` (None: any valid key).

    contacts_param: the route takes ``include_contacts``; when it is true the key must
    also hold contacts:read, checked with the scope (before the account budget)."""
    if scope is not None and scope not in pk.SCOPES:
        raise ValueError(f"unknown public API scope: {scope}")
    zone = "api_key_write" if scope is not None and scope.endswith(":write") else "api_key_read"
    # The scope is named here only for the published spec (src/api/v1/openapi.py);
    # authenticate() below is what enforces it.
    bearer = Security(_bearer, scopes=[scope] if scope is not None else [])

    async def authenticate(request: Request, db: AsyncSession,
                           credentials: HTTPAuthorizationCredentials | None,
                           extra_scope: str | None) -> pk.AuthenticatedKey:
        if credentials is None:
            raise V1Error(401, "missing_api_key",
                          "Send an API key as a Bearer token in the Authorization header.",
                          headers={"WWW-Authenticate": "Bearer"})
        await rate_limit(request, zone="api_preauth_ip", bound=_LIMIT_BOUND_S)
        token = credentials.credentials
        if pk.parse_key_id(token) is None:
            raise _invalid_key()
        auth = await pk.authenticate(db, token)
        if auth is None:
            raise _invalid_key()
        await rate_limit(request, zone=zone, identifier=f"key:{auth.key_id}",
                         bound=_LIMIT_BOUND_S)
        auth = replace(auth, at=datetime.now(UTC))
        if not pk.plan_allows_api(auth.user, auth.at):
            raise V1Error(403, "plan_required", "API access requires an active Business or Agency plan.")
        if scope is not None and scope not in auth.scopes:
            raise V1Error(403, "insufficient_scope", f"This API key lacks the {scope} scope.")
        if extra_scope is not None and extra_scope not in auth.scopes:
            raise V1Error(403, "insufficient_scope",
                          f"This API key lacks the {extra_scope} scope.")
        await charge_account(request, auth.user.id)
        try:
            # No Request: v1 routes take no dashboard exemption.
            await refuse_if_acceptance_required(db, auth.user, None)
        except HTTPException as exc:
            if exc.status_code != 403:
                raise
            raise V1Error(403, "legal_acceptance_required",
                          "Accept the updated terms in the BridgeLeads dashboard to continue.",
                          ) from None
        await bind_rls(db, auth.user.id)
        await pk.touch_last_used(db, auth)
        await db.commit()  # the tenant binding carries over (session after_begin listener)
        return auth

    if not contacts_param:
        async def dependency(
            request: Request,
            db: Db,
            credentials: HTTPAuthorizationCredentials | None = bearer,
        ) -> pk.AuthenticatedKey:
            return await authenticate(request, db, credentials, None)
        return dependency

    async def with_contacts(
        request: Request,
        db: Db,
        credentials: HTTPAuthorizationCredentials | None = bearer,
        include_contacts: bool = False,
    ) -> pk.AuthenticatedKey:
        return await authenticate(request, db, credentials,
                                  "contacts:read" if include_contacts else None)
    return with_contacts
