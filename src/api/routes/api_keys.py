"""Scoped API keys, managed from the dashboard (Public API Phase 2b).

The keys themselves only work on /api/v1 (src/api/public_keys.py). Managing them
needs a signed-in session, never a key: a leaked key must not be able to mint or
rotate its own replacement. Issuing a key (create, rotate) also needs the password.
Listing and revoking do not, and stay reachable under the legal re-acceptance gate
(src/api/legal_acceptance.py), so a user can always find and kill a leaked key.

A token appears in exactly one response, the 201 that issues it; every /auth/
response is no-store (SecurityHeadersMiddleware), errors included. Rotation revokes
the old key and creates its replacement in one transaction, so after a lost 201 the
replacement is live but its secret is gone: the user lists the keys and rotates or
revokes the replacement. Issuing is never retried automatically.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from sqlalchemy.ext.asyncio import AsyncSession

from src.api import public_keys as pk
from src.api.auth import require_session
from src.api.cursors import InvalidCursorError, decode_cursor, encode_cursor
from src.api.deps import get_rls_db
from src.api.middleware.rate_limit import rate_limit
from src.api.middleware.security import audit_log
from src.api.routes.auth import _reauthenticate
from src.api.schemas import (
    ApiKeyCreateRequest,
    ApiKeyIssuedResponse,
    ApiKeyItem,
    ApiKeyListResponse,
    ReauthRequest,
)
from src.config import settings
from src.db import User

router = APIRouter(prefix="/auth/api-keys", tags=["api-keys"])

_REFUSED_STATUS = {
    "invalid_name": status.HTTP_422_UNPROCESSABLE_CONTENT,
    "invalid_scopes": status.HTTP_422_UNPROCESSABLE_CONTENT,
    "invalid_expiry": status.HTTP_422_UNPROCESSABLE_CONTENT,
    "plan": status.HTTP_403_FORBIDDEN,
    "key_limit": status.HTTP_409_CONFLICT,
    "account_inactive": status.HTTP_409_CONFLICT,
    "session_revoked": status.HTTP_401_UNAUTHORIZED,
    "not_found": status.HTTP_404_NOT_FOUND,
}


def _refused(exc: pk.KeyRefusedError) -> HTTPException:
    return HTTPException(_REFUSED_STATUS[exc.code], exc.message)


def _item(key, user_generation: int, now: datetime) -> ApiKeyItem:
    return ApiKeyItem(
        id=str(key.id), name=key.name, prefix=f"{pk.TOKEN_PREFIX}{key.key_id}",
        scopes=list(key.scopes), status=pk.key_status(key, user_generation, now),
        created_at=key.created_at, last_used_at=key.last_used_at,
        expires_at=key.expires_at, revoked_at=key.revoked_at,
    )


def _cursor(key) -> str:
    return encode_cursor(key.created_at, str(key.id))


def _parse_cursor(value: str) -> tuple[datetime, str]:
    try:
        return decode_cursor(value)
    except InvalidCursorError:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "Invalid cursor.") from None


def _require_available() -> None:
    """No key is issued while the public API is off: it would work nowhere. Listing and
    revoking stay open."""
    if not settings.PUBLIC_API_ENABLED:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "API keys are not available.")


@router.get("", response_model=ApiKeyListResponse)
async def list_api_keys(
    current_user: Annotated[User, Depends(require_session)],
    db: AsyncSession = Depends(get_rls_db),
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    cursor: Annotated[str | None, Query(max_length=200)] = None,
) -> ApiKeyListResponse:
    """The account's keys, newest first, including revoked and dead ones. No plan
    gate: a downgraded account must still see and revoke its keys."""
    generation = int(current_user.credential_generation or 0)
    keys, has_more = await pk.list_keys(
        db, current_user.id, limit=limit, before=_parse_cursor(cursor) if cursor is not None else None)
    now = datetime.now(UTC)
    return ApiKeyListResponse(
        data=[_item(k, generation, now) for k in keys],
        has_more=has_more,
        next_cursor=_cursor(keys[-1]) if has_more else None,
        api_access_enabled=settings.PUBLIC_API_ENABLED and pk.plan_allows_api(current_user, now),
    )


@router.post("", response_model=ApiKeyIssuedResponse, status_code=status.HTTP_201_CREATED)
async def create_api_key(
    body: ApiKeyCreateRequest,
    request: Request,
    current_user: Annotated[User, Depends(require_session)],
    db: AsyncSession = Depends(get_rls_db),
) -> ApiKeyIssuedResponse:
    """Issue a key. The token is in this response only."""
    # Taken before any await: the mint is refused if a sign-out-everywhere lands meanwhile.
    user_id, generation = str(current_user.id), int(current_user.credential_generation or 0)
    _require_available()
    await _reauthenticate(request, db, current_user, body.current_password)
    try:
        key, token = await pk.mint_key(db, user_id, name=body.name, scopes=body.scopes,
                                       expires_at=body.expires_at, session_generation=generation)
    except pk.KeyRefusedError as exc:
        await db.rollback()
        raise _refused(exc) from None
    issued = ApiKeyIssuedResponse(key=_item(key, generation, datetime.now(UTC)), token=token)
    await db.commit()
    audit_log(request, "api_key_created", user_id, detail=f"id={key.id}")
    return issued


@router.post("/{key_id}/rotate", response_model=ApiKeyIssuedResponse,
             status_code=status.HTTP_201_CREATED)
async def rotate_api_key(
    key_id: uuid.UUID,
    body: ReauthRequest,
    request: Request,
    current_user: Annotated[User, Depends(require_session)],
    db: AsyncSession = Depends(get_rls_db),
) -> ApiKeyIssuedResponse:
    """Replace a live key: same name, scopes and expiry, new secret. The old key
    stops working when this commits."""
    user_id, generation = str(current_user.id), int(current_user.credential_generation or 0)
    _require_available()
    await _reauthenticate(request, db, current_user, body.current_password)
    try:
        key, token = await pk.rotate_key(db, user_id, str(key_id), session_generation=generation)
    except pk.KeyRefusedError as exc:
        await db.rollback()
        raise _refused(exc) from None
    issued = ApiKeyIssuedResponse(key=_item(key, generation, datetime.now(UTC)), token=token)
    await db.commit()
    audit_log(request, "api_key_rotated", user_id, detail=f"old_id={key_id} new_id={key.id}")
    return issued


@router.delete("/{key_id}", status_code=status.HTTP_204_NO_CONTENT)
async def revoke_api_key(
    key_id: uuid.UUID,
    request: Request,
    current_user: Annotated[User, Depends(require_session)],
    db: AsyncSession = Depends(get_rls_db),
) -> None:
    """Revoke a key (live or already dead). No password: revoking only removes
    access. 404 for an unknown, another account's, or already revoked key."""
    user_id, generation = str(current_user.id), int(current_user.credential_generation or 0)
    await rate_limit(request, zone="auth", identifier=f"api-keys-revoke:{user_id}")
    try:
        revoked = await pk.revoke_key(db, user_id, str(key_id), session_generation=generation)
    except pk.KeyRefusedError as exc:
        await db.rollback()
        raise _refused(exc) from None
    if not revoked:
        await db.rollback()
        raise HTTPException(status.HTTP_404_NOT_FOUND, "API key not found.")
    await db.commit()
    audit_log(request, "api_key_revoked", user_id, detail=f"id={key_id}")
