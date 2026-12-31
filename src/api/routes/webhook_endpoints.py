"""Customer webhook endpoints, managed from the dashboard (Public API P4c-1).

Like /auth/api-keys: a signed-in session, and the password for anything that reveals a
signing secret (create, rotate). A secret is in one response only; every /auth/ response is
no-store. Listing, switching off and deleting stay available after a downgrade, with the
public API switched off, and (list, delete) under the legal re-acceptance gate.
"""
from __future__ import annotations

import uuid
from dataclasses import asdict
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from sqlalchemy.ext.asyncio import AsyncSession

from src.api import public_keys as pk
from src.api import webhook_endpoints as we
from src.api.auth import require_session
from src.api.cursors import InvalidCursorError, decode_cursor, encode_cursor
from src.api.deps import get_rls_db
from src.api.middleware.rate_limit import rate_limit
from src.api.middleware.security import audit_log
from src.api.routes.api_keys import _REFUSED_STATUS
from src.api.routes.auth import _reauthenticate
from src.api.schemas import (
    ReauthRequest,
    WebhookDeliveryDetail,
    WebhookDeliveryItem,
    WebhookDeliveryListResponse,
    WebhookDeliveryStatus,
    WebhookEndpointCreateRequest,
    WebhookEndpointIssuedResponse,
    WebhookEndpointItem,
    WebhookEndpointListResponse,
    WebhookEndpointUpdateRequest,
    WebhookEndpointVerifyRequest,
)
from src.config import settings
from src.db import User

router = APIRouter(prefix="/auth/webhook-endpoints", tags=["webhook-endpoints"])

_STATUS = {
    **_REFUSED_STATUS,
    "unavailable": status.HTTP_404_NOT_FOUND,
    "invalid_webhook_url": status.HTTP_422_UNPROCESSABLE_CONTENT,
    "endpoint_limit": status.HTTP_409_CONFLICT,
    "endpoint_disabled": status.HTTP_409_CONFLICT,
    "endpoint_unverified": status.HTTP_409_CONFLICT,
    "invalid_verification_code": status.HTTP_422_UNPROCESSABLE_CONTENT,
    "test_in_progress": status.HTTP_409_CONFLICT,
    "not_retryable": status.HTTP_409_CONFLICT,
    "busy": status.HTTP_503_SERVICE_UNAVAILABLE,
}
Session = Annotated[User, Depends(require_session)]


def _refused(exc: we.Refused) -> HTTPException:
    return HTTPException(_STATUS[exc.code], exc.message)


def _item(endpoint: we.Endpoint) -> WebhookEndpointItem:
    return WebhookEndpointItem(**asdict(endpoint))


def _require_entitled(user: User) -> None:
    """Before any password check or DNS lookup; the locked check still decides."""
    try:
        we.require_entitled(user)
    except we.Refused as exc:
        raise _refused(exc) from None


@router.get("", response_model=WebhookEndpointListResponse)
async def list_webhook_endpoints(
    current_user: Session, db: AsyncSession = Depends(get_rls_db),
) -> WebhookEndpointListResponse:
    return WebhookEndpointListResponse(
        data=[_item(e) for e in await we.list_endpoints(db, str(current_user.id))],
        max_endpoints=we.MAX_ENDPOINTS,
        webhooks_enabled=settings.PUBLIC_API_ENABLED and pk.plan_allows_api(current_user))


@router.post("", response_model=WebhookEndpointIssuedResponse, status_code=status.HTTP_201_CREATED)
async def create_webhook_endpoint(
    body: WebhookEndpointCreateRequest, request: Request, current_user: Session,
    db: AsyncSession = Depends(get_rls_db),
) -> WebhookEndpointIssuedResponse:
    """Add an endpoint. The signing secret is in this response only."""
    user_id, generation = str(current_user.id), int(current_user.credential_generation or 0)
    _require_entitled(current_user)
    await _reauthenticate(request, db, current_user, body.current_password)
    await db.rollback()  # no transaction stays open across the DNS lookup
    try:
        await we.check_url(body.url)
        endpoint, secret = await we.create_endpoint(
            db, user_id, url=body.url, event_types=body.event_types, description=body.description,
            by=generation)
    except we.Refused as exc:
        await db.rollback()
        raise _refused(exc) from None
    await db.commit()
    audit_log(request, "webhook_endpoint_created", user_id, detail=f"id={endpoint.id}")
    return WebhookEndpointIssuedResponse(endpoint=_item(endpoint), secret=secret)


@router.patch("/{endpoint_id}", response_model=WebhookEndpointItem)
async def update_webhook_endpoint(
    endpoint_id: uuid.UUID, body: WebhookEndpointUpdateRequest, request: Request,
    current_user: Session, db: AsyncSession = Depends(get_rls_db),
) -> WebhookEndpointItem:
    """Change the description, the events, or switch it on or off. Switching it off cancels
    what it still owes. The URL cannot change: add a new endpoint instead."""
    user_id, generation = str(current_user.id), int(current_user.credential_generation or 0)
    await rate_limit(request, zone="auth", identifier=f"webhook-endpoints:{user_id}")
    changes = body.model_dump(exclude_unset=True)
    try:
        endpoint = await we.update_endpoint(db, user_id, str(endpoint_id), changes,
                                            by=generation)
    except we.Refused as exc:
        await db.rollback()
        raise _refused(exc) from None
    await db.commit()
    audit_log(request, "webhook_endpoint_updated", user_id,
              detail=f"id={endpoint_id} fields={','.join(sorted(changes))} enabled={endpoint.enabled}")
    return _item(endpoint)


@router.delete("/{endpoint_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_webhook_endpoint(
    endpoint_id: uuid.UUID, request: Request, current_user: Session,
    db: AsyncSession = Depends(get_rls_db),
) -> None:
    user_id, generation = str(current_user.id), int(current_user.credential_generation or 0)
    await rate_limit(request, zone="auth", identifier=f"webhook-endpoints:{user_id}")
    try:
        await we.delete_endpoint(db, user_id, str(endpoint_id), by=generation)
    except we.Refused as exc:
        await db.rollback()
        raise _refused(exc) from None
    await db.commit()
    audit_log(request, "webhook_endpoint_deleted", user_id, detail=f"id={endpoint_id}")


@router.post("/{endpoint_id}/rotate-secret", response_model=WebhookEndpointIssuedResponse,
             status_code=status.HTTP_201_CREATED)
async def rotate_webhook_secret(
    endpoint_id: uuid.UUID, body: ReauthRequest, request: Request, current_user: Session,
    db: AsyncSession = Depends(get_rls_db),
) -> WebhookEndpointIssuedResponse:
    """A new signing secret, in this response only. The one before it keeps signing for 24
    hours; a second rotation drops it at once."""
    user_id, generation = str(current_user.id), int(current_user.credential_generation or 0)
    _require_entitled(current_user)
    await _reauthenticate(request, db, current_user, body.current_password)
    try:
        endpoint, secret = await we.rotate_secret(db, user_id, str(endpoint_id),
                                                  by=generation)
    except we.Refused as exc:
        await db.rollback()
        raise _refused(exc) from None
    await db.commit()
    audit_log(request, "webhook_secret_rotated", user_id, detail=f"id={endpoint_id}")
    return WebhookEndpointIssuedResponse(endpoint=_item(endpoint), secret=secret)


async def spend_a_send(request: Request, db: AsyncSession, user_id: str) -> None:
    """One of the account's 5 test sends, retries and verification attempts a minute,
    whichever surface asks."""
    await db.commit()  # no transaction is held while waiting on Redis
    await rate_limit(request, zone="webhook_sends", identifier=user_id, bound=0.5)


@router.post("/{endpoint_id}/test", response_model=WebhookDeliveryItem, status_code=status.HTTP_202_ACCEPTED)
async def send_webhook_test(
    endpoint_id: uuid.UUID, request: Request, current_user: Session, db: AsyncSession = Depends(get_rls_db),
) -> WebhookDeliveryItem:
    """Queue a webhook.test event for this endpoint: one attempt, one test at a time. Its
    outcome is in the delivery, and never counts for or against the endpoint."""
    user_id, generation = str(current_user.id), int(current_user.credential_generation or 0)
    await spend_a_send(request, db, user_id)
    try:
        sent = await we.send_test(db, user_id, str(endpoint_id), by=generation)
    except we.Refused as exc:
        await db.rollback()
        raise _refused(exc) from None
    await db.commit()
    audit_log(request, "webhook_test_sent", user_id, detail=f"id={endpoint_id} delivery={sent.id}")
    return WebhookDeliveryItem(**asdict(sent))


@router.post("/{endpoint_id}/verify", response_model=WebhookEndpointItem)
async def verify_webhook_endpoint(
    endpoint_id: uuid.UUID, body: WebhookEndpointVerifyRequest, request: Request, current_user: Session,
    db: AsyncSession = Depends(get_rls_db),
) -> WebhookEndpointItem:
    """Switch a new endpoint on with the verification_code from a test it received."""
    user_id, generation = str(current_user.id), int(current_user.credential_generation or 0)
    await spend_a_send(request, db, user_id)
    try:
        endpoint = await we.verify_endpoint(db, user_id, str(endpoint_id), body.code, by=generation)
    except we.Refused as exc:
        await db.rollback()
        raise _refused(exc) from None
    await db.commit()
    audit_log(request, "webhook_endpoint_verified", user_id, detail=f"id={endpoint_id}")
    return _item(endpoint)


def delivery_page(rows: list[we.Delivery], has_more: bool) -> WebhookDeliveryListResponse:
    return WebhookDeliveryListResponse(
        data=[WebhookDeliveryItem(**asdict(d)) for d in rows], has_more=has_more,
        next_cursor=encode_cursor(rows[-1].created_at, rows[-1].id) if has_more else None)


# The query parameter is `status`, which here is fastapi's module.
@router.get("/{endpoint_id}/deliveries", response_model=WebhookDeliveryListResponse)
async def list_webhook_deliveries(
    endpoint_id: uuid.UUID, current_user: Session, db: AsyncSession = Depends(get_rls_db),
    delivery_status: Annotated[WebhookDeliveryStatus | None, Query(alias="status")] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    cursor: Annotated[str | None, Query(max_length=200)] = None,
) -> WebhookDeliveryListResponse:
    try:
        before = decode_cursor(cursor) if cursor is not None else None
    except InvalidCursorError:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "The cursor is not valid.") from None
    try:
        return delivery_page(*await we.list_deliveries(
            db, str(current_user.id), str(endpoint_id), limit=limit, status=delivery_status, before=before))
    except we.Refused as exc:
        raise _refused(exc) from None


@router.get("/{endpoint_id}/deliveries/{delivery_id}", response_model=WebhookDeliveryDetail)
async def get_webhook_delivery(
    endpoint_id: uuid.UUID, delivery_id: uuid.UUID, current_user: Session,
    db: AsyncSession = Depends(get_rls_db),
) -> WebhookDeliveryDetail:
    try:
        row, body = await we.read_delivery(db, str(current_user.id), str(endpoint_id), str(delivery_id))
    except we.Refused as exc:
        raise _refused(exc) from None
    return WebhookDeliveryDetail(**asdict(row), body=body)


@router.post("/{endpoint_id}/deliveries/{delivery_id}/retry", response_model=WebhookDeliveryItem,
             status_code=status.HTTP_202_ACCEPTED)
async def retry_webhook_delivery(
    endpoint_id: uuid.UUID, delivery_id: uuid.UUID, request: Request, current_user: Session,
    db: AsyncSession = Depends(get_rls_db),
) -> WebhookDeliveryItem:
    """Send an exhausted or cancelled delivery again, with the same webhook-id: once, within
    30 days of its event. It gets a full new cycle of attempts."""
    user_id, generation = str(current_user.id), int(current_user.credential_generation or 0)
    await spend_a_send(request, db, user_id)
    try:
        before, now = await we.retry_delivery(
            db, user_id, str(endpoint_id), str(delivery_id), by=generation)
    except we.Refused as exc:
        await db.rollback()
        raise _refused(exc) from None
    await db.commit()
    audit_log(request, "webhook_delivery_retried", user_id,
              detail=f"id={endpoint_id} delivery={delivery_id} was={before.status}/{before.attempts}")
    return WebhookDeliveryItem(**asdict(now))
