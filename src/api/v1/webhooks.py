"""/api/v1/webhook-endpoints (webhooks:read, webhooks:write). P4c-2.

The dashboard's own service (src/api/webhook_endpoints.py). A key has no password to ask
for, so webhooks:write is the authority, rechecked with the key locked at every change.

Create and rotate need an Idempotency-Key, remembered for 30 days: a repeat answers 200
with the endpoint and no secret, whatever happened to it since, or 409 once it is deleted.
A caller that lost the first answer rotates again with a new key.
"""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from dataclasses import asdict
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request, Response
from pydantic import BaseModel, Field

from src.api import public_keys as pk
from src.api import webhook_endpoints as we
from src.api.middleware.rate_limit import rate_limit
from src.api.middleware.security import audit_log
from src.api.routes.webhook_endpoints import delivery_page, spend_a_send
from src.api.schemas import (
    WebhookDeliveryDetail,
    WebhookDeliveryItem,
    WebhookDeliveryListResponse,
    WebhookDeliveryStatus,
    WebhookEndpointFields,
    WebhookEndpointItem,
    WebhookEndpointUpdateRequest,
    WebhookEndpointVerifyRequest,
)
from src.api.v1.auth import _LIMIT_BOUND_S, Db, require_api_key
from src.api.v1.errors import V1Error, statement_deadline
from src.api.v1.scrapers import IdempotencyKey, _cursor, one_idempotency_key

router = APIRouter(prefix="/webhook-endpoints")

Reader = Annotated[pk.AuthenticatedKey, Depends(require_api_key("webhooks:read"))]
Writer = Annotated[pk.AuthenticatedKey, Depends(require_api_key("webhooks:write"))]

_REFUSED = {  # webhook_endpoints.Refused code -> (status, v1 code)
    "key_revoked": (401, "invalid_api_key"),
    "insufficient_scope": (403, "insufficient_scope"),
    "plan": (403, "plan_required"),
    "unavailable": (404, "not_found"),
    "not_found": (404, "not_found"),
    "endpoint_limit": (409, "webhook_endpoint_limit"),
    "endpoint_deleted": (409, "webhook_endpoint_deleted"),
    "endpoint_disabled": (409, "webhook_endpoint_disabled"),
    "endpoint_unverified": (409, "webhook_endpoint_unverified"),
    "test_in_progress": (409, "webhook_test_in_progress"),
    "not_retryable": (409, "webhook_delivery_not_retryable"),
    "invalid_verification_code": (422, "invalid_verification_code"),
    "invalid_webhook_url": (422, "invalid_webhook_url"),
    "idempotency_key_reused": (422, "idempotency_key_reused"),
    "busy": (503, "service_unavailable"),
}


class WebhookEndpointList(BaseModel):
    data: list[WebhookEndpointItem]  # all of them: an account has at most 5


class IssuedWebhookEndpoint(BaseModel):
    endpoint: WebhookEndpointItem
    secret: str | None = Field(description="The signing secret, in the first answer only. "
                                           "Null on a replay.")


_REPLAY = {200: {"model": IssuedWebhookEndpoint,
                 "description": "A replay: the endpoint as it is now, without the secret."}}


@asynccontextmanager
async def _answering(db):
    """A bounded transaction; the service's refusals become v1 errors."""
    try:
        async with statement_deadline(db):
            yield
    except we.Refused as exc:
        await db.rollback()
        status, code = _REFUSED[exc.code]
        raise V1Error(status, code, exc.message, headers={"Retry-After": "5"} if status == 503 else None,
                      ) from None


def _item(endpoint: we.Endpoint) -> WebhookEndpointItem:
    return WebhookEndpointItem(**asdict(endpoint))


def _audit(request: Request, event: str, user_id: str, endpoint_id, auth: pk.AuthenticatedKey) -> None:
    audit_log(request, event, user_id, detail=f"id={endpoint_id} api_key={auth.key_id}")


@router.get("", response_model=WebhookEndpointList)
async def list_webhook_endpoints(auth: Reader, db: Db) -> WebhookEndpointList:
    async with _answering(db):
        return WebhookEndpointList(data=[_item(e) for e in await we.list_endpoints(db, auth.user.id)])


@router.post("", response_model=IssuedWebhookEndpoint, status_code=201, responses=_REPLAY)
async def create_webhook_endpoint(
    body: WebhookEndpointFields, request: Request, response: Response, auth: Writer, db: Db,
    idempotency_key: IdempotencyKey,
) -> IssuedWebhookEndpoint:
    """Add an endpoint, switched off until it is verified. 201 with its signing secret, 200
    without it for a replay."""
    one_idempotency_key(request)
    user_id = auth.user.id  # a plain value: a rollback expires auth.user
    retry = we.Retry.of(idempotency_key, op="create", **body.model_dump())
    async with _answering(db):
        endpoint, secret = await we.replay(db, user_id, retry), None
    if endpoint is None:
        await db.commit()  # no transaction is held while waiting on Redis or DNS
        # The dashboard's own per-account budget, on top of the key's: more keys buy no more.
        await rate_limit(request, zone="writes", identifier=user_id, bound=_LIMIT_BOUND_S)
        try:
            await we.check_url(body.url)
        except we.Refused as exc:
            status, code = _REFUSED[exc.code]
            raise V1Error(status, code, exc.message,
                          headers={"Retry-After": "5"} if status == 503 else None) from None
        async with _answering(db):
            endpoint, secret = await we.create_endpoint(
                db, user_id, url=body.url, event_types=body.event_types,
                description=body.description, by=auth.key_id, retry=retry)
            await db.commit()
    if secret is None:
        response.status_code = 200
    else:
        _audit(request, "webhook_endpoint_created", user_id, endpoint.id, auth)
    return IssuedWebhookEndpoint(endpoint=_item(endpoint), secret=secret)


@router.get("/{endpoint_id}", response_model=WebhookEndpointItem)
async def get_webhook_endpoint(endpoint_id: uuid.UUID, auth: Reader, db: Db) -> WebhookEndpointItem:
    async with _answering(db):
        return _item(await we.get_endpoint(db, auth.user.id, str(endpoint_id)))


@router.patch("/{endpoint_id}", response_model=WebhookEndpointItem)
async def update_webhook_endpoint(
    endpoint_id: uuid.UUID, body: WebhookEndpointUpdateRequest, request: Request, auth: Writer, db: Db,
) -> WebhookEndpointItem:
    """Change the description, the events, or switch it on or off. Switching it off cancels
    what it still owes. The URL cannot change: add a new endpoint instead."""
    user_id = auth.user.id
    async with _answering(db):
        endpoint = await we.update_endpoint(
            db, user_id, str(endpoint_id), body.model_dump(exclude_unset=True), by=auth.key_id)
        await db.commit()
    _audit(request, "webhook_endpoint_updated", user_id, endpoint_id, auth)
    return _item(endpoint)


@router.delete("/{endpoint_id}", status_code=204)
async def delete_webhook_endpoint(
    endpoint_id: uuid.UUID, request: Request, auth: Writer, db: Db,
) -> None:
    """Remove it and its delivery history. A request already on its way still arrives."""
    user_id = auth.user.id
    async with _answering(db):
        await we.delete_endpoint(db, user_id, str(endpoint_id), by=auth.key_id)
        await db.commit()
    _audit(request, "webhook_endpoint_deleted", user_id, endpoint_id, auth)


@router.post("/{endpoint_id}/rotate-secret", response_model=IssuedWebhookEndpoint, status_code=201,
             responses=_REPLAY)
async def rotate_webhook_secret(
    endpoint_id: uuid.UUID, request: Request, response: Response, auth: Writer, db: Db,
    idempotency_key: IdempotencyKey,
) -> IssuedWebhookEndpoint:
    """A new signing secret. The one before it keeps signing for 24 hours; a second
    rotation drops it at once."""
    one_idempotency_key(request)
    user_id = auth.user.id
    async with _answering(db):
        endpoint, secret = await we.rotate_secret(
            db, user_id, str(endpoint_id), by=auth.key_id,
            retry=we.Retry.of(idempotency_key, op="rotate", endpoint=str(endpoint_id)))
        await db.commit()
    if secret is None:
        response.status_code = 200
    else:
        _audit(request, "webhook_secret_rotated", user_id, endpoint_id, auth)
    return IssuedWebhookEndpoint(endpoint=_item(endpoint), secret=secret)


@router.post("/{endpoint_id}/test", response_model=WebhookDeliveryItem, status_code=202)
async def send_webhook_test(endpoint_id: uuid.UUID, request: Request, auth: Writer, db: Db) -> WebhookDeliveryItem:
    """Queue a webhook.test event for this endpoint: one attempt, one test at a time. Its
    outcome is in the delivery, and never counts for or against the endpoint."""
    user_id = auth.user.id
    await spend_a_send(request, db, user_id)
    async with _answering(db):
        sent = await we.send_test(db, user_id, str(endpoint_id), by=auth.key_id)
        await db.commit()
    _audit(request, "webhook_test_sent", user_id, f"{endpoint_id} delivery={sent.id}", auth)
    return WebhookDeliveryItem(**asdict(sent))


@router.post("/{endpoint_id}/verify", response_model=WebhookEndpointItem)
async def verify_webhook_endpoint(
    endpoint_id: uuid.UUID, body: WebhookEndpointVerifyRequest, request: Request, auth: Writer, db: Db,
) -> WebhookEndpointItem:
    """Switch a new endpoint on with the verification_code from a test it received."""
    user_id = auth.user.id
    await spend_a_send(request, db, user_id)
    async with _answering(db):
        endpoint = await we.verify_endpoint(db, user_id, str(endpoint_id), body.code, by=auth.key_id)
        await db.commit()
    _audit(request, "webhook_endpoint_verified", user_id, endpoint_id, auth)
    return _item(endpoint)


@router.get("/{endpoint_id}/deliveries", response_model=WebhookDeliveryListResponse)
async def list_webhook_deliveries(
    endpoint_id: uuid.UUID, auth: Reader, db: Db,
    status: WebhookDeliveryStatus | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    cursor: Annotated[str | None, Query(max_length=200)] = None,
) -> WebhookDeliveryListResponse:
    before = _cursor(cursor)
    async with _answering(db):
        return delivery_page(*await we.list_deliveries(
            db, auth.user.id, str(endpoint_id), limit=limit, status=status, before=before))


@router.get("/{endpoint_id}/deliveries/{delivery_id}", response_model=WebhookDeliveryDetail)
async def get_webhook_delivery(
    endpoint_id: uuid.UUID, delivery_id: uuid.UUID, auth: Reader, db: Db,
) -> WebhookDeliveryDetail:
    async with _answering(db):
        row, body = await we.read_delivery(db, auth.user.id, str(endpoint_id), str(delivery_id))
    return WebhookDeliveryDetail(**asdict(row), body=body)


@router.post("/{endpoint_id}/deliveries/{delivery_id}/retry", response_model=WebhookDeliveryItem,
             status_code=202)
async def retry_webhook_delivery(
    endpoint_id: uuid.UUID, delivery_id: uuid.UUID, request: Request, auth: Writer, db: Db,
) -> WebhookDeliveryItem:
    """Send an exhausted or cancelled delivery again, with the same webhook-id: once, within
    30 days of its event. It gets a full new cycle of attempts."""
    user_id = auth.user.id
    await spend_a_send(request, db, user_id)
    async with _answering(db):
        before, now = await we.retry_delivery(
            db, user_id, str(endpoint_id), str(delivery_id), by=auth.key_id)
        await db.commit()
    _audit(request, "webhook_delivery_retried", user_id,
           f"{endpoint_id} delivery={delivery_id} was={before.status}/{before.attempts}", auth)
    return WebhookDeliveryItem(**asdict(now))
