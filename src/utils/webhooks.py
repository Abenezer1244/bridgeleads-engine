"""Customer webhooks: signing secrets, the signed body, and which URLs may receive one.

Standard Webhooks (https://www.standardwebhooks.com): HMAC-SHA256 over
``{webhook-id}.{webhook-timestamp}.{body}``, keyed with the base64 part of the secret.
Separate from the legacy per-scraper webhook's signature in src/workers/webhook_delivery.py.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import uuid
from datetime import UTC, datetime
from urllib.parse import urlsplit

from src.api.middleware.security import validate_outbound_webhook
from src.utils.crypto import blind_index

SECRET_PREFIX = "whsec_"


def new_secret() -> str:
    return SECRET_PREFIX + base64.b64encode(secrets.token_bytes(32)).decode("ascii")


def _key(secret: str) -> bytes:
    if not secret.startswith(SECRET_PREFIX):
        raise ValueError("malformed webhook secret")
    key = base64.b64decode(secret[len(SECRET_PREFIX):], validate=True)
    if len(key) < 24:  # the standard's minimum
        raise ValueError("malformed webhook secret")
    return key


def sign(signing_secrets: list[str], message_id: str, timestamp: str, body: bytes) -> str:
    """The ``webhook-signature`` header: one signature per secret, space separated."""
    signed = f"{message_id}.{timestamp}.".encode() + body
    return " ".join(
        "v1," + base64.b64encode(hmac.new(_key(s), signed, hashlib.sha256).digest()).decode("ascii")
        for s in signing_secrets)


def event_public_id(event_id: str) -> str:
    return "evt_" + uuid.UUID(str(event_id)).hex


def event_body(event_type: str, created_at: datetime, data: dict) -> bytes:
    """The exact bytes every attempt sends for one event."""
    return json.dumps(
        {"type": event_type, "timestamp": created_at.astimezone(UTC).isoformat(), "data": data},
        separators=(",", ":"), sort_keys=True, ensure_ascii=False).encode("utf-8")


def verification_code(endpoint_id: str) -> str:
    """What a test sent to an unverified endpoint carries, and its owner gives back. Derived,
    not stored: neither the database nor the delivery history has it to leak."""
    return blind_index(f"webhook-endpoint-proof:{uuid.UUID(str(endpoint_id))}")[:32]


def check_url(url: str) -> None:
    """Raise ValueError unless ``url`` may receive webhooks. Resolves DNS (SSRF)."""
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError:  # its text can quote the authority, which can hold a credential
        raise ValueError("Invalid webhook URL") from None
    if "@" in parts.netloc or "#" in url:
        raise ValueError("Webhook URL must not contain credentials or a fragment")
    if port not in (None, 443) or parts.netloc.endswith(":"):
        raise ValueError("Webhook URL must use port 443")
    validate_outbound_webhook(url)
