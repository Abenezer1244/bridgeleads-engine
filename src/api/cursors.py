"""Opaque keyset cursors: (timestamp, row id) as canonical unpadded URL-safe base64.

Unsigned on purpose: a cursor only says where to resume. Every request still applies
its own authorization, tenant and visibility predicates, so a forged cursor can only
move within rows the caller may already see. Decoding is strict: only the exact form
``encode_cursor`` produces is accepted.
"""

from __future__ import annotations

import base64
import binascii
import uuid
from datetime import UTC, datetime

MAX_LENGTH = 200


class InvalidCursorError(ValueError):
    """The cursor is not one this API handed out. Each route answers it its own way."""


def _text(raw: str) -> str:
    return base64.urlsafe_b64encode(raw.encode()).decode().rstrip("=")


def encode_cursor(when: datetime, row_id: str) -> str:
    return _text(f"{when.isoformat()}|{row_id}")


def decode_cursor(value: str) -> tuple[datetime, str]:
    try:
        if len(value) > MAX_LENGTH:
            raise ValueError
        padded = value + "=" * (-len(value) % 4)
        raw = base64.b64decode(padded, altchars=b"-_", validate=True).decode()
        if _text(raw) != value:
            raise ValueError
        when_text, row_id = raw.split("|")
        when = datetime.fromisoformat(when_text)
        row_id = str(uuid.UUID(row_id))
        if when.tzinfo is None or encode_cursor(when, row_id) != value:
            raise ValueError  # only the exact form encode_cursor hands out
        when.astimezone(UTC)
        return when, row_id
    except (ValueError, OverflowError, binascii.Error, UnicodeDecodeError):
        raise InvalidCursorError("invalid cursor") from None
