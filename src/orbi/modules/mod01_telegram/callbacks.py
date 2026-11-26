"""MOD-01: Stateless compact opaque callback codec enforcing Telegram's 64-byte UTF-8 limit.

Callback data is strictly UNTRUSTED transport routing metadata:
- Contains ONLY compact interaction_id, expected interaction_version, and option_id or page.
- Never contains sensitive action arguments, memory text, approval digests, or trusted user/tenant claims.
- Authorization, tenant matching, expiry, and option lookup are enforced authoritatively in MOD-03.
"""

from __future__ import annotations

import base64
import re
from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

TELEGRAM_CALLBACK_MAX_BYTES = 64
_OPTION_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,16}$")
_B64_UUID_RE = re.compile(r"^[A-Za-z0-9_-]{22}$")
_MAX_PAGE_INDEX = 9999


class CallbackActionKind(StrEnum):
    """Compact callback action prefix."""

    OPTION = "i"
    PAGE = "p"


@dataclass(frozen=True)
class ParsedCallbackData:
    """Decoded (still untrusted) Telegram inline-keyboard callback payload."""

    kind: CallbackActionKind
    interaction_id: UUID
    expected_version: int
    option_id: str | None = None
    page: int | None = None


def _encode_uuid_compact(value: UUID) -> str:
    return base64.urlsafe_b64encode(value.bytes).rstrip(b"=").decode("ascii")


def _decode_uuid_compact(token: str) -> UUID | None:
    if not _B64_UUID_RE.match(token):
        return None
    try:
        raw = base64.urlsafe_b64decode(token + "==")
    except Exception:
        return None
    if len(raw) != 16:
        return None
    return UUID(bytes=raw)


def _assert_within_telegram_limit(encoded: str) -> str:
    byte_len = len(encoded.encode("utf-8"))
    if byte_len > TELEGRAM_CALLBACK_MAX_BYTES:
        raise ValueError(
            f"Encoded Telegram callback_data exceeds {TELEGRAM_CALLBACK_MAX_BYTES} UTF-8 bytes "
            f"(got {byte_len})"
        )
    return encoded


def encode_option_callback(
    *,
    interaction_id: UUID,
    interaction_version: int,
    option_id: str,
) -> str:
    """Encode an opaque option-selection callback strictly within 64 UTF-8 bytes."""
    if isinstance(interaction_version, bool) or not isinstance(interaction_version, int) or interaction_version < 1:
        raise ValueError("interaction_version must be an integer >= 1")
    cleaned_option = option_id.strip()
    if not _OPTION_ID_RE.match(cleaned_option):
        raise ValueError(
            f"Invalid option_id {option_id!r}: must match ^[A-Za-z0-9_-]{{1,16}}$"
        )
    encoded = f"{CallbackActionKind.OPTION.value}:{_encode_uuid_compact(interaction_id)}:{interaction_version}:{cleaned_option}"
    return _assert_within_telegram_limit(encoded)


def encode_page_callback(
    *,
    interaction_id: UUID,
    interaction_version: int,
    page: int,
) -> str:
    """Encode an opaque pagination callback strictly within 64 UTF-8 bytes."""
    if isinstance(interaction_version, bool) or not isinstance(interaction_version, int) or interaction_version < 1:
        raise ValueError("interaction_version must be an integer >= 1")
    if isinstance(page, bool) or not isinstance(page, int) or not (0 <= page <= _MAX_PAGE_INDEX):
        raise ValueError(f"page must be an integer between 0 and {_MAX_PAGE_INDEX}")
    encoded = f"{CallbackActionKind.PAGE.value}:{_encode_uuid_compact(interaction_id)}:{interaction_version}:{page}"
    return _assert_within_telegram_limit(encoded)


def decode_callback_data(raw: str | None) -> ParsedCallbackData | None:
    """Parse untrusted Telegram ``callback_data`` fail-closed; returns ``None`` if invalid."""
    if not isinstance(raw, str) or not raw:
        return None
    if len(raw.encode("utf-8")) > TELEGRAM_CALLBACK_MAX_BYTES:
        return None
    parts = raw.split(":")
    if len(parts) != 4:
        return None
    kind_str, uuid_tok, ver_str, target = parts
    try:
        kind = CallbackActionKind(kind_str)
    except ValueError:
        return None
    interaction_id = _decode_uuid_compact(uuid_tok)
    if interaction_id is None:
        return None
    if not ver_str.isascii() or not ver_str.isdigit():
        return None
    expected_version = int(ver_str)
    if expected_version < 1:
        return None

    if kind == CallbackActionKind.OPTION:
        if not _OPTION_ID_RE.match(target):
            return None
        return ParsedCallbackData(
            kind=kind,
            interaction_id=interaction_id,
            expected_version=expected_version,
            option_id=target,
            page=None,
        )

    if not target.isascii() or not target.isdigit():
        return None
    page = int(target)
    if page > _MAX_PAGE_INDEX:
        return None
    return ParsedCallbackData(
        kind=kind,
        interaction_id=interaction_id,
        expected_version=expected_version,
        option_id=None,
        page=page,
    )
