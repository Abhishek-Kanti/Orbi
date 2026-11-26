"""Audit payload redaction helpers enforcing NFR-SEC-06 secret exclusion."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import SecretStr

REDACTED = "[REDACTED]"

_SENSITIVE_EXACT_KEYS: frozenset[str] = frozenset(
    {
        "authorization",
        "proxy_authorization",
        "cookie",
        "set_cookie",
        "password",
        "passwd",
        "passphrase",
        "secret",
        "client_secret",
        "secret_key",
        "private_key",
        "api_key",
        "apikey",
        "access_key",
        "credential",
        "credentials",
        "token",
        "access_token",
        "refresh_token",
        "id_token",
        "auth_token",
        "bearer_token",
        "oauth_token",
        "session_token",
        "session_id",
        "x_api_key",
    }
)

_SENSITIVE_KEY_SEGMENTS: frozenset[str] = frozenset(
    {
        "password",
        "passwd",
        "passphrase",
        "secret",
        "credential",
        "credentials",
        "authorization",
        "cookie",
        "cookies",
        "bearer",
        "private",
        "apikey",
    }
)

_BENIGN_TOKEN_COUNT_KEYS: frozenset[str] = frozenset(
    {
        "token_count",
        "tokens",
        "max_tokens",
        "prompt_tokens",
        "completion_tokens",
        "input_tokens",
        "output_tokens",
        "total_tokens",
    }
)

_STRING_SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    # PEM private key blocks
    (
        re.compile(
            r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
            re.IGNORECASE,
        ),
        "[REDACTED_PRIVATE_KEY]",
    ),
    # Authorization header schemes
    (
        re.compile(r"\b(Bearer|Basic|Token)\s+[A-Za-z0-9._~+/=-]{8,}", re.IGNORECASE),
        r"\1 [REDACTED]",
    ),
    # URL userinfo credentials: scheme://user:password@host
    (
        re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://[^:\s/@]+):([^@\s/]+)@"),
        r"\1:[REDACTED]@",
    ),
    # Well-known provider API key / token prefixes
    (
        re.compile(
            r"\b(?:sk-ant-|sk-proj-|sk-|AIza|gsk_|ghp_|gho_|ghu_|ghs_|xoxb-|xoxp-|AKIA)[A-Za-z0-9_\-]{10,}\b"
        ),
        REDACTED,
    ),
    # Telegram Bot API URL segments (bot<id>:<secret>) and standalone bot tokens
    (
        re.compile(r"\bbot\d{6,15}:[A-Za-z0-9_-]{10,}\b"),
        "bot[REDACTED]",
    ),
    (
        re.compile(r"\b\d{6,15}:[A-Za-z0-9_-]{15,}\b"),
        REDACTED,
    ),
)


def _is_sensitive_key(key: str) -> bool:
    normalized = re.sub(r"[^a-z0-9]+", "_", key.lower()).strip("_")
    if not normalized:
        return False
    if normalized in _BENIGN_TOKEN_COUNT_KEYS:
        return False
    if normalized in _SENSITIVE_EXACT_KEYS:
        return True
    segments = set(normalized.split("_"))
    if segments & _SENSITIVE_KEY_SEGMENTS:
        return True
    if "token" in segments and not (segments & {"count", "counts", "limit", "max", "usage"}):
        return True
    if "key" in segments and (segments & {"api", "secret", "private", "access", "signing", "auth"}):
        return True
    return False


def _redact_string(text: str, *, max_string_len: int) -> str:
    sanitized = text
    for pattern, replacement in _STRING_SECRET_PATTERNS:
        sanitized = pattern.sub(replacement, sanitized)
    if len(sanitized) > max_string_len:
        return f"{sanitized[:max_string_len]}...[TRUNCATED]"
    return sanitized


def redact_audit_details(value: Any, *, max_string_len: int = 4096) -> Any:
    """Recursively redact secrets, credentials, and oversized payloads for MOD-15 storage."""
    if max_string_len <= 0:
        raise ValueError("max_string_len must be > 0")

    if isinstance(value, SecretStr):
        return REDACTED

    if value is None or isinstance(value, (bool, int, float)):
        return value

    if isinstance(value, UUID):
        return str(value)

    if isinstance(value, datetime):
        return value.isoformat()

    if isinstance(value, (bytes, bytearray, memoryview)):
        return f"[BINARY {len(value)} BYTES REDACTED]"

    if isinstance(value, str):
        return _redact_string(value, max_string_len=max_string_len)

    if isinstance(value, Mapping):
        redacted_dict: dict[str, Any] = {}
        for raw_key, raw_val in value.items():
            key_str = str(raw_key)
            if _is_sensitive_key(key_str):
                redacted_dict[key_str] = REDACTED
            else:
                redacted_dict[key_str] = redact_audit_details(
                    raw_val,
                    max_string_len=max_string_len,
                )
        return redacted_dict

    if isinstance(value, (list, tuple, set, frozenset)):
        return [
            redact_audit_details(item, max_string_len=max_string_len)
            for item in value
        ]

    return _redact_string(str(value), max_string_len=max_string_len)


def sanitize_user_message(
    message: str,
    *,
    extra_secrets: Sequence[str] = (),
    max_length: int = 24000,
) -> str:
    """Redact credentials while preserving Markdown structure, newlines, indentation, and code blocks."""
    if max_length <= 0:
        raise ValueError("max_length must be > 0")
    cleaned = str(message).replace("\r\n", "\n").replace("\r", "\n")
    for secret in extra_secrets:
        if isinstance(secret, str):
            stripped = secret.strip()
            if stripped:
                cleaned = cleaned.replace(stripped, REDACTED)
    for pattern, replacement in _STRING_SECRET_PATTERNS:
        cleaned = pattern.sub(replacement, cleaned)
    # Trim leading/trailing blank lines only; preserve internal newlines, paragraph breaks, and indentation.
    cleaned = cleaned.strip("\n")
    if len(cleaned) > max_length:
        return f"{cleaned[: max(1, max_length - 3)].rstrip()}..."
    return cleaned


def sanitize_user_error_message(
    message: str,
    *,
    extra_secrets: Sequence[str] = (),
    max_length: int = 400,
) -> str:
    """Redact credentials, strip excess whitespace, and cap length for user-facing messages."""
    if max_length <= 0:
        raise ValueError("max_length must be > 0")
    cleaned = str(message)
    for secret in extra_secrets:
        if isinstance(secret, str):
            stripped = secret.strip()
            if stripped:
                cleaned = cleaned.replace(stripped, REDACTED)
    cleaned = _redact_string(cleaned, max_string_len=max_length * 2)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    if len(cleaned) > max_length:
        return f"{cleaned[: max(1, max_length - 3)].rstrip()}..."
    return cleaned
