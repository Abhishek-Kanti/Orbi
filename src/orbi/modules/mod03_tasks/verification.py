"""MOD-03: Bounded, redacted sanitization helpers for Verification Loop V1 evidence."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from orbi.modules.mod15_audit import redact_audit_details, sanitize_user_error_message

MAX_VERIFICATION_SUMMARY_BYTES = 2048
MAX_VERIFICATION_SUMMARY_DEPTH = 4
MAX_VERIFICATION_SUMMARY_KEYS = 20
MAX_VERIFICATION_SUMMARY_LIST_ITEMS = 10
MAX_VERIFICATION_STRING_LEN = 256
MAX_VERIFICATION_MISMATCH_REASON_CHARS = 500


def _bound_value(value: Any, *, depth: int) -> Any:
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, str):
        if len(value) > MAX_VERIFICATION_STRING_LEN:
            return f"{value[:MAX_VERIFICATION_STRING_LEN]}...[TRUNCATED]"
        return value
    if depth >= MAX_VERIFICATION_SUMMARY_DEPTH:
        return "[MAX_DEPTH_TRUNCATED]"
    if isinstance(value, Mapping):
        bounded: dict[str, Any] = {}
        items = list(value.items())
        for key, item in items[:MAX_VERIFICATION_SUMMARY_KEYS]:
            bounded[str(key)[:128]] = _bound_value(item, depth=depth + 1)
        omitted = len(items) - MAX_VERIFICATION_SUMMARY_KEYS
        if omitted > 0:
            bounded["_truncated_keys"] = omitted
        return bounded
    if isinstance(value, list):
        bounded_list = [
            _bound_value(item, depth=depth + 1)
            for item in value[:MAX_VERIFICATION_SUMMARY_LIST_ITEMS]
        ]
        omitted = len(value) - MAX_VERIFICATION_SUMMARY_LIST_ITEMS
        if omitted > 0:
            bounded_list.append(f"...[{omitted} more items]")
        return bounded_list
    text = str(value)
    if len(text) > MAX_VERIFICATION_STRING_LEN:
        return f"{text[:MAX_VERIFICATION_STRING_LEN]}...[TRUNCATED]"
    return text


def sanitize_verification_summary(
    payload: Mapping[str, Any] | None,
    *,
    max_bytes: int = MAX_VERIFICATION_SUMMARY_BYTES,
) -> dict[str, Any]:
    """Redact secrets and bound size/depth of ``expected_summary`` / ``observed_summary``."""
    if max_bytes < 256:
        raise ValueError("max_bytes must be >= 256")
    if payload is None:
        return {}
    if not isinstance(payload, Mapping):
        raise TypeError(
            f"Verification summary must be a mapping or None, got {type(payload).__name__}"
        )

    redacted = redact_audit_details(
        dict(payload),
        max_string_len=MAX_VERIFICATION_STRING_LEN,
    )
    if not isinstance(redacted, dict):
        redacted = {"value": redacted}

    bounded = _bound_value(redacted, depth=0)
    if not isinstance(bounded, dict):
        bounded = {"value": bounded}

    serialized = json.dumps(bounded, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(serialized) <= max_bytes:
        return bounded

    # Deterministically compact into a strictly bounded envelope (accounting for JSON escaping).
    raw_preview = serialized.decode("utf-8", errors="ignore")
    lo, hi = 0, len(raw_preview)
    best_envelope: dict[str, Any] = {
        "_truncated": True,
        "original_bytes": len(serialized),
        "preview": "",
    }
    while lo <= hi:
        mid = (lo + hi) // 2
        candidate = {
            "_truncated": True,
            "original_bytes": len(serialized),
            "preview": raw_preview[:mid],
        }
        candidate_bytes = json.dumps(
            candidate, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
        if len(candidate_bytes) <= max_bytes:
            best_envelope = candidate
            lo = mid + 1
        else:
            hi = mid - 1
    return best_envelope


def sanitize_verification_mismatch_reason(reason: str | None) -> str | None:
    """Redact credentials and bound ``mismatch_reason`` to <= 500 characters."""
    if reason is None:
        return None
    stripped = str(reason).strip()
    if not stripped:
        return None
    return sanitize_user_error_message(
        stripped,
        max_length=MAX_VERIFICATION_MISMATCH_REASON_CHARS,
    )
