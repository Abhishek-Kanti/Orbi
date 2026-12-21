"""MOD-08: Tool output sanitization, bounded receipt sizing, and provenance classification."""

from __future__ import annotations

import copy
import json
from collections.abc import Mapping
from typing import Any

from orbi.modules.mod07_tool_registry import AdapterType
from orbi.modules.mod08_gateway.models import OutputProvenance
from orbi.modules.mod15_audit import redact_audit_details

DEFAULT_TOOL_OUTPUT_MAX_STRING_CHARS = 65536
DEFAULT_TOOL_OUTPUT_MAX_BYTES = 262144
DEFAULT_AUDIT_OUTPUT_PREVIEW_MAX_STRING_CHARS = 1024
DEFAULT_AUDIT_OUTPUT_PREVIEW_MAX_BYTES = 8192

_STORAGE_CAP_SUFFIX = "...[storage_capped]"


def sanitize_tool_output(
    payload: Mapping[str, Any],
    *,
    max_string_len: int = DEFAULT_TOOL_OUTPUT_MAX_STRING_CHARS,
) -> dict[str, Any]:
    """Strip credentials, tokens, DB passwords, and oversized strings from tool outputs.

    Secret/credential redaction in ``redact_audit_details`` always executes BEFORE length
    clipping, so raising ``max_string_len`` to preserve full retrievable outputs never
    weakens secret redaction.
    """
    if not isinstance(payload, Mapping):
        raise TypeError(f"Tool output must be a mapping, got {type(payload).__name__}")
    sanitized = redact_audit_details(dict(payload), max_string_len=max(1, int(max_string_len)))
    if not isinstance(sanitized, dict):
        return {"value": sanitized}
    return sanitized


def _serialize_json_bytes(value: Any) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
        default=str,
    ).encode("utf-8")


def _clip_strings_recursively(node: Any, *, max_chars: int) -> Any:
    if isinstance(node, str):
        if len(node) <= max_chars:
            return node
        keep = max(1, max_chars - len(_STORAGE_CAP_SUFFIX))
        return node[:keep] + _STORAGE_CAP_SUFFIX
    if isinstance(node, list):
        return [_clip_strings_recursively(item, max_chars=max_chars) for item in node]
    if isinstance(node, dict):
        return {k: _clip_strings_recursively(v, max_chars=max_chars) for k, v in node.items()}
    return node


def _trim_lists_recursively(node: Any, *, max_items: int) -> Any:
    if isinstance(node, list):
        trimmed = node[: max(1, max_items)] if node else []
        return [_trim_lists_recursively(item, max_items=max_items) for item in trimmed]
    if isinstance(node, dict):
        return {k: _trim_lists_recursively(v, max_items=max_items) for k, v in node.items()}
    return node


def enforce_tool_output_byte_cap(
    sanitized: Mapping[str, Any],
    *,
    max_bytes: int = DEFAULT_TOOL_OUTPUT_MAX_BYTES,
) -> tuple[dict[str, Any], int, bool]:
    """Enforce a hard UTF-8 serialized byte cap on a sanitized tool output dict in-place.

    Never injects unexpected top-level keys so ``additionalProperties: False`` JSON Schemas
    remain valid even when an oversized payload is trimmed.
    Returns ``(bounded_dict, utf8_byte_length, was_capped)``.
    """
    cap = max(256, int(max_bytes))
    candidate = dict(sanitized)
    encoded = _serialize_json_bytes(candidate)
    if len(encoded) <= cap:
        return candidate, len(encoded), False

    working: dict[str, Any] = copy.deepcopy(candidate)
    # Pass 1: Progressively tighten string leaf ceilings while preserving schema structure.
    for str_cap in (32768, 16384, 8192, 4096, 2048, 1024, 512, 256, 128, 64):
        working = _clip_strings_recursively(working, max_chars=str_cap)
        encoded = _serialize_json_bytes(working)
        if len(encoded) <= cap:
            return working, len(encoded), True

    # Pass 2: Progressively trim large lists from the tail if many small items exceed cap.
    for list_cap in (200, 100, 50, 25, 10, 5, 2, 1):
        working = _trim_lists_recursively(working, max_items=list_cap)
        encoded = _serialize_json_bytes(working)
        if len(encoded) <= cap:
            return working, len(encoded), True

    # Pass 3: Tight final string clip fallback.
    working = _clip_strings_recursively(working, max_chars=32)
    encoded = _serialize_json_bytes(working)
    return working, len(encoded), True


def build_audit_output_preview(
    sanitized: Mapping[str, Any],
    *,
    max_string_len: int = DEFAULT_AUDIT_OUTPUT_PREVIEW_MAX_STRING_CHARS,
    max_bytes: int = DEFAULT_AUDIT_OUTPUT_PREVIEW_MAX_BYTES,
) -> dict[str, Any]:
    """Build a tightly bounded, redacted preview dict for MOD-15 audit logs."""
    clipped = redact_audit_details(dict(sanitized), max_string_len=max(64, int(max_string_len)))
    if not isinstance(clipped, dict):
        clipped = {"value": clipped}
    bounded, _size, _capped = enforce_tool_output_byte_cap(clipped, max_bytes=max_bytes)
    return bounded


def provenance_for_adapter(adapter_type: AdapterType) -> OutputProvenance:
    """Classify tool observations as trusted internal utilities or untrusted external I/O."""
    if adapter_type in (AdapterType.NATIVE_PYTHON, AdapterType.AUTOMATION_PLATFORM):
        return OutputProvenance.INTERNAL_TRUSTED
    return OutputProvenance.UNTRUSTED_EXTERNAL
