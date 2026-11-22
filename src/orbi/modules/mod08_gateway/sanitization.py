"""MOD-08: Tool output sanitization and provenance classification."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from orbi.modules.mod07_tool_registry import AdapterType
from orbi.modules.mod08_gateway.models import OutputProvenance
from orbi.modules.mod15_audit import redact_audit_details


def sanitize_tool_output(
    payload: Mapping[str, Any],
    *,
    max_string_len: int = 4096,
) -> dict[str, Any]:
    """Strip credentials, tokens, DB passwords, and oversized values from tool outputs."""
    if not isinstance(payload, Mapping):
        raise TypeError(f"Tool output must be a mapping, got {type(payload).__name__}")
    sanitized = redact_audit_details(dict(payload), max_string_len=max_string_len)
    if not isinstance(sanitized, dict):
        return {"value": sanitized}
    return sanitized


def provenance_for_adapter(adapter_type: AdapterType) -> OutputProvenance:
    """Classify tool observations as trusted internal utilities or untrusted external I/O."""
    if adapter_type in (AdapterType.NATIVE_PYTHON, AdapterType.AUTOMATION_PLATFORM):
        return OutputProvenance.INTERNAL_TRUSTED
    return OutputProvenance.UNTRUSTED_EXTERNAL
