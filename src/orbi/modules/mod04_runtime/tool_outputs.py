"""MOD-04: Bounded tool-output previewing and tenant-scoped chunked retrieval.

Large tool outputs are never silently lost or dumped raw into LLM context:
- Complete sanitized outputs remain durably stored in PostgreSQL
  ``orbi_app.step_execution_receipts.sanitized_output`` (authoritative MOD-08 ledger).
- Outputs exceeding ``inline_max_chars`` are presented to the model as a compact structured
  preview containing a stable ``output_ref`` (the ``receipt_id``) and explicit retrieval hints.
- The model can retrieve omitted content on demand in bounded character ranges via the
  read-only ``runtime.read_tool_output`` control action, strictly enforced against
  ``(tenant_id, task_id, owner_user_id)`` ownership boundaries.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from orbi.db.pool import DatabasePools
from orbi.modules.mod04_runtime.models import ToolSchemaSpec

RUNTIME_READ_TOOL_OUTPUT_ACTION = "runtime.read_tool_output"
DEFAULT_TOOL_OUTPUT_INLINE_MAX_CHARS = 6000
DEFAULT_TOOL_OUTPUT_PREVIEW_CHARS = 1500
DEFAULT_TOOL_OUTPUT_CHUNK_LIMIT = 2000
MAX_TOOL_OUTPUT_CHUNK_LIMIT = 4000

_PRESERVED_METADATA_KEYS: tuple[str, ...] = (
    "tier",
    "status",
    "outcome",
    "updated",
    "verified",
    "verification_status",
    "launched",
    "clicked",
    "selected",
    "focused",
    "closed",
    "snapshot_id",
    "hwnd",
    "process_name",
    "control_type",
    "target_ref",
    "count",
    "filtered_out_count",
    "value_length",
    "read_back_length",
    "url",
    "title",
    "saved",
    "note_id",
    "memory_unit_id",
    "error",
    "error_code",
)


@dataclass(frozen=True)
class FormattedToolOutput:
    """Serialized tool observation ready for a ``TOOL`` message in model context."""

    content: str
    is_preview: bool
    output_ref: str | None
    total_chars: int
    preview_chars: int
    omitted_chars: int


def build_runtime_read_tool_output_tool_spec() -> ToolSchemaSpec:
    """Build compact provider-independent schema for ``runtime.read_tool_output``."""
    return ToolSchemaSpec(
        tool_id=RUNTIME_READ_TOOL_OUTPUT_ACTION,
        tool_version="1.0.0",
        display_name="Read Stored Tool Output Chunk",
        description=(
            "Read a character range of a previously stored large or compacted tool output "
            "from this task using its output_ref."
        ),
        sensitivity_tier="RUNTIME_CONTROL",
        input_schema={
            "type": "object",
            "required": ["output_ref"],
            "additionalProperties": False,
            "properties": {
                "output_ref": {
                    "type": "string",
                    "description": "The output_ref UUID from a previewed or compacted tool result.",
                },
                "offset": {
                    "type": "integer",
                    "description": "Zero-based character offset to start reading (default 0).",
                },
                "limit": {
                    "type": "integer",
                    "description": (
                        f"Maximum characters to return (default {DEFAULT_TOOL_OUTPUT_CHUNK_LIMIT}, "
                        f"max {MAX_TOOL_OUTPUT_CHUNK_LIMIT})."
                    ),
                },
            },
        },
        include_target_resource=False,
    )


def serialize_tool_output_canonical(raw_output: Any) -> str:
    """Canonically serialize a tool output deterministically so offsets are stable across calls."""
    if isinstance(raw_output, str):
        return raw_output
    return json.dumps(raw_output, ensure_ascii=False, separators=(",", ":"), sort_keys=True, default=str)


def _extract_compact_summary(raw_output: Any) -> dict[str, Any]:
    if not isinstance(raw_output, Mapping):
        return {}
    summary: dict[str, Any] = {}
    for key in _PRESERVED_METADATA_KEYS:
        val = raw_output.get(key)
        if val is not None and not isinstance(val, (dict, list)):
            summary[key] = val
    win = raw_output.get("window")
    if isinstance(win, Mapping):
        w_compact = {
            k: win[k]
            for k in ("hwnd", "pid", "title", "process_name")
            if k in win and win[k] is not None
        }
        if w_compact:
            summary["window"] = w_compact
    for list_key in ("controls", "windows", "notes", "items", "results"):
        raw_list = raw_output.get(list_key)
        if isinstance(raw_list, list):
            summary[f"{list_key}_total"] = len(raw_list)
            # Preserve first few compact entries so common UIA/window workflows can proceed immediately.
            sample: list[Any] = []
            for item in raw_list[:5]:
                if isinstance(item, Mapping):
                    slim = {
                        k: item[k]
                        for k in ("ref_id", "control_type", "name", "automation_id", "hwnd", "title", "process_name", "note_id")
                        if k in item and item[k] is not None and str(item[k]) != ""
                    }
                    if slim:
                        sample.append(slim)
            if sample:
                summary[f"{list_key}_sample"] = sample
    return summary


def format_tool_output_for_model(
    raw_output: Any,
    *,
    receipt_id: UUID | str,
    tool_id: str,
    inline_max_chars: int = DEFAULT_TOOL_OUTPUT_INLINE_MAX_CHARS,
    preview_chars: int = DEFAULT_TOOL_OUTPUT_PREVIEW_CHARS,
) -> FormattedToolOutput:
    """Return inline JSON for small outputs, or a compact preview + ``output_ref`` for large ones."""
    serialized = serialize_tool_output_canonical(raw_output)
    total_chars = len(serialized)
    ref_str = str(receipt_id)
    if total_chars <= max(256, int(inline_max_chars)):
        return FormattedToolOutput(
            content=serialized,
            is_preview=False,
            output_ref=ref_str,
            total_chars=total_chars,
            preview_chars=total_chars,
            omitted_chars=0,
        )

    bounded_preview = max(120, min(int(preview_chars), int(inline_max_chars) - 200))
    head_preview = serialized[:bounded_preview]
    envelope: dict[str, Any] = {
        "tool_output_truncated": True,
        "output_ref": ref_str,
        "tool_id": tool_id,
        "total_chars": total_chars,
        "preview_chars": len(head_preview),
        "omitted_chars": max(0, total_chars - len(head_preview)),
        "summary": _extract_compact_summary(raw_output),
        "preview": head_preview,
        "retrieval_hint": (
            f"Call {RUNTIME_READ_TOOL_OUTPUT_ACTION} with output_ref='{ref_str}', "
            f"offset={len(head_preview)}, limit={DEFAULT_TOOL_OUTPUT_CHUNK_LIMIT} to read more."
        ),
    }
    encoded = json.dumps(envelope, ensure_ascii=False, separators=(",", ":"), default=str)
    # Guarantee the preview envelope itself stays compact even if summary had rich samples.
    if len(encoded) > max(inline_max_chars, 1600):
        envelope.pop("summary", None)
        envelope["preview"] = serialized[: max(120, bounded_preview // 2)]
        envelope["preview_chars"] = len(envelope["preview"])
        envelope["omitted_chars"] = max(0, total_chars - envelope["preview_chars"])
        encoded = json.dumps(envelope, ensure_ascii=False, separators=(",", ":"), default=str)

    return FormattedToolOutput(
        content=encoded,
        is_preview=True,
        output_ref=ref_str,
        total_chars=total_chars,
        preview_chars=int(envelope["preview_chars"]),
        omitted_chars=int(envelope["omitted_chars"]),
    )


def read_tool_output_chunk(
    *,
    pools: DatabasePools,
    tenant_id: UUID,
    task_id: UUID,
    owner_user_id: UUID,
    output_ref: str,
    offset: int = 0,
    limit: int = DEFAULT_TOOL_OUTPUT_CHUNK_LIMIT,
) -> dict[str, Any]:
    """Read a strictly tenant-, task-, and owner-scoped slice of a stored receipt output.

    Never reveals whether an ``output_ref`` exists in another tenant, task, or user's scope.
    """
    cleaned_ref = str(output_ref or "").strip()
    try:
        receipt_uuid = UUID(cleaned_ref)
    except ValueError:
        return {
            "status": "INVALID_OUTPUT_REF",
            "found": False,
            "error": "output_ref must be a valid UUID string.",
        }

    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        return {
            "status": "INVALID_RANGE",
            "found": False,
            "error": "offset must be an integer >= 0.",
        }
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        return {
            "status": "INVALID_RANGE",
            "found": False,
            "error": "limit must be an integer >= 1.",
        }
    bounded_limit = min(int(limit), MAX_TOOL_OUTPUT_CHUNK_LIMIT)

    with pools.app_connection() as conn:
        row = conn.execute(
            """
            SELECT r.receipt_id, r.tool_id, r.status, r.sanitized_output
            FROM orbi_app.step_execution_receipts r
            JOIN orbi_app.tasks t ON t.task_id = r.task_id
            WHERE r.receipt_id = %s
              AND r.tenant_id = %s
              AND r.task_id = %s
              AND t.owner_user_id = %s
            """,
            (receipt_uuid, tenant_id, task_id, owner_user_id),
        ).fetchone()

    if row is None or row.get("sanitized_output") is None:
        return {
            "status": "TOOL_OUTPUT_NOT_FOUND",
            "found": False,
            "output_ref": str(receipt_uuid),
            "error": "No stored tool output found for this output_ref in the active task scope.",
        }

    serialized = serialize_tool_output_canonical(row["sanitized_output"])
    total_chars = len(serialized)
    if offset >= total_chars:
        chunk = ""
        next_offset = total_chars
        has_more = False
    else:
        end_idx = min(total_chars, offset + bounded_limit)
        chunk = serialized[offset:end_idx]
        next_offset = end_idx
        has_more = end_idx < total_chars

    return {
        "status": "OK",
        "found": True,
        "output_ref": str(row["receipt_id"]),
        "tool_id": str(row["tool_id"]),
        "offset": offset,
        "limit": bounded_limit,
        "total_chars": total_chars,
        "returned_chars": len(chunk),
        "has_more": has_more,
        "next_offset": next_offset,
        "content": chunk,
    }
