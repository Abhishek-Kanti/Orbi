"""MOD-04: Bounded tool-output previewing and tenant-scoped chunked retrieval.

Large tool outputs are never silently lost or dumped raw into LLM context:
- Complete sanitized outputs remain durably stored in PostgreSQL
  ``orbi_app.step_execution_receipts.sanitized_output`` (authoritative MOD-08 ledger).
- Outputs exceeding ``inline_max_chars`` are presented to the model as a compact structured
  preview containing a stable ``output_ref`` (the ``receipt_id``) and explicit retrieval hints.
- The model can retrieve omitted content on demand in bounded character ranges, by dotted
  ``field_path``, or by bounded case-insensitive ``query`` search via the read-only
  ``runtime.read_tool_output`` control action, strictly enforced against
  ``(tenant_id, task_id, owner_user_id)`` ownership boundaries and preserving the
  originating ``output_provenance`` (fail-closed to ``untrusted_external``).
"""

from __future__ import annotations

import json
import re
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
MAX_FIELD_PATH_CHARS = 256
MAX_FIELD_PATH_SEGMENTS = 16
MAX_QUERY_CHARS = 256
MAX_QUERY_MATCHES = 8
_QUERY_SNIPPET_RADIUS = 100

_VALID_PROVENANCES: frozenset[str] = frozenset({"internal_trusted", "untrusted_external"})
_PATH_TOKEN_RE = re.compile(r"([^\.\[\]]+)|\[(\d+)\]")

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
            "Read a character range, specific JSON field_path, or bounded substring query match "
            "from a previously stored large or compacted tool output in this task using output_ref."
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
                "field_path": {
                    "type": "string",
                    "description": (
                        "Optional dot/index path into the stored JSON output "
                        "(e.g. 'window.title', 'controls[0].name', 'body')."
                    ),
                },
                "query": {
                    "type": "string",
                    "description": (
                        "Optional case-insensitive substring to locate bounded match snippets "
                        "within the stored output (or selected field_path)."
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


def _resolve_json_field_path(root: Any, field_path: str) -> tuple[bool, Any, str | None]:
    """Safely navigate a bounded dot/bracket path into a stored JSON value."""
    cleaned = str(field_path or "").strip()
    if not cleaned:
        return False, None, "field_path must be a non-empty string."
    if len(cleaned) > MAX_FIELD_PATH_CHARS:
        return False, None, f"field_path exceeds maximum length of {MAX_FIELD_PATH_CHARS} chars."

    tokens: list[str | int] = []
    pos = 0
    for match in _PATH_TOKEN_RE.finditer(cleaned):
        # Verify skipped characters are strictly '.' separators.
        gap = cleaned[pos : match.start()]
        if gap and any(ch != "." for ch in gap):
            return False, None, f"Invalid field_path syntax near {gap!r}."
        key_tok, idx_tok = match.group(1), match.group(2)
        if idx_tok is not None:
            tokens.append(int(idx_tok))
        elif key_tok is not None:
            tokens.append(key_tok)
        pos = match.end()
    trailing = cleaned[pos:]
    if trailing and any(ch != "." for ch in trailing):
        return False, None, f"Invalid field_path syntax near {trailing!r}."
    if not tokens:
        return False, None, "field_path contained no valid path segments."
    if len(tokens) > MAX_FIELD_PATH_SEGMENTS:
        return False, None, f"field_path exceeds maximum depth of {MAX_FIELD_PATH_SEGMENTS} segments."

    current: Any = root
    for seg in tokens:
        if isinstance(seg, int):
            if isinstance(current, list) and 0 <= seg < len(current):
                current = current[seg]
            else:
                return False, None, f"Index [{seg}] not found along field_path {cleaned!r}."
        else:
            if isinstance(current, Mapping) and seg in current:
                current = current[seg]
            elif isinstance(current, list) and seg.isdigit():
                idx = int(seg)
                if 0 <= idx < len(current):
                    current = current[idx]
                else:
                    return False, None, f"Index {idx} out of range along field_path {cleaned!r}."
            else:
                return False, None, f"Field {seg!r} not found along field_path {cleaned!r}."
    return True, current, None


def _search_serialized_output(
    serialized: str,
    *,
    query: str,
    offset: int,
    bounded_limit: int,
) -> tuple[list[dict[str, Any]], int, bool, int]:
    """Return bounded case-insensitive match windows starting at ``offset``."""
    haystack = serialized.lower()
    needle = query.lower()
    total_len = len(serialized)
    matches: list[dict[str, Any]] = []
    consumed_chars = 0
    cursor = min(offset, total_len)
    has_more = False
    next_offset = total_len

    while cursor < total_len:
        found_idx = haystack.find(needle, cursor)
        if found_idx == -1:
            break
        win_start = max(0, found_idx - _QUERY_SNIPPET_RADIUS)
        win_end = min(total_len, found_idx + len(needle) + _QUERY_SNIPPET_RADIUS)
        snippet = serialized[win_start:win_end]
        if len(matches) >= MAX_QUERY_MATCHES or (
            matches and consumed_chars + len(snippet) > bounded_limit
        ):
            has_more = True
            next_offset = found_idx
            break
        if consumed_chars + len(snippet) > bounded_limit:
            snippet = snippet[: max(1, bounded_limit - consumed_chars)]
        matches.append(
            {
                "offset": found_idx,
                "window_start": win_start,
                "window_end": win_start + len(snippet),
                "snippet": snippet,
            }
        )
        consumed_chars += len(snippet)
        cursor = found_idx + max(1, len(needle))
        next_offset = cursor

    if not has_more and cursor < total_len:
        if haystack.find(needle, cursor) != -1:
            has_more = True
            next_offset = haystack.find(needle, cursor)
        else:
            next_offset = total_len

    return matches, consumed_chars, has_more, next_offset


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
            f"offset={len(head_preview)}, limit={DEFAULT_TOOL_OUTPUT_CHUNK_LIMIT} "
            "(or pass field_path / query) to inspect omitted content."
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
    field_path: str | None = None,
    query: str | None = None,
) -> dict[str, Any]:
    """Read a strictly tenant-, task-, and owner-scoped slice of a stored receipt output.

    Preserves the originating ``output_provenance`` (fail-closed to ``untrusted_external``
    when missing on legacy receipts) so retrieved chunks retain prompt-injection fencing.
    Never reveals whether an ``output_ref`` exists in another tenant, task, or user's scope.
    """
    cleaned_ref = str(output_ref or "").strip()
    try:
        receipt_uuid = UUID(cleaned_ref)
    except ValueError:
        return {
            "status": "INVALID_OUTPUT_REF",
            "found": False,
            "provenance": "internal_trusted",
            "error": "output_ref must be a valid UUID string.",
        }

    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        return {
            "status": "INVALID_RANGE",
            "found": False,
            "provenance": "internal_trusted",
            "error": "offset must be an integer >= 0.",
        }
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        return {
            "status": "INVALID_RANGE",
            "found": False,
            "provenance": "internal_trusted",
            "error": "limit must be an integer >= 1.",
        }
    if field_path is not None and not isinstance(field_path, str):
        return {
            "status": "INVALID_FIELD_PATH",
            "found": False,
            "provenance": "internal_trusted",
            "error": "field_path must be a string when provided.",
        }
    if query is not None:
        if not isinstance(query, str) or not query.strip():
            return {
                "status": "INVALID_QUERY",
                "found": False,
                "provenance": "internal_trusted",
                "error": "query must be a non-empty string when provided.",
            }
        if len(query.strip()) > MAX_QUERY_CHARS:
            return {
                "status": "INVALID_QUERY",
                "found": False,
                "provenance": "internal_trusted",
                "error": f"query exceeds maximum length of {MAX_QUERY_CHARS} characters.",
            }

    bounded_limit = min(int(limit), MAX_TOOL_OUTPUT_CHUNK_LIMIT)

    with pools.app_connection() as conn:
        row = conn.execute(
            """
            SELECT
                r.receipt_id,
                r.tool_id,
                r.status,
                r.sanitized_output,
                r.output_provenance,
                r.output_pruned_at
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
            "provenance": "internal_trusted",
            "error": "No stored tool output found for this output_ref in the active task scope.",
        }

    sanitized_payload = row["sanitized_output"]
    if row.get("output_pruned_at") is not None or (
        isinstance(sanitized_payload, Mapping) and sanitized_payload.get("_pruned") is True
    ):
        return {
            "status": "TOOL_OUTPUT_PRUNED",
            "found": False,
            "pruned": True,
            "output_ref": str(row["receipt_id"]),
            "tool_id": str(row["tool_id"]),
            "provenance": "internal_trusted",
            "error": "Stored tool output payload was pruned after retention expiry.",
        }

    raw_provenance = row.get("output_provenance")
    # Fail-closed: if legacy receipt lacks output_provenance, treat retrieved content as untrusted_external.
    provenance = (
        str(raw_provenance)
        if isinstance(raw_provenance, str) and raw_provenance in _VALID_PROVENANCES
        else "untrusted_external"
    )

    target_payload: Any = sanitized_payload
    resolved_field_path: str | None = None
    if field_path is not None:
        cleaned_path = field_path.strip()
        ok, resolved_val, path_err = _resolve_json_field_path(sanitized_payload, cleaned_path)
        if not ok:
            return {
                "status": "FIELD_PATH_NOT_FOUND",
                "found": False,
                "output_ref": str(row["receipt_id"]),
                "tool_id": str(row["tool_id"]),
                "field_path": cleaned_path,
                "provenance": "internal_trusted",
                "error": path_err or "field_path not found in stored tool output.",
            }
        target_payload = resolved_val
        resolved_field_path = cleaned_path

    serialized = serialize_tool_output_canonical(target_payload)
    total_chars = len(serialized)

    if query is not None:
        cleaned_query = query.strip()
        matches, returned_chars, has_more, next_offset = _search_serialized_output(
            serialized,
            query=cleaned_query,
            offset=offset,
            bounded_limit=bounded_limit,
        )
        res_query: dict[str, Any] = {
            "status": "OK",
            "found": True,
            "output_ref": str(row["receipt_id"]),
            "tool_id": str(row["tool_id"]),
            "provenance": provenance,
            "query": cleaned_query,
            "offset": offset,
            "limit": bounded_limit,
            "total_chars": total_chars,
            "match_count": len(matches),
            "returned_chars": returned_chars,
            "has_more": has_more,
            "next_offset": next_offset,
            "matches": matches,
        }
        if resolved_field_path is not None:
            res_query["field_path"] = resolved_field_path
        return res_query

    if offset >= total_chars:
        chunk = ""
        next_offset = total_chars
        has_more = False
    else:
        end_idx = min(total_chars, offset + bounded_limit)
        chunk = serialized[offset:end_idx]
        next_offset = end_idx
        has_more = end_idx < total_chars

    result: dict[str, Any] = {
        "status": "OK",
        "found": True,
        "output_ref": str(row["receipt_id"]),
        "tool_id": str(row["tool_id"]),
        "provenance": provenance,
        "offset": offset,
        "limit": bounded_limit,
        "total_chars": total_chars,
        "returned_chars": len(chunk),
        "has_more": has_more,
        "next_offset": next_offset,
        "content": chunk,
    }
    if resolved_field_path is not None:
        result["field_path"] = resolved_field_path
    return result
