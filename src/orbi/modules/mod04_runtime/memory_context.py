"""MOD-04: Bounded, provenance-preserving MemoryContextAssembler for `memory.search` tool outputs.

Enforces strict in-code caps on result count, per-item text length, and total character/approx-token
budget before retrieved memory context enters model message history, while preserving provenance,
trust tier, visibility scope, and bitemporal metadata and distinguishing OK / EMPTY / DEGRADED /
AUTHZ_UNAVAILABLE / AUTHZ_DENIED states.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any
from uuid import UUID

from orbi.config import OrbiSettings

_APPROX_CHARS_PER_TOKEN = 4
_DISALLOWED_ITEM_STATUSES: frozenset[str] = frozenset(
    {
        "PENDING_CLARIFICATION",
        "NEEDS_CLARIFICATION",
        "QUARANTINED",
        "REJECTED_DISCARDED",
        "EXPIRED",
        "REQUESTED",
        "PENDING_PROPAGATION",
        "DELETED",
        "FAILED_RECONCILIATION",
    }
)


class MemoryContextStatus(StrEnum):
    """Explicit model-facing status for memory retrieval tool observations."""

    OK = "OK"
    EMPTY = "EMPTY"
    DEGRADED = "DEGRADED"
    AUTHZ_UNAVAILABLE = "AUTHZ_UNAVAILABLE"
    AUTHZ_DENIED = "AUTHZ_DENIED"


@dataclass(frozen=True)
class MemoryContextBudget:
    """Hard in-code ceilings enforced when assembling memory context for the LLM."""

    max_results: int = 5
    max_total_chars: int = 3000
    max_approx_tokens: int = 750
    max_item_chars: int = 600

    def __post_init__(self) -> None:
        if self.max_results < 1 or self.max_results > 25:
            raise ValueError("max_results must be between 1 and 25")
        if self.max_total_chars < 256 or self.max_total_chars > 32000:
            raise ValueError("max_total_chars must be between 256 and 32000")
        if self.max_approx_tokens < 64 or self.max_approx_tokens > 8000:
            raise ValueError("max_approx_tokens must be between 64 and 8000")
        if self.max_item_chars < 80 or self.max_item_chars > 4000:
            raise ValueError("max_item_chars must be between 80 and 4000")

    @property
    def effective_max_chars(self) -> int:
        """Return the stricter of ``max_total_chars`` and ``max_approx_tokens * 4``."""
        return min(self.max_total_chars, self.max_approx_tokens * _APPROX_CHARS_PER_TOKEN)

    @property
    def effective_max_item_chars(self) -> int:
        """Return per-item character ceiling clamped cleanly below total budget."""
        return min(self.max_item_chars, max(80, self.effective_max_chars - 160))

    @classmethod
    def from_settings(cls, settings: OrbiSettings) -> MemoryContextBudget:
        """Build ``MemoryContextBudget`` from typed ``OrbiSettings``."""
        return cls(
            max_results=settings.memory_context_max_results,
            max_total_chars=settings.memory_context_max_chars,
            max_approx_tokens=settings.memory_context_max_approx_tokens,
            max_item_chars=settings.memory_context_max_item_chars,
        )


@dataclass(frozen=True)
class AssembledMemoryContext:
    """Bounded, deterministic memory-context payload ready for a ``ModelRole.TOOL`` message."""

    status: MemoryContextStatus
    serialized_text: str
    payload: dict[str, Any]
    included_count: int
    omitted_count: int
    dropped_unsafe_count: int
    truncated: bool
    degraded: bool
    degraded_branches: tuple[str, ...]
    char_count: int
    approx_tokens: int


def _truncate_text(text: str, max_len: int) -> tuple[str, bool]:
    cleaned = text.strip()
    if len(cleaned) <= max_len:
        return cleaned, False
    if max_len <= 3:
        return cleaned[:max_len], True
    return cleaned[: max_len - 3].rstrip() + "...", True


def _serialize_compact(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False)


def _is_valid_uuid_str(value: Any) -> bool:
    if not isinstance(value, str) or not value.strip():
        return False
    try:
        UUID(value.strip())
    except ValueError:
        return False
    return True


def _is_safe_memory_item(item: Any) -> bool:
    """Defense-in-depth filter blocking malformed, tombstoned, quarantined, or ambiguous items."""
    if not isinstance(item, Mapping):
        return False
    if not _is_valid_uuid_str(item.get("memory_unit_id")):
        return False
    if item.get("deleted_at") is not None:
        return False
    deletion_state = item.get("deletion_state")
    if deletion_state is not None and str(deletion_state).upper() != "ACTIVE":
        return False
    item_status = item.get("status")
    if item_status is not None and str(item_status).upper() in _DISALLOWED_ITEM_STATUSES:
        return False
    resolution_origin = item.get("resolution_origin")
    if resolution_origin is not None and str(resolution_origin).upper() in _DISALLOWED_ITEM_STATUSES:
        return False
    if bool(item.get("quarantined")) or bool(item.get("is_ambiguous")):
        return False
    # Never inject an empty/scrubbed plaintext record whose content and summary are both null/empty.
    has_content = isinstance(item.get("content"), str) and bool(item["content"].strip())
    has_summary = isinstance(item.get("summary"), str) and bool(item["summary"].strip())
    if not (has_content or has_summary):
        return False
    return True


def _project_item(
    item: Mapping[str, Any],
    *,
    max_item_chars: int,
) -> tuple[dict[str, Any], bool]:
    """Project one verified memory item with full provenance/trust/visibility/temporal metadata."""
    truncated = False
    raw_summary = str(item.get("summary") or "").strip()
    raw_content = str(item.get("content") or "").strip()

    # Reserve up to 30% of per-item budget for summary when both summary and content exist.
    if raw_summary and raw_content:
        summary_cap = max(32, min(160, max_item_chars // 3))
        summary, s_trunc = _truncate_text(raw_summary, summary_cap)
        content_cap = max(40, max_item_chars - len(summary))
        content, c_trunc = _truncate_text(raw_content, content_cap)
        truncated = s_trunc or c_trunc
    elif raw_content:
        summary = ""
        content, truncated = _truncate_text(raw_content, max_item_chars)
    else:
        summary, truncated = _truncate_text(raw_summary, max_item_chars)
        content = ""

    raw_corr = item.get("corroborating_provenance")
    corroborating = (
        [str(p) for p in raw_corr if isinstance(p, str) and p.strip()][:5]
        if isinstance(raw_corr, list)
        else []
    )
    raw_branches = item.get("contributing_branches")
    branches = (
        [str(b) for b in raw_branches if isinstance(b, str) and b.strip()]
        if isinstance(raw_branches, list)
        else []
    )
    raw_subjects = item.get("subject_entity_ids")
    subjects = (
        [str(s) for s in raw_subjects if isinstance(s, str) and s.strip()][:8]
        if isinstance(raw_subjects, list)
        else []
    )

    projected: dict[str, Any] = {
        "memory_unit_id": str(item["memory_unit_id"]).strip(),
        "summary": summary or None,
        "content": content or None,
        "visibility_scope": str(item.get("visibility_scope") or "private_user"),
        "trust_tier": str(item.get("trust_tier") or "user_explicit"),
        "source_provenance": (
            str(item["source_provenance"]) if item.get("source_provenance") is not None else None
        ),
        "corroborating_provenance": corroborating,
        "valid_from": item.get("valid_from"),
        "valid_to": item.get("valid_to"),
        "recorded_from": item.get("recorded_from"),
        "recorded_to": item.get("recorded_to"),
    }
    if item.get("memory_category") is not None:
        projected["memory_category"] = str(item["memory_category"])
    if subjects:
        projected["subject_entity_ids"] = subjects
    if item.get("rank") is not None:
        projected["rank"] = int(item["rank"])
    if item.get("score") is not None:
        projected["score"] = round(float(item["score"]), 6)
    if branches:
        projected["contributing_branches"] = branches
    return projected, truncated


def _compact_graph_context(raw_graph: Any) -> dict[str, Any] | None:
    if not isinstance(raw_graph, Mapping):
        return None
    entities_out: list[dict[str, Any]] = []
    for ent in (raw_graph.get("entities") or ())[:8]:
        if not isinstance(ent, Mapping) or not ent.get("entity_id"):
            continue
        sources = [
            str(m)
            for m in (ent.get("source_memory_unit_ids") or ())
            if _is_valid_uuid_str(m)
        ]
        if not sources:
            continue
        entities_out.append(
            {
                "entity_id": str(ent["entity_id"]),
                "entity_type": str(ent.get("entity_type") or ""),
                "labels": [str(lbl) for lbl in (ent.get("labels") or ()) if str(lbl).strip()][:3],
                "source_memory_unit_ids": sources[:5],
            }
        )
    paths_out: list[dict[str, Any]] = []
    for path in (raw_graph.get("paths") or ())[:6]:
        if not isinstance(path, Mapping):
            continue
        sources = [
            str(m)
            for m in (path.get("source_memory_unit_ids") or ())
            if _is_valid_uuid_str(m)
        ]
        if not sources:
            continue
        paths_out.append(
            {
                "entity_ids": [str(e) for e in (path.get("entity_ids") or ())],
                "predicates": [str(p) for p in (path.get("predicates") or ())],
                "source_memory_unit_ids": sources[:5],
            }
        )
    if not entities_out and not paths_out:
        return None
    return {"entities": entities_out, "paths": paths_out}


class MemoryContextAssembler:
    """Formats MOD-08 ``memory.search`` outputs into strictly bounded model-facing context."""

    def __init__(self, budget: MemoryContextBudget | None = None) -> None:
        self._budget = budget or MemoryContextBudget()

    @property
    def budget(self) -> MemoryContextBudget:
        return self._budget

    def assemble_authz_error(
        self,
        *,
        error_code: str,
        detail: str,
        retry_exhausted: bool = False,
    ) -> AssembledMemoryContext:
        """Build an explicit structured authorization-failure observation (never EMPTY)."""
        clean_code = str(error_code or "MEMORY_AUTHZ_UNAVAILABLE").strip()
        is_denied = clean_code == "MEMORY_AUTHZ_DENIED" or "DENIED" in clean_code.upper()
        status = (
            MemoryContextStatus.AUTHZ_DENIED
            if is_denied
            else MemoryContextStatus.AUTHZ_UNAVAILABLE
        )
        notice = (
            "Memory search was denied by authorization policy; do not assume no memories exist."
            if is_denied
            else (
                "Memory authorization is temporarily unavailable (fail-closed); "
                "do not assume no memories exist."
            )
        )
        max_chars = self._budget.effective_max_chars
        detail_cap = max(40, min(240, max_chars - 200))
        short_detail, detail_trunc = _truncate_text(str(detail or ""), detail_cap)
        payload: dict[str, Any] = {
            "status": status.value,
            "error_code": clean_code,
            "memories_checked": False,
            "retry_exhausted": bool(retry_exhausted),
            "notice": notice,
            "detail": short_detail,
        }
        serialized = _serialize_compact(payload)
        if len(serialized) > max_chars:
            payload["detail"] = ""
            serialized = _serialize_compact(payload)
            detail_trunc = True
        return AssembledMemoryContext(
            status=status,
            serialized_text=serialized,
            payload=payload,
            included_count=0,
            omitted_count=0,
            dropped_unsafe_count=0,
            truncated=detail_trunc,
            degraded=False,
            degraded_branches=(),
            char_count=len(serialized),
            approx_tokens=math.ceil(len(serialized) / _APPROX_CHARS_PER_TOKEN),
        )

    def assemble_from_search_output(
        self,
        raw_output: Mapping[str, Any],
    ) -> AssembledMemoryContext:
        """Validate, bound, and format a ``memory.search`` output dict from MOD-08."""
        # 1. Fail-closed defense: never convert failed_closed=True into EMPTY.
        if bool(raw_output.get("failed_closed")):
            reason = str(raw_output.get("reason") or "MEMORY_AUTHZ_UNAVAILABLE")
            code = (
                "MEMORY_AUTHZ_DENIED"
                if ("DENIED" in reason.upper() or "MemoryAuthorizationError" in reason)
                else "MEMORY_AUTHZ_UNAVAILABLE"
            )
            return self.assemble_authz_error(error_code=code, detail=reason)

        # 2. Defense-in-depth validation of every returned item (strict memory_unit_id dedup).
        raw_memories = raw_output.get("memories")
        raw_list = list(raw_memories) if isinstance(raw_memories, list) else []
        valid_items: list[Mapping[str, Any]] = []
        seen_ids: set[str] = set()
        dropped_unsafe = 0
        for entry in raw_list:
            if not _is_safe_memory_item(entry):
                dropped_unsafe += 1
                continue
            mid = str(entry["memory_unit_id"]).strip()
            if mid in seen_ids:
                continue
            seen_ids.add(mid)
            valid_items.append(entry)

        degraded = bool(raw_output.get("degraded", False))
        degraded_branches = tuple(
            str(b).strip()
            for b in (raw_output.get("degraded_branches") or ())
            if isinstance(b, str) and b.strip()
        )
        activated_branches = [
            str(b).strip()
            for b in (raw_output.get("activated_branches") or ())
            if isinstance(b, str) and b.strip()
        ]
        temporal_mode = str(raw_output.get("temporal_mode") or "CURRENT")

        if degraded:
            status = MemoryContextStatus.DEGRADED
        elif not valid_items:
            status = MemoryContextStatus.EMPTY
        else:
            status = MemoryContextStatus.OK

        if status == MemoryContextStatus.DEGRADED:
            notice = (
                f"Partial retrieval degradation ({','.join(degraded_branches) or 'branch_degraded'}); "
                "results reflect surviving authorized branches only."
            )
        elif status == MemoryContextStatus.EMPTY:
            notice = "No matching authorized memories found."
        else:
            notice = "Authorized memories retrieved."

        effective_max_chars = self._budget.effective_max_chars
        item_char_cap = self._budget.effective_max_item_chars

        # 3. Enforce max_results and hard total character / approx-token budget.
        candidate_slice = valid_items[: self._budget.max_results]
        omitted_by_count = max(0, len(valid_items) - len(candidate_slice))

        included: list[dict[str, Any]] = []
        any_truncated = omitted_by_count > 0
        omitted_by_budget = 0

        def _make_payload(
            mems: list[dict[str, Any]],
            *,
            omitted: int,
            is_trunc: bool,
            graph_ctx: dict[str, Any] | None = None,
        ) -> dict[str, Any]:
            body: dict[str, Any] = {
                "status": status.value,
                "temporal_mode": temporal_mode,
                "degraded": degraded,
                "degraded_branches": list(degraded_branches),
                "activated_branches": activated_branches,
                "returned_count": len(mems),
                "omitted_count": omitted,
                "truncated": is_trunc,
                "notice": notice,
                "memories": mems,
            }
            if graph_ctx is not None:
                body["graph_context"] = graph_ctx
            return body

        for idx, raw_item in enumerate(candidate_slice):
            projected, item_trunc = _project_item(raw_item, max_item_chars=item_char_cap)
            remaining_after = (len(candidate_slice) - idx - 1) + omitted_by_count
            trial = _make_payload(
                [*included, projected],
                omitted=remaining_after,
                is_trunc=any_truncated or item_trunc or (remaining_after > 0),
            )
            if len(_serialize_compact(trial)) <= effective_max_chars:
                included.append(projected)
                any_truncated = any_truncated or item_trunc
                continue

            # If this is the first item and text is simply long, shrink its text once to fit.
            if not included:
                shrunk, _ = _project_item(raw_item, max_item_chars=80)
                trial_shrunk = _make_payload(
                    [shrunk],
                    omitted=remaining_after,
                    is_trunc=True,
                )
                if len(_serialize_compact(trial_shrunk)) <= effective_max_chars:
                    included.append(shrunk)
                    any_truncated = True
                    continue

            omitted_by_budget += len(candidate_slice) - idx
            any_truncated = True
            break

        total_omitted = omitted_by_count + omitted_by_budget

        # 4. Attach bounded graph_context only if it fits strictly inside effective_max_chars.
        graph_ctx = _compact_graph_context(raw_output.get("graph_context"))
        final_graph: dict[str, Any] | None = None
        if graph_ctx is not None:
            trial_graph = _make_payload(
                included,
                omitted=total_omitted,
                is_trunc=any_truncated,
                graph_ctx=graph_ctx,
            )
            if len(_serialize_compact(trial_graph)) <= effective_max_chars:
                final_graph = graph_ctx
            else:
                any_truncated = True

        final_payload = _make_payload(
            included,
            omitted=total_omitted,
            is_trunc=any_truncated,
            graph_ctx=final_graph,
        )
        serialized = _serialize_compact(final_payload)

        # Final defensive guarantee: pop trailing items or optional fields if still over ceiling.
        while len(serialized) > effective_max_chars and included:
            included.pop()
            total_omitted += 1
            any_truncated = True
            final_payload = _make_payload(
                included,
                omitted=total_omitted,
                is_trunc=True,
                graph_ctx=None,
            )
            serialized = _serialize_compact(final_payload)
        if len(serialized) > effective_max_chars and final_payload.get("activated_branches"):
            final_payload["activated_branches"] = []
            final_payload["truncated"] = True
            any_truncated = True
            serialized = _serialize_compact(final_payload)

        return AssembledMemoryContext(
            status=status,
            serialized_text=serialized,
            payload=final_payload,
            included_count=len(included),
            omitted_count=total_omitted,
            dropped_unsafe_count=dropped_unsafe,
            truncated=any_truncated,
            degraded=degraded,
            degraded_branches=degraded_branches,
            char_count=len(serialized),
            approx_tokens=math.ceil(len(serialized) / _APPROX_CHARS_PER_TOKEN),
        )
