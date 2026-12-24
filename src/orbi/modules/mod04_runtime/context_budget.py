"""MOD-04: Token-aware in-task context budgeting, composition metrics, and safe compaction.

Operates on provider-independent ``ModelMessage`` sequences immediately before each model
call inside ``_reason_node`` without breaking tool-call protocol pairings or dropping active
task state:
1. Measures estimated input tokens broken down by category (system prompt, tool schemas,
   prior conversation history, active task user goal, active tool calls, active tool outputs).
2. Preserves the stable system prompt + sorted tool schema prefix for provider prefix caching.
3. Applies progressive, protocol-valid compaction whenever estimated input exceeds the active
   call's input budget OR older completed tool results exceed working-set thresholds:
   - Pass 1: Compact older completed ``TOOL`` outputs (keeping the most recent tool round
     intact in full, and keeping ``output_ref`` so details remain retrievable on demand).
   - Pass 2: Trim oldest prior-conversation messages at atomic turn/pair boundaries (never
     dropping the current task's user goal).
   - Pass 3: Fold oldest completed active-task tool rounds into a single concise
     ``[Active Task Progress]`` ledger note (recording executed tools, key handles, and
     outcomes so completed actions are not repeated) while keeping the user goal and the
     latest tool-call/result pair intact.
4. Enforces strict 1-to-1 ``ASSISTANT(tool_calls)`` <-> ``TOOL`` protocol validity via
   ``sanitize_tool_pairings``.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from orbi.modules.mod04_runtime.conversation_context import (
    compact_tool_observation_for_history,
    estimate_model_message_tokens,
    estimate_text_tokens,
    sanitize_tool_pairings,
)
from orbi.modules.mod04_runtime.models import ModelMessage, ModelRole
from orbi.modules.mod04_runtime.tool_outputs import RUNTIME_READ_TOOL_OUTPUT_ACTION

DEFAULT_OLDER_TOOL_RESULTS_SOFT_CAP_TOKENS = 900
_COMPACTED_OLDER_TOOL_MAX_CHARS = 360
_ACTIVE_PROGRESS_LEDGER_PREFIX = "[Active Task Progress —"


def _is_progress_ledger_message(msg: ModelMessage) -> bool:
    return msg.role == ModelRole.USER and msg.content.startswith(_ACTIVE_PROGRESS_LEDGER_PREFIX)


_ACTIVE_STATE_KEYS: tuple[str, ...] = (
    "tool_id",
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
    "hwnd",
    "snapshot_id",
    "ref_id",
    "target_ref",
    "control_type",
    "count",
    "value_length",
    "read_back_length",
    "output_ref",
    "error",
    "error_code",
    "approved",
    "decision",
    "url",
    "title",
    "note_id",
    "memory_unit_id",
    "saved",
)


@dataclass(frozen=True)
class ContextComposition:
    """Structured token composition of a single outbound model request (metadata only)."""

    system_prompt_tokens: int
    tool_schema_tokens: int
    conversation_history_tokens: int
    active_user_tokens: int
    active_assistant_tokens: int
    active_tool_result_tokens: int
    total_input_tokens: int
    system_section_tokens: dict[str, int] | None = None

    def to_log_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "estimated_system_prompt_tokens": self.system_prompt_tokens,
            "estimated_tool_schema_tokens": self.tool_schema_tokens,
            "estimated_conversation_context_tokens": self.conversation_history_tokens,
            "estimated_active_user_tokens": self.active_user_tokens,
            "estimated_active_assistant_tokens": self.active_assistant_tokens,
            "estimated_tool_result_tokens": self.active_tool_result_tokens,
            "estimated_total_input_tokens": self.total_input_tokens,
        }
        if self.system_section_tokens:
            out["estimated_system_section_tokens"] = dict(self.system_section_tokens)
        return out


_SYSTEM_SECTION_HEADER_MAP: dict[str, str] = {
    "[1. System Role]": "system_core",
    "[2. Memory Guidance]": "guidance",
    "[Conversation Context Guidance]": "guidance",
    "[Interactive Choice Guidance]": "guidance",
    "[Desktop Automation Guidance]": "guidance",
    "[Filesystem Inspection Guidance]": "guidance",
    "[Process Management Guidance]": "guidance",
    "[Screen Capture Guidance]": "guidance",
    "[Available Tool Families]": "tool_directory",
    "[User Preferences & Profile (Persistent Memory)]": "startup_preferences",
    "[Relevant Persistent Memories]": "task_memories",
    "[Conversation Summary]": "conversation_summary",
    "[Task Working State]": "working_state",
}


def measure_system_prompt_sections(system_text: str) -> dict[str, int]:
    """Break down estimated tokens across canonical system prompt sections (metadata only)."""
    if not system_text or not system_text.strip():
        return {}
    buckets: dict[str, int] = {}
    current_bucket = "system_core"
    current_lines: list[str] = []

    def _flush() -> None:
        if not current_lines:
            return
        tok = estimate_text_tokens("\n".join(current_lines))
        buckets[current_bucket] = buckets.get(current_bucket, 0) + tok
        current_lines.clear()

    for line in system_text.splitlines():
        stripped = line.strip()
        if stripped in _SYSTEM_SECTION_HEADER_MAP:
            _flush()
            current_bucket = _SYSTEM_SECTION_HEADER_MAP[stripped]
        current_lines.append(line)
    _flush()
    return buckets


def estimate_input_tokens_with_safety_margin(estimated_tokens: int) -> int:
    """Apply a conservative BPE-tokenizer safety margin (~12% + 64) for pre-flight budget gates."""
    base = max(0, int(estimated_tokens))
    if base == 0:
        return 0
    return int(base * 1.12) + 64


@dataclass(frozen=True)
class BudgetedContextResult:
    """Result of token-aware in-task context assembly and optional compaction."""

    messages: tuple[ModelMessage, ...]
    turn_history_start_index: int
    before_composition: ContextComposition
    after_composition: ContextComposition
    remaining_task_budget_tokens: int
    effective_input_budget_tokens: int
    compacted: bool
    compaction_passes: tuple[str, ...]
    compacted_tool_messages: int
    dropped_history_messages: int
    folded_tool_rounds: int
    tokens_saved: int

    def to_log_dict(self) -> dict[str, Any]:
        return {
            **self.after_composition.to_log_dict(),
            "estimated_input_tokens_before_compaction": self.before_composition.total_input_tokens,
            "remaining_task_budget_tokens": self.remaining_task_budget_tokens,
            "effective_input_budget_tokens": self.effective_input_budget_tokens,
            "compacted": self.compacted,
            "compaction_passes": list(self.compaction_passes),
            "compacted_tool_messages": self.compacted_tool_messages,
            "dropped_history_messages": self.dropped_history_messages,
            "folded_tool_rounds": self.folded_tool_rounds,
            "tokens_saved": self.tokens_saved,
        }


def estimate_tool_declarations_tokens(tool_decls: Sequence[Mapping[str, Any]]) -> int:
    """Estimate serialized token cost of provider tool declarations."""
    if not tool_decls:
        return 0
    raw = json.dumps(list(tool_decls), separators=(",", ":"), sort_keys=True, default=str)
    return estimate_text_tokens(raw)


def measure_context_composition(
    messages: Sequence[ModelMessage],
    *,
    turn_history_start_index: int,
    tool_schema_tokens: int,
) -> ContextComposition:
    """Break down estimated prompt tokens cleanly by category."""
    sys_tok = 0
    conv_tok = 0
    user_tok = 0
    asst_tok = 0
    tool_tok = 0
    sys_sections: dict[str, int] = {}

    history_end = max(1, min(int(turn_history_start_index), len(messages)))
    for idx, msg in enumerate(messages):
        tok = estimate_model_message_tokens(msg)
        if msg.role == ModelRole.SYSTEM:
            sys_tok += tok
            for k, v in measure_system_prompt_sections(msg.content).items():
                sys_sections[k] = sys_sections.get(k, 0) + v
        elif idx < history_end:
            conv_tok += tok
        elif msg.role == ModelRole.USER:
            user_tok += tok
        elif msg.role == ModelRole.ASSISTANT:
            asst_tok += tok
        elif msg.role == ModelRole.TOOL:
            tool_tok += tok

    total = sys_tok + int(tool_schema_tokens) + conv_tok + user_tok + asst_tok + tool_tok
    return ContextComposition(
        system_prompt_tokens=sys_tok,
        tool_schema_tokens=int(tool_schema_tokens),
        conversation_history_tokens=conv_tok,
        active_user_tokens=user_tok,
        active_assistant_tokens=asst_tok,
        active_tool_result_tokens=tool_tok,
        total_input_tokens=total,
        system_section_tokens=sys_sections or None,
    )


def _compact_completed_tool_content(
    msg: ModelMessage,
    *,
    output_ref: str | None = None,
    max_chars: int = _COMPACTED_OLDER_TOOL_MAX_CHARS,
) -> str:
    """Compact an older completed ``TOOL`` message while retaining active handles & retrieval ref."""
    raw = msg.content or ""
    if len(raw) <= max_chars:
        return raw

    parsed: Any = None
    try:
        parsed = json.loads(raw)
    except (ValueError, TypeError):
        parsed = None

    if isinstance(parsed, Mapping):
        compact: dict[str, Any] = {}
        if msg.tool_name:
            compact["tool_id"] = msg.tool_name
        for key in _ACTIVE_STATE_KEYS:
            val = parsed.get(key)
            if val is not None and not isinstance(val, (dict, list)):
                compact[key] = val
        win = parsed.get("window")
        if isinstance(win, Mapping):
            compact["hwnd"] = win.get("hwnd")
            if win.get("process_name"):
                compact["process_name"] = win["process_name"]
        effective_ref = str(parsed.get("output_ref") or output_ref or "").strip() or None
        if effective_ref:
            compact["output_ref"] = effective_ref
            compact["retrieval_hint"] = f"Use {RUNTIME_READ_TOOL_OUTPUT_ACTION}(output_ref='{effective_ref}') if needed."
        compact["compacted_for_budget"] = True
        encoded = json.dumps(compact, ensure_ascii=False, separators=(",", ":"), default=str)
        if len(encoded) <= max_chars:
            return encoded

    fallback = compact_tool_observation_for_history(
        raw,
        tool_name=msg.tool_name,
        max_chars=max(160, max_chars - 60),
    )
    if output_ref:
        envelope = {
            "tool_id": msg.tool_name or "unknown",
            "output_ref": output_ref,
            "compacted_for_budget": True,
            "summary": fallback[: max(80, max_chars - 120)],
        }
        return json.dumps(envelope, ensure_ascii=False, separators=(",", ":"), default=str)
    return fallback


def _split_into_atomic_units(messages: Sequence[ModelMessage]) -> list[list[ModelMessage]]:
    """Group non-system messages into atomic protocol-valid units (single msg or ASSISTANT+TOOLs)."""
    units: list[list[ModelMessage]] = []
    idx = 0
    total = len(messages)
    while idx < total:
        msg = messages[idx]
        if msg.role == ModelRole.ASSISTANT and msg.tool_calls:
            unit = [msg]
            idx += 1
            while idx < total and messages[idx].role == ModelRole.TOOL:
                unit.append(messages[idx])
                idx += 1
            units.append(unit)
        else:
            units.append([msg])
            idx += 1
    return units


def _summarize_tool_round(unit: Sequence[ModelMessage], output_refs_by_call_id: Mapping[str, str]) -> str:
    """Create a 1-line factual progress entry for a folded completed tool round."""
    asst = unit[0]
    tool_by_id = {m.tool_call_id: m for m in unit[1:] if m.role == ModelRole.TOOL and m.tool_call_id}
    parts: list[str] = []
    for tc in asst.tool_calls:
        tmsg = tool_by_id.get(tc.call_id)
        status_bits: list[str] = []
        if tmsg is not None:
            try:
                parsed = json.loads(tmsg.content)
            except (ValueError, TypeError):
                parsed = None
            if isinstance(parsed, Mapping):
                for key in ("status", "updated", "verified", "launched", "hwnd", "snapshot_id", "error", "error_code", "count"):
                    if parsed.get(key) is not None:
                        status_bits.append(f"{key}={parsed[key]}")
                win = parsed.get("window")
                if isinstance(win, Mapping) and win.get("hwnd") is not None and not any(b.startswith("hwnd=") for b in status_bits):
                    status_bits.append(f"hwnd={win['hwnd']}")
                ref = parsed.get("output_ref") or output_refs_by_call_id.get(tc.call_id)
                if ref:
                    status_bits.append(f"output_ref={ref}")
        detail = ", ".join(status_bits[:5]) if status_bits else "completed"
        parts.append(f"{tc.tool_id}({detail})")
    return "; ".join(parts)


def prepare_budgeted_context(
    messages: Sequence[ModelMessage],
    *,
    turn_history_start_index: int,
    tool_schema_tokens: int,
    remaining_task_budget_tokens: int,
    max_tokens_per_call: int | None = None,
    completion_reserve_tokens: int = 400,
    older_tool_results_soft_cap_tokens: int = DEFAULT_OLDER_TOOL_RESULTS_SOFT_CAP_TOKENS,
    output_refs_by_call_id: Mapping[str, str] | None = None,
) -> BudgetedContextResult:
    """Assemble and progressively compact model context within the active token budget.

    Guarantees:
    - System message (index 0) is NEVER dropped or reordered (preserves prefix caching).
    - Current task's user goal is NEVER dropped.
    - Most recent tool-call/result pair in the active task is NEVER compacted or folded.
    - Output non-system message sequence always satisfies strict 1-to-1 tool pairing.
    """
    refs_map = dict(output_refs_by_call_id or {})
    msg_list = list(messages)
    history_start = max(1, min(int(turn_history_start_index), len(msg_list)))

    before = measure_context_composition(
        msg_list,
        turn_history_start_index=history_start,
        tool_schema_tokens=tool_schema_tokens,
    )

    cap_candidates = [max(0, int(remaining_task_budget_tokens))]
    if max_tokens_per_call is not None and max_tokens_per_call > 0:
        cap_candidates.append(int(max_tokens_per_call))
    call_cap = min(cap_candidates) if cap_candidates else 0
    reserve = min(int(completion_reserve_tokens), max(64, call_cap // 5)) if call_cap > 0 else 0
    effective_input_budget = max(0, call_cap - reserve)

    if not msg_list or msg_list[0].role != ModelRole.SYSTEM:
        return BudgetedContextResult(
            messages=tuple(msg_list),
            turn_history_start_index=history_start,
            before_composition=before,
            after_composition=before,
            remaining_task_budget_tokens=max(0, int(remaining_task_budget_tokens)),
            effective_input_budget_tokens=effective_input_budget,
            compacted=False,
            compaction_passes=(),
            compacted_tool_messages=0,
            dropped_history_messages=0,
            folded_tool_rounds=0,
            tokens_saved=0,
        )

    system_msg = msg_list[0]
    prior_history = list(msg_list[1:history_start])
    active_msgs = list(msg_list[history_start:])

    compaction_passes: list[str] = []
    compacted_tool_messages = 0
    dropped_history_messages = 0
    folded_tool_rounds = 0

    def _current_composition() -> ContextComposition:
        combined = [system_msg, *prior_history, *active_msgs]
        return measure_context_composition(
            combined,
            turn_history_start_index=1 + len(prior_history),
            tool_schema_tokens=tool_schema_tokens,
        )

    # Identify active tool-call rounds so we never compact the latest round.
    active_units = _split_into_atomic_units(active_msgs)
    tool_round_unit_indices = [
        idx
        for idx, unit in enumerate(active_units)
        if unit and unit[0].role == ModelRole.ASSISTANT and bool(unit[0].tool_calls)
    ]
    latest_tool_round_idx = tool_round_unit_indices[-1] if tool_round_unit_indices else None

    # Compute older (non-latest) tool result tokens in the active task.
    older_tool_tokens = 0
    for uidx in tool_round_unit_indices[:-1]:
        for m in active_units[uidx][1:]:
            if m.role == ModelRole.TOOL:
                older_tool_tokens += estimate_model_message_tokens(m)

    comp = _current_composition()
    over_budget = effective_input_budget > 0 and comp.total_input_tokens > effective_input_budget

    # Pass 1: Compact older (superseded) completed tool results in the active task whenever
    # over budget OR older tool results exceed the soft working-set cap.
    if (over_budget or older_tool_tokens > older_tool_results_soft_cap_tokens) and len(tool_round_unit_indices) >= 2:
        changed_p1 = False
        for uidx in tool_round_unit_indices[:-1]:
            new_unit: list[ModelMessage] = [active_units[uidx][0]]
            for m in active_units[uidx][1:]:
                if m.role == ModelRole.TOOL:
                    ref = refs_map.get(m.tool_call_id or "")
                    compacted_text = _compact_completed_tool_content(m, output_ref=ref)
                    if len(compacted_text) < len(m.content):
                        changed_p1 = True
                        compacted_tool_messages += 1
                        new_unit.append(
                            ModelMessage(
                                role=m.role,
                                content=compacted_text,
                                tool_calls=m.tool_calls,
                                tool_call_id=m.tool_call_id,
                                tool_name=m.tool_name,
                                provenance=m.provenance,
                            )
                        )
                    else:
                        new_unit.append(m)
                else:
                    new_unit.append(m)
            active_units[uidx] = new_unit
        if changed_p1:
            active_msgs = [m for unit in active_units for m in unit]
            compaction_passes.append("compact_older_tool_outputs")
            comp = _current_composition()
            over_budget = effective_input_budget > 0 and comp.total_input_tokens > effective_input_budget

    # Pass 2: Trim oldest prior-conversation units when over budget (keeping active task intact).
    if over_budget and prior_history:
        history_units = _split_into_atomic_units(prior_history)
        dropped_here = 0
        while history_units and comp.total_input_tokens > effective_input_budget:
            removed = history_units.pop(0)
            dropped_here += len(removed)
            prior_history = list(sanitize_tool_pairings([m for u in history_units for m in u]))
            comp = _current_composition()
        if dropped_here > 0:
            dropped_history_messages += dropped_here
            compaction_passes.append("trim_prior_conversation")
            over_budget = effective_input_budget > 0 and comp.total_input_tokens > effective_input_budget

    # Pass 3: Fold oldest completed active-task tool rounds into a concise progress ledger
    # (strictly preserving the current user goal and the latest tool-call/result pair).
    if over_budget and len(tool_round_unit_indices) >= 2:
        active_units = _split_into_atomic_units(active_msgs)
        round_indices = [
            idx
            for idx, unit in enumerate(active_units)
            if unit and unit[0].role == ModelRole.ASSISTANT and bool(unit[0].tool_calls)
        ]
        latest_round = round_indices[-1] if round_indices else None
        foldable = [idx for idx in round_indices if idx != latest_round]
        folded_summaries: list[str] = []
        removed_indices: set[int] = set()
        for uidx in foldable:
            if comp.total_input_tokens <= effective_input_budget:
                break
            folded_summaries.append(_summarize_tool_round(active_units[uidx], refs_map))
            removed_indices.add(uidx)
            folded_tool_rounds += 1
            remaining_units = [
                u
                for i, u in enumerate(active_units)
                if i not in removed_indices and not (len(u) == 1 and _is_progress_ledger_message(u[0]))
            ]
            # Anti-resummarization guard: preserve any prior ledger lines verbatim instead of
            # recursively summarizing an earlier progress ledger.
            prior_ledger_lines: list[str] = []
            for u in active_units:
                if len(u) == 1 and _is_progress_ledger_message(u[0]):
                    for line in u[0].content.splitlines()[1:]:
                        if line.strip():
                            prior_ledger_lines.append(line.strip())
            all_lines = [*prior_ledger_lines, *(f"- {line}" for line in folded_summaries)]
            ledger_msg = ModelMessage(
                role=ModelRole.USER,
                content=(
                    f"{_ACTIVE_PROGRESS_LEDGER_PREFIX} completed earlier steps already executed; do not repeat]\n"
                    + "\n".join(all_lines)
                ),
            )
            rebuilt = [m for u in remaining_units for m in u]
            # Insert ledger right after the active task's initial user prompt (index 0 of active_msgs).
            insert_at = 1 if rebuilt and rebuilt[0].role == ModelRole.USER else 0
            rebuilt.insert(insert_at, ledger_msg)
            active_msgs = list(sanitize_tool_pairings(rebuilt))
            comp = _current_composition()
        if folded_summaries:
            compaction_passes.append("fold_older_tool_rounds")

    # Final protocol guarantee: ensure non-system messages have strictly valid 1-to-1 tool pairs.
    sanitized_prior = list(sanitize_tool_pairings(prior_history))
    sanitized_active = list(sanitize_tool_pairings(active_msgs))
    final_messages = tuple([system_msg, *sanitized_prior, *sanitized_active])
    final_history_start = 1 + len(sanitized_prior)
    after = measure_context_composition(
        final_messages,
        turn_history_start_index=final_history_start,
        tool_schema_tokens=tool_schema_tokens,
    )
    tokens_saved = max(0, before.total_input_tokens - after.total_input_tokens)

    return BudgetedContextResult(
        messages=final_messages,
        turn_history_start_index=final_history_start,
        before_composition=before,
        after_composition=after,
        remaining_task_budget_tokens=max(0, int(remaining_task_budget_tokens)),
        effective_input_budget_tokens=effective_input_budget,
        compacted=bool(compaction_passes),
        compaction_passes=tuple(compaction_passes),
        compacted_tool_messages=compacted_tool_messages,
        dropped_history_messages=dropped_history_messages,
        folded_tool_rounds=folded_tool_rounds,
        tokens_saved=tokens_saved,
    )
