"""MOD-04: Token-budgeted, channel-independent conversational context assembly (Stage A).

Assembles recent completed turns from MOD-03's ``ConversationContextSnapshot`` into a bounded
recent working window for LLM reasoning while:
- packing strictly by token budget (never by fixed message count),
- preserving atomic turn boundaries and valid 1-to-1 assistant tool_call / tool_result pairings,
- compacting tool outputs into concise digests before persistence so massive raw blobs do not
  bloat future turns,
- handling oversized individual messages safely without dropping all context or exceeding budget,
- exposing a clean seam (``ConversationSummaryProviderPort`` / ``summary_text``) for deferred
  Stage B rolling summarization without implementing summaries yet.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol
from uuid import UUID

from langchain_core.messages import BaseMessage, trim_messages

from orbi.config import OrbiSettings
from orbi.logging_config import sanitize_log_text
from orbi.modules.mod03_tasks.conversations import (
    ConversationContextSnapshot,
    ConversationMessageInput,
    ConversationMessageRecord,
)
from orbi.modules.mod04_runtime.models import ModelMessage, ModelRole, ModelToolCall
from orbi.modules.mod04_runtime.prompts import PromptSection

_APPROX_CHARS_PER_TOKEN = 4
_MESSAGE_FRAMING_TOKENS = 6
_TRUNCATION_SUFFIX = " ... [truncated to fit context budget]"

_COMPACT_TOOL_PRIORITY_KEYS: tuple[str, ...] = (
    "status",
    "outcome",
    "error",
    "error_code",
    "saved",
    "confirmation_required",
    "note_id",
    "memory_unit_id",
    "superseded_memory_unit_id",
    "candidate_id",
    "interaction_id",
    "title",
    "count",
    "temporal_mode",
    "visibility_scope",
    "reason",
    "detail",
    "utc_iso",
    "local_iso",
    "timezone",
    "selected_label",
    "value",
    "verification",
    "degraded",
)


class ConversationSummaryProviderPort(Protocol):
    """Stage B extension seam for providing a rolling summary of older conversation turns."""

    def get_summary_section(
        self,
        snapshot: ConversationContextSnapshot,
        *,
        max_tokens: int,
    ) -> PromptSection | None:
        """Return an optional bounded ``PromptSection`` for older summarized turns."""
        ...


class StoredConversationSummaryProvider:
    """Stage B summary provider reading authoritative versioned summaries from ``ConversationContextSnapshot``."""

    def get_summary_section(
        self,
        snapshot: ConversationContextSnapshot,
        *,
        max_tokens: int,
    ) -> PromptSection | None:
        raw_summary = (snapshot.summary_text or "").strip()
        if not raw_summary or snapshot.summarized_through_seq <= 0 or max_tokens <= 0:
            return None
        header = (
            f"(Rolling summary v{max(1, int(snapshot.summary_version))}, "
            f"covering through turn {int(snapshot.summarized_through_turn_seq)} / "
            f"msg_seq {int(snapshot.summarized_through_seq)}; "
            "newer explicit user messages below always take precedence.)\n"
        )
        header_tokens = estimate_text_tokens(header)
        body_budget = max(32, int(max_tokens) - header_tokens)
        bounded_body, _ = _truncate_to_token_budget(raw_summary, body_budget)
        if not bounded_body.strip():
            return None
        return PromptSection(
            title="Conversation Summary",
            content=header + bounded_body.strip(),
        )


@dataclass(frozen=True)
class ConversationContextBudget:
    """Configurable token & compaction ceilings for Stage A / Stage B working context."""

    recent_budget_tokens: int = 2400
    max_single_message_tokens: int = 800
    max_tool_digest_chars: int = 800
    summary_budget_tokens: int = 0
    include_historical_tool_transcripts: bool = False

    def __post_init__(self) -> None:
        if self.recent_budget_tokens < 64 or self.recent_budget_tokens > 32000:
            raise ValueError("recent_budget_tokens must be between 64 and 32000")
        if self.max_single_message_tokens < 32 or self.max_single_message_tokens > 16000:
            raise ValueError("max_single_message_tokens must be between 32 and 16000")
        if self.max_tool_digest_chars < 120 or self.max_tool_digest_chars > 8000:
            raise ValueError("max_tool_digest_chars must be between 120 and 8000")
        if self.summary_budget_tokens < 0 or self.summary_budget_tokens > 8000:
            raise ValueError("summary_budget_tokens must be between 0 and 8000")

    @classmethod
    def from_settings(cls, settings: OrbiSettings) -> ConversationContextBudget:
        """Build ``ConversationContextBudget`` from typed ``OrbiSettings``."""
        return cls(
            recent_budget_tokens=settings.conversation_recent_budget_tokens,
            max_single_message_tokens=settings.conversation_max_single_message_tokens,
            max_tool_digest_chars=settings.conversation_tool_digest_max_chars,
            summary_budget_tokens=(
                settings.conversation_summary_max_tokens
                if settings.conversation_summary_enabled
                else 0
            ),
            include_historical_tool_transcripts=settings.conversation_include_historical_tool_transcripts,
        )


@dataclass(frozen=True)
class AssembledConversationContext:
    """Bounded prior conversational context ready to inject into MOD-04 reasoning."""

    conversation_id: UUID
    messages: tuple[ModelMessage, ...]
    summary_section: PromptSection | None
    included_turns: int
    omitted_turns: int
    included_messages: int
    total_tokens: int
    budget_tokens: int
    truncated_oversized: bool


def estimate_text_tokens(text: str) -> int:
    """Deterministic, provider-independent token estimator (~4 chars/token)."""
    stripped = str(text or "").strip()
    if not stripped:
        return 0
    return max(1, (len(stripped) + _APPROX_CHARS_PER_TOKEN - 1) // _APPROX_CHARS_PER_TOKEN)


def estimate_model_message_tokens(message: ModelMessage) -> int:
    """Estimate prompt token cost of one provider-independent ``ModelMessage``."""
    tokens = _MESSAGE_FRAMING_TOKENS + estimate_text_tokens(message.content)
    if message.tool_name:
        tokens += estimate_text_tokens(message.tool_name) + 2
    if message.tool_call_id:
        tokens += 3
    if message.tool_calls:
        serialized = json.dumps(
            [tc.to_dict() for tc in message.tool_calls],
            separators=(",", ":"),
            ensure_ascii=False,
            default=str,
        )
        tokens += estimate_text_tokens(serialized) + (4 * len(message.tool_calls))
    return tokens


def estimate_langchain_message_tokens(messages: BaseMessage | Sequence[BaseMessage]) -> int:
    """Deterministic token counter compatible with ``langchain_core.messages.trim_messages``."""
    if isinstance(messages, Sequence) and not isinstance(messages, (str, bytes)):
        return sum(estimate_langchain_message_tokens(item) for item in messages)
    message = messages
    raw_content = getattr(message, "content", "")
    if isinstance(raw_content, str):
        text = raw_content
    else:
        text = json.dumps(raw_content, separators=(",", ":"), ensure_ascii=False, default=str)
    tokens = _MESSAGE_FRAMING_TOKENS + estimate_text_tokens(text)
    tool_calls = getattr(message, "tool_calls", None)
    if tool_calls:
        serialized = json.dumps(tool_calls, separators=(",", ":"), ensure_ascii=False, default=str)
        tokens += estimate_text_tokens(serialized) + (4 * len(tool_calls))
    name = getattr(message, "name", None)
    if isinstance(name, str) and name:
        tokens += estimate_text_tokens(name) + 2
    return tokens


def trim_langchain_messages_to_budget(
    messages: Sequence[BaseMessage],
    *,
    max_tokens: int,
    include_system: bool = True,
) -> list[BaseMessage]:
    """Thin wrapper over native ``langchain_core.messages.trim_messages`` using Orbi's token counter."""
    return list(
        trim_messages(
            list(messages),
            max_tokens=max_tokens,
            token_counter=estimate_langchain_message_tokens,
            strategy="last",
            include_system=include_system,
            allow_partial=False,
        )
    )


def _truncate_chars(text: str, max_chars: int, *, suffix: str = _TRUNCATION_SUFFIX) -> tuple[str, bool]:
    cleaned = str(text or "")
    if len(cleaned) <= max_chars:
        return cleaned, False
    if max_chars <= len(suffix) + 8:
        return cleaned[: max(1, max_chars)], True
    keep = max_chars - len(suffix)
    return cleaned[:keep].rstrip() + suffix, True


def _truncate_to_token_budget(text: str, max_tokens: int) -> tuple[str, bool]:
    if max_tokens <= 0:
        return "", bool(text)
    if estimate_text_tokens(text) <= max_tokens:
        return text, False
    max_chars = max(16, max_tokens * _APPROX_CHARS_PER_TOKEN)
    return _truncate_chars(text, max_chars)


def _compact_list_preview(items: Sequence[Any], *, max_items: int = 3) -> list[Any]:
    preview: list[Any] = []
    for item in items[:max_items]:
        if isinstance(item, Mapping):
            compact_item: dict[str, Any] = {}
            for key in ("note_id", "memory_unit_id", "title", "summary", "content", "status"):
                val = item.get(key)
                if val is not None and str(val).strip():
                    safe_val = sanitize_log_text(str(val).strip(), max_string_len=256)
                    short_val, _ = _truncate_chars(safe_val, 120, suffix="...")
                    compact_item[key] = short_val
            if compact_item:
                preview.append(compact_item)
        elif item is not None:
            safe_val = sanitize_log_text(str(item).strip(), max_string_len=256)
            short_val, _ = _truncate_chars(safe_val, 120, suffix="...")
            preview.append(short_val)
    return preview


def compact_tool_observation_for_history(
    raw_content: str,
    *,
    tool_name: str | None = None,
    max_chars: int = 800,
) -> str:
    """Compact and redact a completed tool output into a bounded digest for conversation history."""
    text = str(raw_content or "")
    if len(text) <= max_chars:
        return sanitize_log_text(text, max_string_len=max(max_chars, 1024))

    # Attempt structured JSON compaction BEFORE truncating raw text so large valid JSON outputs
    # preserve key outcomes, counts, IDs, and titles while redacting all extracted strings.
    parsed: Any = None
    try:
        parsed = json.loads(text)
    except (ValueError, TypeError):
        parsed = None

    if isinstance(parsed, Mapping):
        digest: dict[str, Any] = {}
        if tool_name:
            digest["tool_id"] = tool_name
        for key in _COMPACT_TOOL_PRIORITY_KEYS:
            if key in parsed and parsed[key] is not None:
                val = parsed[key]
                if isinstance(val, str):
                    safe_val = sanitize_log_text(val, max_string_len=256)
                    short_val, _ = _truncate_chars(safe_val, 180, suffix="...")
                    digest[key] = short_val
                elif isinstance(val, Mapping):
                    sub = {
                        str(k): (
                            sanitize_log_text(v, max_string_len=180)
                            if isinstance(v, str)
                            else v
                        )
                        for k, v in val.items()
                        if k in ("status", "policy", "mismatch_reason", "verification_id")
                        and v is not None
                    }
                    if sub:
                        digest[key] = sub
                else:
                    digest[key] = val
        for list_key in ("notes", "memories", "items", "results"):
            raw_list = parsed.get(list_key)
            if isinstance(raw_list, list) and raw_list:
                digest[f"{list_key}_preview"] = _compact_list_preview(raw_list, max_items=3)
                if len(raw_list) > 3:
                    digest[f"{list_key}_omitted"] = len(raw_list) - 3
        digest["digest_truncated"] = True

        serialized = json.dumps(digest, separators=(",", ":"), ensure_ascii=False, default=str)
        if len(serialized) <= max_chars:
            return sanitize_log_text(serialized, max_string_len=max_chars)

        # Tighten preview if still above max_chars.
        for list_key in ("notes_preview", "memories_preview", "items_preview", "results_preview"):
            digest.pop(list_key, None)
        serialized = json.dumps(digest, separators=(",", ":"), ensure_ascii=False, default=str)
        if len(serialized) <= max_chars:
            return sanitize_log_text(serialized, max_string_len=max_chars)

    redacted = sanitize_log_text(text, max_string_len=max(max_chars * 2, 1024))
    fallback_summary, _ = _truncate_chars(redacted, max(32, max_chars - 64), suffix="...")
    envelope = {
        "tool_id": tool_name or "unknown",
        "digest": fallback_summary,
        "digest_truncated": True,
    }
    encoded = json.dumps(envelope, separators=(",", ":"), ensure_ascii=False, default=str)
    if len(encoded) <= max_chars:
        return encoded
    clipped, _ = _truncate_chars(redacted, max_chars, suffix="...[truncated]")
    return clipped


def sanitize_tool_pairings(messages: Sequence[ModelMessage]) -> tuple[ModelMessage, ...]:
    """Enforce strict 1-to-1 ``ASSISTANT(tool_calls)`` <-> ``TOOL`` pairing and drop orphans.

    Providers such as Cohere v2 and Gemini reject conversation histories with orphaned tool
    results or assistant tool calls lacking matching tool responses.
    """
    result: list[ModelMessage] = []
    idx = 0
    total = len(messages)
    while idx < total:
        msg = messages[idx]
        if msg.role == ModelRole.SYSTEM:
            idx += 1
            continue
        if msg.role == ModelRole.TOOL:
            # Orphaned TOOL message with no preceding ASSISTANT(tool_calls): drop cleanly.
            idx += 1
            continue
        if msg.role == ModelRole.ASSISTANT and msg.tool_calls:
            declared_ids = [tc.call_id for tc in msg.tool_calls if tc.call_id]
            collected: dict[str, ModelMessage] = {}
            lookahead = idx + 1
            while lookahead < total and messages[lookahead].role == ModelRole.TOOL:
                tmsg = messages[lookahead]
                if tmsg.tool_call_id and tmsg.tool_call_id in declared_ids:
                    collected[tmsg.tool_call_id] = tmsg
                lookahead += 1

            if declared_ids and all(cid in collected for cid in declared_ids):
                result.append(msg)
                for cid in declared_ids:
                    result.append(collected[cid])
            elif msg.content.strip():
                # Incomplete pairing: preserve assistant text without broken tool_calls.
                result.append(ModelMessage(role=ModelRole.ASSISTANT, content=msg.content))
            idx = lookahead
            continue

        result.append(msg)
        idx += 1
    return tuple(result)


def compact_completed_turn_messages(
    turn_messages: Sequence[ModelMessage],
    *,
    budget: ConversationContextBudget | None = None,
) -> tuple[ConversationMessageInput, ...]:
    """Sanitize, compact, and validate one completed task's messages for MOD-03 persistence."""
    effective_budget = budget or ConversationContextBudget()
    # Keep persisted text generous (2x single-message packing cap) while preventing DB bloat.
    max_persisted_text_chars = max(1024, effective_budget.max_single_message_tokens * _APPROX_CHARS_PER_TOKEN * 2)

    cleaned: list[ModelMessage] = []
    for msg in turn_messages:
        if msg.role == ModelRole.SYSTEM:
            continue
        if msg.role == ModelRole.TOOL:
            compact_content = compact_tool_observation_for_history(
                msg.content,
                tool_name=msg.tool_name,
                max_chars=effective_budget.max_tool_digest_chars,
            )
            cleaned.append(
                ModelMessage(
                    role=ModelRole.TOOL,
                    content=compact_content,
                    tool_call_id=msg.tool_call_id,
                    tool_name=msg.tool_name,
                    provenance=msg.provenance,
                )
            )
        elif msg.role == ModelRole.ASSISTANT:
            safe_text = sanitize_log_text(msg.content, max_string_len=max_persisted_text_chars)
            safe_text, _ = _truncate_chars(safe_text, max_persisted_text_chars)
            compact_calls: list[ModelToolCall] = []
            for tc in msg.tool_calls:
                # Redact any secret-like strings in stored tool call arguments.
                safe_args: dict[str, Any] = {}
                for k, v in tc.arguments.items():
                    if isinstance(v, str):
                        sv = sanitize_log_text(v, max_string_len=512)
                        sv, _ = _truncate_chars(sv, 512, suffix="...")
                        safe_args[str(k)] = sv
                    else:
                        safe_args[str(k)] = v
                compact_calls.append(
                    ModelToolCall(
                        call_id=tc.call_id,
                        tool_id=tc.tool_id,
                        arguments=safe_args,
                        target_resource=tc.target_resource,
                    )
                )
            cleaned.append(
                ModelMessage(
                    role=ModelRole.ASSISTANT,
                    content=safe_text,
                    tool_calls=tuple(compact_calls),
                    provenance=msg.provenance,
                )
            )
        elif msg.role == ModelRole.USER:
            safe_text = sanitize_log_text(msg.content, max_string_len=max_persisted_text_chars)
            safe_text, _ = _truncate_chars(safe_text, max_persisted_text_chars)
            cleaned.append(
                ModelMessage(
                    role=ModelRole.USER,
                    content=safe_text,
                    provenance=msg.provenance,
                )
            )

    paired = sanitize_tool_pairings(cleaned)
    inputs: list[ConversationMessageInput] = []
    for msg in paired:
        inputs.append(
            ConversationMessageInput(
                role=msg.role.value,
                content=msg.content,
                tool_calls=tuple(tc.to_dict() for tc in msg.tool_calls),
                tool_call_id=msg.tool_call_id,
                tool_name=msg.tool_name,
                provenance=msg.provenance,
                estimated_tokens=estimate_model_message_tokens(msg),
            )
        )
    return tuple(inputs)


def _record_to_model_message(record: ConversationMessageRecord) -> ModelMessage:
    return ModelMessage(
        role=ModelRole(record.role),
        content=record.content,
        tool_calls=tuple(ModelToolCall.from_dict(tc) for tc in record.tool_calls),
        tool_call_id=record.tool_call_id,
        tool_name=record.tool_name,
        provenance=record.provenance,
    )


def _strip_historical_tool_transcripts(
    turn_messages: Sequence[ModelMessage],
) -> tuple[ModelMessage, ...]:
    """Strip raw historical ``ASSISTANT(tool_calls)`` + ``TOOL`` transcripts from a prior turn.

    Retains conversational continuity (``USER`` and final ``ASSISTANT`` replies) without
    re-injecting bulky tool-call/result transcripts from unrelated completed turns.
    """
    has_plain_assistant = any(
        m.role == ModelRole.ASSISTANT and not m.tool_calls and m.content.strip()
        for m in turn_messages
    )
    filtered: list[ModelMessage] = []
    for msg in turn_messages:
        if msg.role == ModelRole.TOOL:
            continue
        if msg.role == ModelRole.ASSISTANT and msg.tool_calls:
            if not has_plain_assistant and msg.content.strip():
                filtered.append(
                    ModelMessage(
                        role=ModelRole.ASSISTANT,
                        content=msg.content,
                        provenance=msg.provenance,
                    )
                )
            continue
        filtered.append(msg)
    return tuple(filtered)


def _group_turns_chronological(
    records: Sequence[ConversationMessageRecord],
    *,
    include_historical_tool_transcripts: bool = False,
) -> list[tuple[int, tuple[ModelMessage, ...]]]:
    """Group chronologically ordered message records by ``turn_seq`` and validate tool pairings."""
    grouped: list[tuple[int, list[ModelMessage]]] = []
    for rec in records:
        m = _record_to_model_message(rec)
        if not grouped or grouped[-1][0] != rec.turn_seq:
            grouped.append((rec.turn_seq, [m]))
        else:
            grouped[-1][1].append(m)

    validated: list[tuple[int, tuple[ModelMessage, ...]]] = []
    for turn_seq, raw_msgs in grouped:
        paired = sanitize_tool_pairings(raw_msgs)
        if not include_historical_tool_transcripts:
            paired = _strip_historical_tool_transcripts(paired)
        if paired:
            validated.append((turn_seq, paired))
    return validated


def _fit_oversized_single_turn(
    turn_messages: Sequence[ModelMessage],
    *,
    budget_tokens: int,
    max_single_message_tokens: int,
) -> tuple[tuple[ModelMessage, ...], bool]:
    """Safely shrink an oversized most-recent turn so it fits within ``budget_tokens``.

    Preserves valid tool pairings (never leaving orphaned tool messages) and falls back to
    keeping the turn's USER + final ASSISTANT messages truncated proportionally to fit budget.
    """
    # 1. Try keeping only USER + final ASSISTANT (dropping intermediate tool calls/results).
    first_user = next((m for m in turn_messages if m.role == ModelRole.USER), None)
    last_assistant = next(
        (m for m in reversed(turn_messages) if m.role == ModelRole.ASSISTANT and m.content.strip()),
        None,
    )
    core: list[ModelMessage] = []
    if first_user is not None:
        core.append(ModelMessage(role=ModelRole.USER, content=first_user.content, provenance=first_user.provenance))
    if last_assistant is not None:
        core.append(
            ModelMessage(
                role=ModelRole.ASSISTANT,
                content=last_assistant.content,
                provenance=last_assistant.provenance,
            )
        )
    if not core:
        return (), False

    if sum(estimate_model_message_tokens(m) for m in core) <= budget_tokens:
        return tuple(core), True

    # 2. Truncate oversized USER / ASSISTANT text proportionally to fit strictly within budget_tokens.
    usable_budget = max(16, budget_tokens - (_MESSAGE_FRAMING_TOKENS * len(core)))
    per_msg_cap = min(max_single_message_tokens, max(8, usable_budget // len(core)))
    shrunk: list[ModelMessage] = []
    for msg in core:
        clipped, _ = _truncate_to_token_budget(msg.content, per_msg_cap)
        shrunk.append(ModelMessage(role=msg.role, content=clipped, provenance=msg.provenance))
    return tuple(shrunk), True


class ConversationContextAssembler:
    """Packs recent logical conversation turns strictly by token budget for MOD-04 reasoning."""

    def __init__(
        self,
        budget: ConversationContextBudget | None = None,
        *,
        summary_provider: ConversationSummaryProviderPort | None = None,
    ) -> None:
        self._budget = budget or ConversationContextBudget()
        self._summary_provider = summary_provider

    @property
    def budget(self) -> ConversationContextBudget:
        """Return configured ``ConversationContextBudget``."""
        return self._budget

    def assemble(
        self,
        snapshot: ConversationContextSnapshot,
        *,
        budget_override: ConversationContextBudget | None = None,
    ) -> AssembledConversationContext:
        """Pack recent completed turns backward from newest to oldest within token budget."""
        effective_budget = budget_override or self._budget

        # Stage B rolling summary: use injected provider or StoredConversationSummaryProvider
        # when summary_budget_tokens > 0 and snapshot carries a valid rolling summary.
        summary_section: PromptSection | None = None
        summary_tokens = 0
        effective_provider = self._summary_provider or (
            StoredConversationSummaryProvider()
            if effective_budget.summary_budget_tokens > 0 and snapshot.summary_text
            else None
        )
        if effective_provider is not None and effective_budget.summary_budget_tokens > 0:
            summary_section = effective_provider.get_summary_section(
                snapshot,
                max_tokens=effective_budget.summary_budget_tokens,
            )
            if summary_section is not None:
                summary_tokens = estimate_text_tokens(summary_section.content) + _MESSAGE_FRAMING_TOKENS

        recent_cap = max(32, effective_budget.recent_budget_tokens - summary_tokens)
        # Defense-in-depth boundary guarantee: never duplicate messages already covered by the
        # active rolling summary even if a caller passes overlapping snapshot messages.
        unsummarized_records = (
            tuple(m for m in snapshot.messages if m.msg_seq > snapshot.summarized_through_seq)
            if summary_section is not None and snapshot.summarized_through_seq > 0
            else snapshot.messages
        )
        turns = _group_turns_chronological(
            unsummarized_records,
            include_historical_tool_transcripts=effective_budget.include_historical_tool_transcripts,
        )
        if not turns:
            return AssembledConversationContext(
                conversation_id=snapshot.conversation.conversation_id,
                messages=(),
                summary_section=summary_section,
                included_turns=0,
                omitted_turns=0,
                included_messages=0,
                total_tokens=summary_tokens,
                budget_tokens=effective_budget.recent_budget_tokens,
                truncated_oversized=False,
            )

        selected_turns_rev: list[tuple[ModelMessage, ...]] = []
        used_tokens = 0
        omitted_turns = 0
        truncated_oversized = False

        for idx, (_turn_seq, raw_turn_msgs) in enumerate(reversed(turns)):
            # Enforce per-message safety ceiling on any individual oversized message in a turn.
            bounded_msgs: list[ModelMessage] = []
            turn_was_clipped = False
            for m in raw_turn_msgs:
                if (
                    m.role in (ModelRole.USER, ModelRole.ASSISTANT)
                    and not m.tool_calls
                    and estimate_model_message_tokens(m) > effective_budget.max_single_message_tokens
                ):
                    text_cap = max(16, effective_budget.max_single_message_tokens - _MESSAGE_FRAMING_TOKENS)
                    clipped, did_clip = _truncate_to_token_budget(m.content, text_cap)
                    bounded_msgs.append(
                        ModelMessage(role=m.role, content=clipped, provenance=m.provenance)
                    )
                    turn_was_clipped = turn_was_clipped or did_clip
                else:
                    bounded_msgs.append(m)

            turn_tuple = tuple(bounded_msgs)
            turn_tokens = sum(estimate_model_message_tokens(m) for m in turn_tuple)

            if used_tokens + turn_tokens <= recent_cap:
                selected_turns_rev.append(turn_tuple)
                used_tokens += turn_tokens
                truncated_oversized = truncated_oversized or turn_was_clipped
            elif idx == 0:
                # Even the single most recent turn exceeds recent_cap: safely shrink it to fit.
                fitted, did_shrink = _fit_oversized_single_turn(
                    turn_tuple,
                    budget_tokens=recent_cap,
                    max_single_message_tokens=effective_budget.max_single_message_tokens,
                )
                if fitted:
                    selected_turns_rev.append(fitted)
                    used_tokens += sum(estimate_model_message_tokens(m) for m in fitted)
                    truncated_oversized = truncated_oversized or did_shrink
            else:
                omitted_turns = len(turns) - idx
                break

        packed_messages: list[ModelMessage] = []
        for turn_msgs in reversed(selected_turns_rev):
            packed_messages.extend(turn_msgs)

        # Final invariant guard: guarantee valid tool pairings across assembled output.
        final_messages = sanitize_tool_pairings(packed_messages)
        final_tokens = summary_tokens + sum(
            estimate_model_message_tokens(m) for m in final_messages
        )

        return AssembledConversationContext(
            conversation_id=snapshot.conversation.conversation_id,
            messages=final_messages,
            summary_section=summary_section,
            included_turns=len(selected_turns_rev),
            omitted_turns=omitted_turns,
            included_messages=len(final_messages),
            total_tokens=final_tokens,
            budget_tokens=effective_budget.recent_budget_tokens,
            truncated_oversized=truncated_oversized,
        )
