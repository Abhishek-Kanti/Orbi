"""MOD-04: Domain models for provider-independent ModelAdapter, budgets, and LangGraph runtime."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any
from uuid import UUID

from orbi.modules.mod03_tasks import TaskStatus, VerificationStatus
from orbi.modules.mod07_tool_registry import ToolDefinition


class ModelRole(StrEnum):
    """Normalized conversation roles exchanged with ModelAdapterPort."""

    SYSTEM = "system"
    USER = "user"
    ASSISTANT = "assistant"
    TOOL = "tool"


@dataclass(frozen=True)
class ModelToolCall:
    """Normalized tool invocation intent emitted by a ModelAdapter implementation."""

    call_id: str
    tool_id: str
    arguments: dict[str, Any] = field(default_factory=dict)
    target_resource: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize to JSON-safe dictionary for LangGraph state checkpointing."""
        return {
            "call_id": self.call_id,
            "tool_id": self.tool_id,
            "arguments": dict(self.arguments),
            "target_resource": self.target_resource,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ModelToolCall:
        """Deserialize from checkpointed dictionary."""
        return cls(
            call_id=str(data["call_id"]),
            tool_id=str(data["tool_id"]),
            arguments=dict(data.get("arguments") or {}),
            target_resource=data.get("target_resource"),
        )


@dataclass(frozen=True)
class ModelMessage:
    """Provider-independent conversation/observation message."""

    role: ModelRole
    content: str
    tool_calls: tuple[ModelToolCall, ...] = ()
    tool_call_id: str | None = None
    tool_name: str | None = None
    provenance: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize to JSON-safe dictionary for LangGraph state checkpointing."""
        return {
            "role": self.role.value,
            "content": self.content,
            "tool_calls": [tc.to_dict() for tc in self.tool_calls],
            "tool_call_id": self.tool_call_id,
            "tool_name": self.tool_name,
            "provenance": self.provenance,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ModelMessage:
        """Deserialize from checkpointed dictionary."""
        return cls(
            role=ModelRole(str(data["role"])),
            content=str(data.get("content", "")),
            tool_calls=tuple(
                ModelToolCall.from_dict(item) for item in (data.get("tool_calls") or ())
            ),
            tool_call_id=data.get("tool_call_id"),
            tool_name=data.get("tool_name"),
            provenance=data.get("provenance"),
        )


@dataclass(frozen=True)
class ToolSchemaSpec:
    """Authorized tool contract exposed to a ModelAdapter after MOD-09 Stage-1 filtering."""

    tool_id: str
    tool_version: str
    display_name: str
    description: str
    sensitivity_tier: str
    input_schema: dict[str, Any]
    default_target_resource: str = "default"
    include_target_resource: bool = True

    @classmethod
    def from_tool_definition(
        cls,
        tool: ToolDefinition,
        *,
        default_target_resource: str = "default",
    ) -> ToolSchemaSpec:
        """Construct from a MOD-07 ``ToolDefinition`` without copying mutable schemas."""
        return cls(
            tool_id=tool.tool_id,
            tool_version=tool.tool_version,
            display_name=tool.display_name,
            description=tool.description,
            sensitivity_tier=tool.sensitivity_tier.value,
            input_schema=dict(tool.input_schema),
            default_target_resource=default_target_resource,
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize to plain dictionary."""
        return {
            "tool_id": self.tool_id,
            "tool_version": self.tool_version,
            "display_name": self.display_name,
            "description": self.description,
            "sensitivity_tier": self.sensitivity_tier,
            "input_schema": dict(self.input_schema),
            "default_target_resource": self.default_target_resource,
        }


@dataclass(frozen=True)
class TokenUsage:
    """Token counts and configured USD spend reported for a single model call."""

    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    estimated_cost_usd: float = 0.0
    cached_input_tokens: int | None = None
    reasoning_tokens: int | None = None


@dataclass(frozen=True)
class CostModel:
    """Configured per-1k token inference pricing (defaults to 0.0 for free/stub tiers)."""

    input_cost_per_1k_usd: float = 0.0
    output_cost_per_1k_usd: float = 0.0

    def estimate(self, prompt_tokens: int, completion_tokens: int) -> float:
        """Calculate estimated USD spend from prompt and completion token counts."""
        prompt = max(0, int(prompt_tokens))
        completion = max(0, int(completion_tokens))
        return round(
            (prompt / 1000.0) * self.input_cost_per_1k_usd
            + (completion / 1000.0) * self.output_cost_per_1k_usd,
            8,
        )


@dataclass(frozen=True)
class ModelGenerateRequest:
    """Provider-independent generation request passed to ``ModelAdapterPort``."""

    messages: tuple[ModelMessage, ...]
    authorized_tools: tuple[ToolSchemaSpec, ...] = ()
    remaining_tokens: int | None = None
    remaining_spend_usd: float | None = None
    temperature: float = 0.0
    model_profile: str = "default"
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ModelGenerateResponse:
    """Provider-independent response returned by ``ModelAdapterPort``."""

    content: str
    tool_calls: tuple[ModelToolCall, ...] = ()
    usage: TokenUsage = field(default_factory=TokenUsage)
    provider: str = "stub"
    model_name: str = "stub-deterministic-v1"
    finish_reason: str = "stop"
    clarification_request: dict[str, Any] | None = None


DEFAULT_MAX_VERIFICATION_PROBES_PER_TASK = 6
HARD_MAX_VERIFICATION_PROBES_PER_TASK = 6


@dataclass(frozen=True)
class TaskBudget:
    """Hard per-task execution guardrails enforced across LangGraph turns."""

    max_steps: int = 8
    max_tokens: int = 28000
    max_tokens_per_call: int | None = None
    max_execution_seconds: float = 120.0
    max_spend_usd: float = 0.0
    max_safe_tool_retries: int = 2
    max_verification_probes_per_task: int = DEFAULT_MAX_VERIFICATION_PROBES_PER_TASK

    def __post_init__(self) -> None:
        if self.max_steps < 1:
            raise ValueError("max_steps must be >= 1")
        if self.max_tokens < 1:
            raise ValueError("max_tokens must be >= 1")
        if self.max_tokens_per_call is not None and self.max_tokens_per_call < 1:
            raise ValueError("max_tokens_per_call must be >= 1 when set")
        if self.max_execution_seconds <= 0:
            raise ValueError("max_execution_seconds must be > 0")
        if self.max_spend_usd < 0:
            raise ValueError("max_spend_usd must be >= 0")
        if self.max_safe_tool_retries < 0:
            raise ValueError("max_safe_tool_retries must be >= 0")
        if (
            self.max_verification_probes_per_task < 0
            or self.max_verification_probes_per_task > HARD_MAX_VERIFICATION_PROBES_PER_TASK
        ):
            raise ValueError(
                "max_verification_probes_per_task must be between 0 and "
                f"{HARD_MAX_VERIFICATION_PROBES_PER_TASK}"
            )

    def to_dict(self) -> dict[str, Any]:
        """Serialize budget constraints into JSON-safe checkpoint dictionary."""
        return {
            "max_steps": int(self.max_steps),
            "max_tokens": int(self.max_tokens),
            "max_tokens_per_call": (
                int(self.max_tokens_per_call) if self.max_tokens_per_call is not None else None
            ),
            "max_execution_seconds": float(self.max_execution_seconds),
            "max_spend_usd": float(self.max_spend_usd),
            "max_safe_tool_retries": int(self.max_safe_tool_retries),
            "max_verification_probes_per_task": int(self.max_verification_probes_per_task),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> TaskBudget:
        """Deserialize budget constraints from checkpoint state."""
        raw_per_call = data.get("max_tokens_per_call")
        return cls(
            max_steps=int(data["max_steps"]),
            max_tokens=int(data["max_tokens"]),
            max_tokens_per_call=int(raw_per_call) if raw_per_call is not None else None,
            max_execution_seconds=float(data["max_execution_seconds"]),
            max_spend_usd=float(data["max_spend_usd"]),
            max_safe_tool_retries=int(data.get("max_safe_tool_retries", 2)),
            max_verification_probes_per_task=int(
                data.get(
                    "max_verification_probes_per_task",
                    DEFAULT_MAX_VERIFICATION_PROBES_PER_TASK,
                )
            ),
        )


@dataclass(frozen=True)
class BudgetUsage:
    """Observed step, token, spend, and timing consumption for a task run."""

    steps_used: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    estimated_spend_usd: float = 0.0
    elapsed_seconds: float = 0.0
    cached_input_tokens: int | None = None
    reasoning_tokens: int | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize usage counters into JSON-safe dictionary."""
        out: dict[str, Any] = {
            "steps_used": int(self.steps_used),
            "llm_calls": int(self.steps_used),
            "prompt_tokens": int(self.prompt_tokens),
            "completion_tokens": int(self.completion_tokens),
            "total_tokens": int(self.total_tokens),
            "estimated_spend_usd": float(self.estimated_spend_usd),
            "elapsed_seconds": float(self.elapsed_seconds),
        }
        if self.cached_input_tokens is not None:
            out["cached_input_tokens"] = int(self.cached_input_tokens)
        if self.reasoning_tokens is not None:
            out["reasoning_tokens"] = int(self.reasoning_tokens)
        return out


@dataclass(frozen=True)
class TurnOutcome:
    """Normalized bounded-turn execution outcome synchronized with MOD-03."""

    task_id: UUID
    execution_id: UUID
    worker_id: str
    claim_epoch: int
    status: TaskStatus
    final_answer: str | None = None
    checkpoint_id: str | None = None
    interaction_id: UUID | None = None
    approval_id: UUID | None = None
    resumed_from_checkpoint: bool = False
    usage: BudgetUsage = field(default_factory=BudgetUsage)
    error_code: str | None = None
    error_message: str | None = None
    verification_status: VerificationStatus | None = None
    verification_summary: dict[str, Any] | None = None
    trace_id: UUID | None = None
    correlation_id: UUID | None = None
