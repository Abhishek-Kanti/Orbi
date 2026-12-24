"""MOD-04: Bounded LangGraph StateGraph for agent reasoning, discovery, HITL, and MOD-08 execution."""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta, timezone
from typing import Any, TypedDict
from uuid import UUID

from langchain_core.runnables import RunnableConfig
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event, sanitize_log_text
from orbi.modules.mod03_tasks import (
    TERMINAL_TASK_STATUSES,
    ApprovalSpec,
    InteractionType,
    PresentationKind,
    StaleWorkerClaimError,
    TaskManager,
    TaskStatePort,
    TaskStatus,
    VerificationScope,
    VerificationStatus,
    WaitingReason,
)
from orbi.modules.mod04_runtime.checkpointer import OrbiPostgresCheckpointer
from orbi.modules.mod04_runtime.context_budget import (
    estimate_input_tokens_with_safety_margin,
    estimate_tool_declarations_tokens,
    prepare_budgeted_context,
)
from orbi.modules.mod04_runtime.context_manager import (
    CompletedStepProjection,
    ContextManager,
    TaskWorkingState,
    extract_handles_and_summary,
)
from orbi.modules.mod04_runtime.memory_context import (
    MemoryContextAssembler,
    MemoryContextBudget,
)
from orbi.modules.mod04_runtime.model_adapter import (
    ModelAdapterError,
    ModelAdapterPort,
    _build_provider_tool_definitions,
)
from orbi.modules.mod04_runtime.model_selection import ModelSelectionContext, ModelSelector
from orbi.modules.mod04_runtime.models import (
    ModelGenerateRequest,
    ModelMessage,
    ModelRole,
    TaskBudget,
    ToolSchemaSpec,
)
from orbi.modules.mod04_runtime.prompts import (
    PromptLoader,
    PromptSection,
    build_conversation_context_guidance_section,
    build_desktop_guidance_section,
    build_filesystem_guidance_section,
    build_interactive_choice_guidance_section,
    build_memory_guidance_section,
    build_process_guidance_section,
    build_screen_guidance_section,
)
from orbi.modules.mod04_runtime.tool_discovery import (
    DEFAULT_INITIAL_TOOL_FAMILIES,
    DEFAULT_MAX_TOOL_DISCOVERY_CALLS_PER_TASK,
    RUNTIME_DISCOVER_TOOLS_ACTION,
    build_runtime_discover_tools_tool_spec,
    build_tool_family_directory_section,
    extract_tool_family,
    group_authorized_tools_by_family,
    handle_discover_tools_call,
    select_initial_tool_families,
)
from orbi.modules.mod04_runtime.tool_outputs import (
    DEFAULT_TOOL_OUTPUT_CHUNK_LIMIT,
    DEFAULT_TOOL_OUTPUT_INLINE_MAX_CHARS,
    RUNTIME_READ_TOOL_OUTPUT_ACTION,
    build_runtime_read_tool_output_tool_spec,
    format_tool_output_for_model,
    read_tool_output_chunk,
)
from orbi.modules.mod04_runtime.verification import (
    VerificationArgumentMappingError,
    build_probe_arguments,
    evaluate_postcondition_assertions,
)
from orbi.modules.mod07_tool_registry import (
    ExternalIdempotencyMode,
    SensitivityTier,
    ToolRegistry,
    VerificationMethod,
    VerificationPolicy,
)
from orbi.modules.mod08_gateway import (
    ApprovalInvalidatedError,
    ApprovalRequiredError,
    AuthorizationDeniedError,
    AuthorizationUnavailableError,
    GatewayError,
    InvalidToolArgumentsError,
    SafeRetryableToolError,
    StaleClaimEpochFencedError,
    TaskCancelledOrNotRunnableError,
    TaskNotRunnableError,
    TerminalToolError,
    ToolCallIntent,
    ToolExecutionGateway,
    UncertainExecutionEscalationError,
    UnknownOrDisabledToolError,
    VerificationProbeBudgetExceededError,
    VerificationProbeIntent,
)
from orbi.modules.mod09_authz import ToolDiscoveryService, format_ref
from orbi.modules.mod15_audit import (
    AuditOutcome,
    AuditService,
    VerificationAuditEventType,
    redact_audit_details,
)

_LOGGER = logging.getLogger("orbi.mod04_runtime")
_MEMORY_SEARCH_TOOL_ID = "memory.search"
_MEMORY_REMEMBER_TOOL_ID = "memory.remember"
_MEMORY_FORGET_TOOL_ID = "memory.forget"
_DEFERRED_RUNTIME_MEMORY_WRITE_TOOLS: frozenset[str] = frozenset(
    {_MEMORY_REMEMBER_TOOL_ID, _MEMORY_FORGET_TOOL_ID}
)
INTERACTION_REQUEST_CHOICE_ACTION = "interaction.request_choice"
_RESERVED_CONTROL_ACTION_PREFIX = "interaction."
_RESERVED_RUNTIME_ACTION_PREFIX = "runtime."
_RESERVED_CONTROL_PREFIXES: tuple[str, ...] = (
    _RESERVED_CONTROL_ACTION_PREFIX,
    _RESERVED_RUNTIME_ACTION_PREFIX,
)
_CHOICE_MIN_OPTIONS = 2
_CHOICE_MAX_OPTIONS = 20
_CHOICE_DEFAULT_PAGE_SIZE = 5
_CHOICE_MAX_PROMPT_CHARS = 1000
_CHOICE_MAX_TITLE_CHARS = 120
_CHOICE_MAX_LABEL_CHARS = 64
_CHOICE_MAX_VALUE_CHARS = 256
_MAX_VERIFICATION_RECOVERY_ATTEMPTS = 2
_MAX_GOAL_VERIFICATION_RECOVERY_ATTEMPTS = 1


def build_interaction_request_choice_tool_spec() -> ToolSchemaSpec:
    """Build the provider-independent runtime control schema for ``interaction.request_choice``."""
    return ToolSchemaSpec(
        tool_id=INTERACTION_REQUEST_CHOICE_ACTION,
        tool_version="1.0.0",
        display_name="Request User Choice",
        description="Present 2-20 selectable buttons when user choice is required (not for plain lists or approvals).",
        sensitivity_tier="RUNTIME_CONTROL",
        input_schema={
            "type": "object",
            "required": ["prompt", "options"],
            "additionalProperties": False,
            "properties": {
                "title": {"type": "string"},
                "prompt": {"type": "string"},
                "options": {
                    "type": "array",
                    "minItems": _CHOICE_MIN_OPTIONS,
                    "maxItems": _CHOICE_MAX_OPTIONS,
                    "items": {
                        "type": "object",
                        "required": ["label"],
                        "additionalProperties": False,
                        "properties": {
                            "label": {"type": "string"},
                            "value": {"type": "string"},
                        },
                    },
                },
            },
        },
        include_target_resource=False,
    )


def validate_and_normalize_choice_request(
    raw_args: Any,
) -> tuple[dict[str, Any] | None, str | None]:
    """Deterministically validate & sanitize LLM-proposed ``interaction.request_choice`` arguments.

    Strips all control/security keys (``standalone``, ``expires_at``, ``approval_spec``,
    ``interaction_type``, ``presentation_kind``, etc.) and generates safe canonical option IDs
    (``o0``..``o19``) owned strictly by the runtime.
    """
    if not isinstance(raw_args, Mapping):
        return None, "interaction.request_choice arguments must be a JSON object."

    raw_prompt = raw_args.get("prompt")
    if not isinstance(raw_prompt, str) or not raw_prompt.strip():
        return None, "interaction.request_choice requires a non-empty string 'prompt'."
    prompt_text = raw_prompt.strip()
    if len(prompt_text) > _CHOICE_MAX_PROMPT_CHARS:
        return (
            None,
            f"'prompt' exceeds maximum length of {_CHOICE_MAX_PROMPT_CHARS} characters.",
        )

    title_text: str | None = None
    raw_title = raw_args.get("title")
    if raw_title is not None:
        if not isinstance(raw_title, str):
            return None, "'title' must be a string when provided."
        cleaned_title = raw_title.strip()
        if len(cleaned_title) > _CHOICE_MAX_TITLE_CHARS:
            return (
                None,
                f"'title' exceeds maximum length of {_CHOICE_MAX_TITLE_CHARS} characters.",
            )
        if cleaned_title:
            title_text = cleaned_title

    raw_options = raw_args.get("options")
    if not isinstance(raw_options, list):
        return None, "'options' must be a list of 2 to 20 option objects."
    if not (_CHOICE_MIN_OPTIONS <= len(raw_options) <= _CHOICE_MAX_OPTIONS):
        return (
            None,
            f"'options' must contain between {_CHOICE_MIN_OPTIONS} and {_CHOICE_MAX_OPTIONS} items.",
        )

    normalized_options: list[dict[str, str]] = []
    seen_labels_lower: set[str] = set()
    for idx, item in enumerate(raw_options):
        if isinstance(item, Mapping):
            raw_label = item.get("label")
            raw_value = item.get("value")
        elif isinstance(item, str):
            raw_label = item
            raw_value = item
        else:
            return None, f"Option at index {idx} must be an object with a non-empty string 'label'."

        if not isinstance(raw_label, str) or not raw_label.strip():
            return None, f"Option at index {idx} requires a non-empty string 'label'."
        label = raw_label.strip()
        if len(label) > _CHOICE_MAX_LABEL_CHARS:
            return (
                None,
                f"Option label at index {idx} exceeds maximum length of {_CHOICE_MAX_LABEL_CHARS} characters.",
            )
        label_key = label.lower()
        if label_key in seen_labels_lower:
            return None, f"Duplicate option label {label!r} is not allowed."
        seen_labels_lower.add(label_key)

        if raw_value is None:
            value = label
        elif isinstance(raw_value, str):
            cleaned_val = raw_value.strip()
            if len(cleaned_val) > _CHOICE_MAX_VALUE_CHARS:
                return (
                    None,
                    f"Option value at index {idx} exceeds maximum length of {_CHOICE_MAX_VALUE_CHARS} characters.",
                )
            value = cleaned_val or label
        else:
            return None, f"Option 'value' at index {idx} must be a string when provided."

        normalized_options.append(
            {
                "option_id": f"o{idx}",
                "label": label,
                "value": value,
            }
        )

    payload: dict[str, Any] = {
        "presentation_kind": PresentationKind.CHOICE.value,
        "prompt": prompt_text,
        "options": normalized_options,
        "page_size": _CHOICE_DEFAULT_PAGE_SIZE,
    }
    if title_text is not None:
        payload["title"] = title_text
    return payload, None


def _resolve_choice_resume_observation(
    prompt_payload: Mapping[str, Any],
    resume_payload: Any,
) -> dict[str, Any]:
    """Build a structured, provider-safe choice selection payload for the resumed model."""
    data = dict(resume_payload) if isinstance(resume_payload, Mapping) else {}
    selected_option_id = (
        str(data["selected_option_id"]).strip()
        if data.get("selected_option_id") is not None
        else None
    )
    selected_label = (
        str(data["selected_label"]).strip()
        if data.get("selected_label") is not None and str(data["selected_label"]).strip()
        else None
    )
    selected_value = (
        str(data["value"]).strip()
        if data.get("value") is not None and str(data["value"]).strip()
        else None
    )

    if selected_option_id is not None and (selected_label is None or selected_value is None):
        raw_options = prompt_payload.get("options")
        if isinstance(raw_options, list):
            for idx, opt in enumerate(raw_options):
                if isinstance(opt, Mapping):
                    oid = str(opt.get("option_id") or f"o{idx}").strip()
                    if oid == selected_option_id:
                        if selected_label is None and opt.get("label") is not None:
                            selected_label = str(opt["label"]).strip() or None
                        if selected_value is None and opt.get("value") is not None:
                            selected_value = str(opt["value"]).strip() or None
                        break

    if selected_value is None and selected_label is not None:
        selected_value = selected_label
    if selected_label is None and selected_value is not None:
        selected_label = selected_value

    observation: dict[str, Any] = {"status": "SELECTED"}
    if selected_option_id is not None:
        observation["selected_option_id"] = selected_option_id
    if selected_label is not None:
        observation["selected_label"] = selected_label
    if selected_value is not None:
        observation["value"] = selected_value
    if not any(k in observation for k in ("selected_option_id", "selected_label", "value")):
        observation["response"] = data if data else resume_payload
    return observation


class AgentRuntimeState(TypedDict, total=False):
    """JSON-serializable intra-turn LangGraph scratchpad (subordinate to MOD-03)."""

    task_id: str
    execution_id: str
    tenant_id: str
    owner_user_id: str
    agent_id: str
    instance_id: str
    conversation_id: str | None
    turn_history_start_index: int
    has_conversation_summary: bool
    goal: str
    supports_interactive_choices: bool
    interactions_used: int
    default_target_resource: str
    tool_target_resources: dict[str, str]
    messages: list[dict[str, Any]]
    pending_tool_call: dict[str, Any] | None
    queued_tool_calls: list[dict[str, Any]]
    tool_step_seq: int
    pending_approval_id: str | None
    pending_clarification: dict[str, Any] | None
    tool_retry_count: int
    last_tool_result: dict[str, Any] | None
    stored_output_refs: list[str]
    tool_output_refs_by_call_id: dict[str, str]
    task_working_state: dict[str, Any] | None
    startup_context_sections: list[dict[str, str]]
    startup_memory_metrics: dict[str, Any] | None
    enabled_tool_families: list[str]
    tool_discovery_calls_used: int
    pending_step_verification: dict[str, Any] | None
    step_verifications: list[dict[str, Any]]
    verification_recovery_attempts: int
    goal_verification_recovery_attempts: int
    blocked_non_idempotent_tools: list[str]
    verification_summary: dict[str, Any] | None
    budget: dict[str, Any]
    steps_used: int
    prompt_tokens_used: int
    completion_tokens_used: int
    total_tokens_used: int
    cached_input_tokens_used: int | None
    reasoning_tokens_used: int | None
    estimated_spend_usd: float
    prior_elapsed_seconds: float
    elapsed_execution_seconds: float
    active_model_provider: str | None
    active_model_name: str | None
    prompt_version: str
    prompt_content_hash: str
    final_answer: str | None
    halt_reason: str | None
    halt_message: str | None
    next_route: str
    steps_executed: list[str]


def build_agent_state_graph(
    *,
    model_adapter: ModelAdapterPort,
    model_selector: ModelSelector | None = None,
    discovery_service: ToolDiscoveryService,
    tool_registry: ToolRegistry,
    gateway: ToolExecutionGateway,
    task_manager: TaskManager,
    task_state: TaskStatePort,
    audit_service: AuditService,
    checkpointer: OrbiPostgresCheckpointer,
    pools: DatabasePools | None = None,
    memory_context_assembler: MemoryContextAssembler | None = None,
    context_manager: ContextManager | None = None,
    clock: Callable[[], float] | None = None,
    default_clarification_ttl_seconds: int = 900,
    max_user_interactions_per_task: int = 3,
    tool_output_inline_max_chars: int = DEFAULT_TOOL_OUTPUT_INLINE_MAX_CHARS,
    progressive_tool_discovery_enabled: bool = True,
    initial_tool_families: tuple[str, ...] = DEFAULT_INITIAL_TOOL_FAMILIES,
    max_tool_discovery_calls_per_task: int = DEFAULT_MAX_TOOL_DISCOVERY_CALLS_PER_TASK,
    allow_memory_curation_tools: bool = False,
    allow_approval_interrupts: bool = False,
    _v02_approval_execution_unlock_token: str | None = None,
) -> Any:
    """Construct and compile the bounded MOD-04 ``StateGraph`` over ``PostgresSaver``."""
    _ = _v02_approval_execution_unlock_token
    if allow_approval_interrupts and getattr(task_manager, "_approval_hmac_secret", None) is None:
        raise ValueError(
            "allow_approval_interrupts=True requires task_manager.approval_hmac_secret to be configured"
        )
    timer = clock or time.monotonic
    mem_assembler = memory_context_assembler or MemoryContextAssembler(MemoryContextBudget())
    clarification_ttl_secs = max(1, int(default_clarification_ttl_seconds))
    max_interactions = max(1, int(max_user_interactions_per_task))

    def _check_lease_alive(cfg: Mapping[str, Any]) -> None:
        """Fail fast if the active-turn heartbeat detected lease/claim loss."""
        guard = cfg.get("lease_guard")
        if callable(guard):
            guard()

    def _assert_snapshot_claim_ownership(
        snapshot: Any,
        *,
        task_id: UUID,
        cfg: Mapping[str, Any],
    ) -> None:
        """Fence against a deposed worker even between background heartbeat ticks."""
        if snapshot is None:
            return
        worker_id_cfg = str(cfg.get("worker_id") or "")
        claim_epoch_cfg = cfg.get("claim_epoch")
        if claim_epoch_cfg is None:
            return
        if snapshot.cancellation_requested or snapshot.status in (
            TaskStatus.CANCELLED,
            TaskStatus.CANCELLED_AFTER_EXTERNAL_COMMIT,
        ):
            return
        if (
            snapshot.claim_epoch != int(claim_epoch_cfg)
            or snapshot.claimed_by_worker_id != worker_id_cfg
        ):
            raise StaleWorkerClaimError(
                f"Worker {worker_id_cfg!r} (epoch={claim_epoch_cfg}) lost claim ownership of task "
                f"{task_id} (current status={snapshot.status.value}, "
                f"worker={snapshot.claimed_by_worker_id!r}, epoch={snapshot.claim_epoch})"
            )

    def _compute_elapsed(state: AgentRuntimeState, cfg: Mapping[str, Any]) -> float:
        prior = max(
            float(state.get("prior_elapsed_seconds") or 0.0),
            float(cfg.get("prior_elapsed_seconds") or 0.0),
        )
        turn_started = float(cfg.get("turn_started_at") or timer())
        delta = max(0.0, timer() - turn_started)
        return prior + delta

    def _build_pending_tool_dispatch(
        tc_data: Mapping[str, Any],
        *,
        step_seq: int,
        tool_targets: Mapping[str, str],
        default_target: str,
    ) -> tuple[dict[str, Any], str]:
        tool_id = str(tc_data["tool_id"])
        raw_target = tc_data.get("target_resource")
        target_res = (
            str(raw_target).strip()
            if raw_target is not None and str(raw_target).strip()
            else tool_targets.get(tool_id) or default_target
        )
        pending = {
            "call_id": str(tc_data["call_id"]),
            "tool_id": tool_id,
            "arguments": dict(tc_data.get("arguments") or {}),
            "target_resource": target_res,
            "logical_step_id": f"step-{step_seq}",
        }
        next_route = "execute_tool"
        if allow_approval_interrupts:
            tool_def = tool_registry.get_tool_definition(tool_id, include_disabled=False)
            if tool_def is not None and tool_def.sensitivity_tier in (
                SensitivityTier.SENSITIVE_WRITE,
                SensitivityTier.IRREVERSIBLE,
            ):
                next_route = "approval"
        return pending, next_route

    def _drain_next_queued_tool_or_reason(
        state: AgentRuntimeState,
        cfg: Mapping[str, Any],
        *,
        messages_out: list[dict[str, Any]],
        steps_executed: list[str],
        extra: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        queued = list(state.get("queued_tool_calls") or [])
        base: dict[str, Any] = {
            "messages": messages_out,
            "pending_approval_id": None,
            "tool_retry_count": 0,
            "elapsed_execution_seconds": _compute_elapsed(state, cfg),
            "steps_executed": steps_executed,
        }
        if extra:
            base.update(extra)
        if not queued:
            base.update(
                {
                    "pending_tool_call": None,
                    "queued_tool_calls": [],
                    "next_route": "reason",
                }
            )
            return base
        next_tc = queued.pop(0)
        next_seq = int(state.get("tool_step_seq") or 0) + 1
        default_target = str(state.get("default_target_resource") or "default")
        tool_targets = dict(state.get("tool_target_resources") or {})
        pending_tool_call, next_route = _build_pending_tool_dispatch(
            next_tc,
            step_seq=next_seq,
            tool_targets=tool_targets,
            default_target=default_target,
        )
        base.update(
            {
                "pending_tool_call": pending_tool_call,
                "queued_tool_calls": queued,
                "tool_step_seq": next_seq,
                "next_route": next_route,
            }
        )
        return base

    def _reason_node(state: AgentRuntimeState, config: RunnableConfig) -> dict[str, Any]:
        cfg = config["configurable"]
        task_id = UUID(state["task_id"])
        tenant_id = UUID(state["tenant_id"])
        owner_user_id = UUID(state["owner_user_id"])
        execution_id = state["execution_id"]
        corr_id = UUID(str(cfg["correlation_id"])) if cfg.get("correlation_id") else None
        budget = TaskBudget.from_dict(state["budget"])
        steps_used = int(state.get("steps_used") or 0)
        prompt_used = int(state.get("prompt_tokens_used") or 0)
        completion_used = int(state.get("completion_tokens_used") or 0)
        total_used = int(state.get("total_tokens_used") or 0)
        spend_used = float(state.get("estimated_spend_usd") or 0.0)
        elapsed = _compute_elapsed(state, cfg)
        steps_executed = list(state.get("steps_executed") or [])
        steps_executed.append("reason")

        _check_lease_alive(cfg)
        snapshot = task_state.get_task_snapshot(task_id)
        _assert_snapshot_claim_ownership(snapshot, task_id=task_id, cfg=cfg)
        if (
            snapshot is None
            or snapshot.cancellation_requested
            or snapshot.status in TERMINAL_TASK_STATUSES
        ):
            return {
                "halt_reason": "TASK_CANCELLED",
                "halt_message": "Task was cancelled or terminal before reasoning step",
                "elapsed_execution_seconds": elapsed,
                "next_route": "stop",
                "steps_executed": steps_executed,
            }

        if steps_used >= budget.max_steps:
            return {
                "halt_reason": "BUDGET_EXCEEDED_STEPS",
                "halt_message": (
                    f"Reached maximum model reasoning steps ({steps_used}/{budget.max_steps})"
                ),
                "elapsed_execution_seconds": elapsed,
                "next_route": "stop",
                "steps_executed": steps_executed,
            }
        if total_used >= budget.max_tokens:
            return {
                "halt_reason": "BUDGET_EXCEEDED_TOKENS",
                "halt_message": (
                    f"Reached maximum task token budget ({total_used}/{budget.max_tokens})"
                ),
                "elapsed_execution_seconds": elapsed,
                "next_route": "stop",
                "steps_executed": steps_executed,
            }
        if elapsed >= budget.max_execution_seconds:
            return {
                "halt_reason": "BUDGET_EXCEEDED_TIME",
                "halt_message": (
                    f"Exceeded maximum execution duration ({elapsed:.3f}s >= "
                    f"{budget.max_execution_seconds:.3f}s)"
                ),
                "elapsed_execution_seconds": elapsed,
                "next_route": "stop",
                "steps_executed": steps_executed,
            }
        if spend_used > budget.max_spend_usd:
            return {
                "halt_reason": "BUDGET_EXCEEDED_SPEND",
                "halt_message": (
                    f"Exceeded inference spend limit (${spend_used:.6f} > ${budget.max_spend_usd:.6f})"
                ),
                "elapsed_execution_seconds": elapsed,
                "next_route": "stop",
                "steps_executed": steps_executed,
            }

        disc_started = time.monotonic()
        discovery = discovery_service.discover_tools_for_agent(
            tenant_id=tenant_id,
            user_id=owner_user_id,
            agent_id=state["agent_id"],
            instance_id=state["instance_id"],
            correlation_id=corr_id,
        )
        disc_ms = (time.monotonic() - disc_started) * 1000.0
        if discovery.failed_closed:
            log_event(
                _LOGGER,
                logging.WARNING,
                "tool.discovery.failed_closed",
                "Stage-1 tool discovery failed closed",
                module="MOD-04",
                task_id=task_id,
                correlation_id=corr_id,
                duration_ms=disc_ms,
                metadata={"agent_id": state["agent_id"], "reason": discovery.reason},
            )
            return {
                "halt_reason": "DISCOVERY_FAILED_CLOSED",
                "halt_message": f"Stage-1 tool discovery failed closed: {discovery.reason}",
                "elapsed_execution_seconds": elapsed,
                "next_route": "stop",
                "steps_executed": steps_executed,
            }

        log_event(
            _LOGGER,
            logging.INFO,
            "tool.discovery.completed",
            "Completed Stage-1 authorized tool discovery",
            module="MOD-04",
            task_id=task_id,
            correlation_id=corr_id,
            duration_ms=disc_ms,
            metadata={
                "agent_id": state["agent_id"],
                "authorized_tool_ids": [t.tool_id for t in discovery.authorized_tools],
                "denied_count": len(discovery.denied_tool_ids),
                "policy_version": discovery.policy_version,
            },
        )

        default_target = state.get("default_target_resource", "default")
        tool_targets = dict(state.get("tool_target_resources") or {})
        # M6.4 / M7 Stage 2B lifecycle guard: defer memory.remember / memory.forget from active
        # LangGraph discovery unless ORBI_MEMORY_CURATION_ENABLED is explicitly enabled.
        # Also reserve the `interaction.*` namespace so registry tools can never shadow control actions.
        runtime_authorized_tools = tuple(
            tool
            for tool in discovery.authorized_tools
            if (
                allow_memory_curation_tools
                or tool.tool_id not in _DEFERRED_RUNTIME_MEMORY_WRITE_TOOLS
            )
            and not tool.tool_id.startswith(_RESERVED_CONTROL_PREFIXES)
        )
        interactions_used = int(state.get("interactions_used") or 0)
        can_request_choice = bool(state.get("supports_interactive_choices")) and (
            interactions_used < max_interactions
        )
        stored_output_refs = list(state.get("stored_output_refs") or [])
        output_refs_by_call_id = dict(state.get("tool_output_refs_by_call_id") or {})
        blocked_non_idemp_state = list(state.get("blocked_non_idempotent_tools") or [])
        raw_ws = state.get("task_working_state")
        working_state: TaskWorkingState | None = (
            TaskWorkingState.from_dict(raw_ws)
            if isinstance(raw_ws, Mapping)
            else None
        )
        ws_refreshed = False
        if (
            context_manager is not None
            and bool(cfg.get("reconstruct_working_state_from_db"))
            and (working_state is None or not working_state.reconstructed_from_db or steps_used == 0)
        ):
            reconstructed = context_manager.reconstruct_task_working_state(
                task_id=task_id,
                execution_id=UUID(str(execution_id)),
                tenant_id=tenant_id,
                owner_user_id=owner_user_id,
                goal=str(state.get("goal") or ""),
                correlation_id=corr_id,
                emit_recovery_log=True,
            )
            if reconstructed.has_material_state():
                working_state = reconstructed
                ws_refreshed = True
                for ref_id in reconstructed.stored_output_refs:
                    if ref_id not in stored_output_refs:
                        stored_output_refs.append(ref_id)
                for blocked_tid in reconstructed.blocked_non_idempotent_tool_ids():
                    if blocked_tid not in blocked_non_idemp_state:
                        blocked_non_idemp_state.append(blocked_tid)

        can_read_stored_outputs = bool(pools is not None and stored_output_refs)
        authorized_by_family = group_authorized_tools_by_family(runtime_authorized_tools)
        discovery_calls_used = int(state.get("tool_discovery_calls_used") or 0)
        enabled_families = select_initial_tool_families(
            authorized_by_family=authorized_by_family,
            goal=str(state.get("goal") or ""),
            base_initial_families=initial_tool_families,
            working_state=working_state,
            previously_enabled_families=state.get("enabled_tool_families") or (),
            progressive_enabled=progressive_tool_discovery_enabled,
        )
        enabled_family_set = set(enabled_families)
        active_family_tools = tuple(
            tool
            for fam in enabled_families
            for tool in authorized_by_family.get(fam, ())
        )
        deferred_families = tuple(
            sorted(fam for fam in authorized_by_family.keys() if fam not in enabled_family_set)
        )
        can_discover_tools = bool(
            progressive_tool_discovery_enabled
            and deferred_families
            and discovery_calls_used < max_tool_discovery_calls_per_task
        )
        directory_section = (
            build_tool_family_directory_section(
                authorized_by_family=authorized_by_family,
                enabled_families=enabled_families,
            )
            if progressive_tool_discovery_enabled
            else None
        )

        authorized_spec_list = [
            ToolSchemaSpec.from_tool_definition(
                tool,
                default_target_resource=tool_targets.get(tool.tool_id, default_target),
            )
            for tool in active_family_tools
        ]
        if can_request_choice:
            authorized_spec_list.append(build_interaction_request_choice_tool_spec())
        if can_read_stored_outputs:
            authorized_spec_list.append(build_runtime_read_tool_output_tool_spec())
        if can_discover_tools:
            authorized_spec_list.append(build_runtime_discover_tools_tool_spec(deferred_families))
        authorized_specs = tuple(authorized_spec_list)
        authorized_by_id = {tool.tool_id: tool for tool in active_family_tools}

        active_adapter = model_adapter
        req_selection = cfg.get("model_selection_id")
        user_pref_selection = cfg.get("user_preferred_model_id")
        if model_selector is not None and (req_selection is not None or user_pref_selection is not None):
            try:
                active_adapter = model_selector.get_adapter(
                    ModelSelectionContext(
                        user_preferred_selection_id=(
                            str(user_pref_selection) if user_pref_selection else None
                        ),
                        request_override_selection_id=(
                            str(req_selection) if req_selection else None
                        ),
                    )
                )
            except ModelAdapterError as exc:
                return {
                    "halt_reason": exc.error_code,
                    "halt_message": sanitize_log_text(str(exc), max_string_len=500),
                    "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                    "next_route": "stop",
                    "steps_executed": steps_executed,
                }

        raw_model_messages = [ModelMessage.from_dict(m) for m in (state.get("messages") or [])]
        raw_startup_sections = [
            PromptSection(title=str(item["title"]), content=str(item["content"]))
            for item in (state.get("startup_context_sections") or ())
            if isinstance(item, Mapping) and item.get("title") and item.get("content")
        ]
        remaining_task_budget = max(0, budget.max_tokens - total_used)
        working_state_injected = False
        if context_manager is not None:
            prepared_ctx = context_manager.prepare_model_request(
                raw_messages=raw_model_messages,
                authorized_tools=authorized_specs,
                authorized_tool_ids=tuple(authorized_by_id.keys()),
                turn_history_start_index=int(state.get("turn_history_start_index") or 1),
                budget=budget,
                total_tokens_used=total_used,
                conversation_id=state.get("conversation_id"),
                has_conversation_summary=bool(state.get("has_conversation_summary")),
                can_request_choice=can_request_choice,
                allow_approval_interrupts=allow_approval_interrupts,
                output_refs_by_call_id=output_refs_by_call_id,
                working_state=working_state,
                tool_family_directory_section=directory_section,
                startup_context_sections=tuple(raw_startup_sections),
            )
            budgeted_ctx = prepared_ctx.budgeted
            authorized_specs = prepared_ctx.authorized_tools
            est_tool_schema_tokens = prepared_ctx.estimated_tool_schema_tokens
            working_state_injected = prepared_ctx.working_state_injected
        else:
            dynamic_sections: list[PromptSection] = []
            has_notes_tools = any(tid.startswith("notes.") for tid in authorized_by_id)
            has_memory_search = _MEMORY_SEARCH_TOOL_ID in authorized_by_id
            has_memory_remember = _MEMORY_REMEMBER_TOOL_ID in authorized_by_id
            has_memory_forget = _MEMORY_FORGET_TOOL_ID in authorized_by_id
            has_memory_tools = has_memory_search or has_memory_remember or has_memory_forget
            mem_section = build_memory_guidance_section(
                has_memory_search=has_memory_search,
                has_memory_remember=has_memory_remember,
                has_memory_forget=has_memory_forget,
                has_notes_tools=has_notes_tools,
            )
            if mem_section is not None:
                dynamic_sections.append(mem_section)
            conv_section = build_conversation_context_guidance_section(
                has_conversation_context=bool(state.get("conversation_id")),
                has_notes_tools=has_notes_tools,
                has_memory_tools=has_memory_tools,
                has_conversation_summary=bool(state.get("has_conversation_summary")),
            )
            if conv_section is not None:
                dynamic_sections.append(conv_section)
            choice_section = build_interactive_choice_guidance_section(
                supports_interactive_choices=can_request_choice,
            )
            if choice_section is not None:
                dynamic_sections.append(choice_section)
            desktop_section = build_desktop_guidance_section(
                authorized_desktop_tool_ids=tuple(
                    tid for tid in authorized_by_id if tid.startswith("desktop.")
                ),
                has_notes_tools=has_notes_tools,
                approvals_enabled=allow_approval_interrupts,
            )
            if desktop_section is not None:
                dynamic_sections.append(desktop_section)
            fs_section = build_filesystem_guidance_section(
                authorized_fs_tool_ids=tuple(
                    tid for tid in authorized_by_id if tid.startswith("fs.")
                ),
            )
            if fs_section is not None:
                dynamic_sections.append(fs_section)
            proc_section = build_process_guidance_section(
                authorized_process_tool_ids=tuple(
                    tid for tid in authorized_by_id if tid.startswith("process.")
                ),
            )
            if proc_section is not None:
                dynamic_sections.append(proc_section)
            scr_section = build_screen_guidance_section(
                authorized_screen_tool_ids=tuple(
                    tid for tid in authorized_by_id if tid.startswith("screen.")
                ),
            )
            if scr_section is not None:
                dynamic_sections.append(scr_section)
            if directory_section is not None:
                dynamic_sections.append(directory_section)
            for sec in raw_startup_sections:
                dynamic_sections.append(sec)
            if (
                dynamic_sections
                and raw_model_messages
                and raw_model_messages[0].role == ModelRole.SYSTEM
            ):
                raw_model_messages[0] = ModelMessage(
                    role=ModelRole.SYSTEM,
                    content=PromptLoader.append_sections(
                        raw_model_messages[0].content,
                        tuple(dynamic_sections),
                    ),
                )

            provider_tool_decls, _ = _build_provider_tool_definitions(authorized_specs)
            est_tool_schema_tokens = estimate_tool_declarations_tokens(provider_tool_decls)
            budgeted_ctx = prepare_budgeted_context(
                raw_model_messages,
                turn_history_start_index=int(state.get("turn_history_start_index") or 1),
                tool_schema_tokens=est_tool_schema_tokens,
                remaining_task_budget_tokens=remaining_task_budget,
                max_tokens_per_call=budget.max_tokens_per_call,
                output_refs_by_call_id=output_refs_by_call_id,
            )
        # If compaction compressed an older tool result that has a stored receipt ref, expose
        # runtime.read_tool_output immediately so omitted content remains retrievable on demand.
        if (
            budgeted_ctx.compacted
            and not can_read_stored_outputs
            and pools is not None
            and output_refs_by_call_id
        ):
            can_read_stored_outputs = True
            stored_output_refs = list(dict.fromkeys([*stored_output_refs, *output_refs_by_call_id.values()]))
            authorized_spec_list = [*authorized_specs, build_runtime_read_tool_output_tool_spec()]
            authorized_specs = tuple(
                sorted(authorized_spec_list, key=lambda spec: (spec.tool_id, spec.tool_version))
            )
            provider_tool_decls, _ = _build_provider_tool_definitions(authorized_specs)
            est_tool_schema_tokens = estimate_tool_declarations_tokens(provider_tool_decls)

        log_event(
            _LOGGER,
            logging.INFO,
            "agent.context.assembled",
            f"Assembled bounded context for LLM call {steps_used + 1}",
            module="MOD-04",
            task_id=task_id,
            correlation_id=corr_id,
            metadata={
                "llm_call_index": steps_used + 1,
                "authorized_tool_count": len(authorized_specs),
                "total_authorized_tools": len(runtime_authorized_tools),
                "enabled_tool_families": list(enabled_families),
                "deferred_tool_families": list(deferred_families),
                "has_conversation_summary": bool(state.get("has_conversation_summary")),
                "working_state_injected": working_state_injected,
                **budgeted_ctx.to_log_dict(),
            },
        )
        if budgeted_ctx.compacted:
            log_event(
                _LOGGER,
                logging.INFO,
                "agent.context.compacted",
                (
                    f"Compacted active task context via {list(budgeted_ctx.compaction_passes)} "
                    f"(saved ~{budgeted_ctx.tokens_saved} tokens)"
                ),
                module="MOD-04",
                task_id=task_id,
                correlation_id=corr_id,
                metadata={
                    "llm_call_index": steps_used + 1,
                    "compaction_passes": list(budgeted_ctx.compaction_passes),
                    "tokens_before": budgeted_ctx.before_composition.total_input_tokens,
                    "tokens_after": budgeted_ctx.after_composition.total_input_tokens,
                    "tokens_saved": budgeted_ctx.tokens_saved,
                    "compacted_tool_messages": budgeted_ctx.compacted_tool_messages,
                    "dropped_history_messages": budgeted_ctx.dropped_history_messages,
                    "folded_tool_rounds": budgeted_ctx.folded_tool_rounds,
                },
            )

        model_messages = budgeted_ctx.messages
        est_input_with_margin = estimate_input_tokens_with_safety_margin(
            budgeted_ctx.after_composition.total_input_tokens
        )
        # Pre-flight token-budget gate: reject or gracefully synthesize a tool-free final wrap-up
        # BEFORE sending a request that would exceed max_tokens_per_call or cumulative max_tokens.
        if (
            budget.max_tokens_per_call is not None
            and est_input_with_margin > budget.max_tokens_per_call
        ):
            log_event(
                _LOGGER,
                logging.WARNING,
                "agent.context.budget_rejected_preflight",
                (
                    f"Pre-flight request estimate ({est_input_with_margin} tokens) exceeds "
                    f"per-call budget ({budget.max_tokens_per_call})"
                ),
                module="MOD-04",
                task_id=task_id,
                correlation_id=corr_id,
                metadata={
                    "reason": "BUDGET_EXCEEDED_CALL_TOKENS",
                    "estimated_input_with_margin": est_input_with_margin,
                    "max_tokens_per_call": budget.max_tokens_per_call,
                    **budgeted_ctx.to_log_dict(),
                },
            )
            return {
                "halt_reason": "BUDGET_EXCEEDED_CALL_TOKENS",
                "halt_message": (
                    f"Pre-flight request estimate ({est_input_with_margin} tokens) exceeds "
                    f"single-call token budget ({budget.max_tokens_per_call})"
                ),
                "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                "next_route": "stop",
                "steps_executed": steps_executed,
            }

        if total_used > 0 and (total_used + est_input_with_margin) > budget.max_tokens:
            # If we already executed at least one step and dropping tool schemas leaves room for
            # a concise text-only synthesis reply, perform a bounded tool-free wrap-up instead of failing.
            no_tool_est = estimate_input_tokens_with_safety_margin(
                max(0, budgeted_ctx.after_composition.total_input_tokens - est_tool_schema_tokens)
            )
            wrapup_completion_reserve = 256
            if (
                steps_used > 0
                and authorized_specs
                and (total_used + no_tool_est + wrapup_completion_reserve) <= budget.max_tokens
            ):
                log_event(
                    _LOGGER,
                    logging.INFO,
                    "agent.context.budget_wrapup_mode",
                    (
                        f"Remaining task budget ({remaining_task_budget} tokens) cannot fit full "
                        f"tool schemas ({est_tool_schema_tokens} tokens); switching to tool-free final wrap-up"
                    ),
                    module="MOD-04",
                    task_id=task_id,
                    correlation_id=corr_id,
                    metadata={
                        "remaining_task_budget_tokens": remaining_task_budget,
                        "estimated_with_tools": est_input_with_margin,
                        "estimated_without_tools": no_tool_est,
                    },
                )
                authorized_specs = ()
                model_messages = (
                    *model_messages,
                    ModelMessage(
                        role=ModelRole.USER,
                        content=(
                            "[Budget Notice] Remaining token budget is tight. Provide a concise, "
                            "truthful final response summarizing only verified tool results so far "
                            "without calling additional tools."
                        ),
                    ),
                )
            else:
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "agent.context.budget_rejected_preflight",
                    (
                        f"Pre-flight request estimate ({est_input_with_margin} tokens) would exceed "
                        f"remaining task budget ({remaining_task_budget}/{budget.max_tokens})"
                    ),
                    module="MOD-04",
                    task_id=task_id,
                    correlation_id=corr_id,
                    metadata={
                        "reason": "BUDGET_EXCEEDED_TOKENS",
                        "total_tokens_used": total_used,
                        "remaining_task_budget_tokens": remaining_task_budget,
                        "estimated_input_with_margin": est_input_with_margin,
                        **budgeted_ctx.to_log_dict(),
                    },
                )
                return {
                    "halt_reason": "BUDGET_EXCEEDED_TOKENS",
                    "halt_message": (
                        f"Pre-flight request estimate ({est_input_with_margin} tokens) would exceed "
                        f"remaining task token budget ({remaining_task_budget}/{budget.max_tokens})"
                    ),
                    "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                    "next_route": "stop",
                    "steps_executed": steps_executed,
                }

        request = ModelGenerateRequest(
            messages=model_messages,
            authorized_tools=authorized_specs,
            remaining_tokens=remaining_task_budget,
            remaining_spend_usd=max(0.0, budget.max_spend_usd - spend_used),
            model_profile=str(cfg.get("model_profile") or "default"),
            metadata={
                "task_id": str(task_id),
                "correlation_id": str(corr_id) if corr_id else None,
                "execution_id": execution_id,
                "agent_id": state["agent_id"],
                "prompt_version": state.get("prompt_version"),
                "prompt_content_hash": state.get("prompt_content_hash"),
                "llm_call_index": steps_used + 1,
                "prior_cumulative_task_tokens": total_used,
                "turn_history_start_index": budgeted_ctx.turn_history_start_index,
            },
        )
        _check_lease_alive(cfg)
        try:
            response = active_adapter.generate(request)
        except ModelAdapterError as exc:
            return {
                "halt_reason": exc.error_code,
                "halt_message": sanitize_log_text(str(exc), max_string_len=500),
                "active_model_provider": active_adapter.provider_name,
                "active_model_name": active_adapter.model_name,
                "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                "next_route": "stop",
                "steps_executed": steps_executed,
            }
        _check_lease_alive(cfg)

        new_steps = steps_used + 1
        new_prompt = prompt_used + response.usage.prompt_tokens
        new_completion = completion_used + response.usage.completion_tokens
        new_total = total_used + response.usage.total_tokens
        prev_cached = state.get("cached_input_tokens_used")
        if response.usage.cached_input_tokens is not None:
            new_cached: int | None = int(prev_cached or 0) + int(
                response.usage.cached_input_tokens
            )
        else:
            new_cached = int(prev_cached) if prev_cached is not None else None
        prev_reasoning = state.get("reasoning_tokens_used")
        if response.usage.reasoning_tokens is not None:
            new_reasoning: int | None = int(prev_reasoning or 0) + int(
                response.usage.reasoning_tokens
            )
        else:
            new_reasoning = int(prev_reasoning) if prev_reasoning is not None else None
        new_spend = round(spend_used + response.usage.estimated_cost_usd, 8)
        new_elapsed = _compute_elapsed(state, cfg)

        base_updates: dict[str, Any] = {
            "steps_used": new_steps,
            "prompt_tokens_used": new_prompt,
            "completion_tokens_used": new_completion,
            "total_tokens_used": new_total,
            "cached_input_tokens_used": new_cached,
            "reasoning_tokens_used": new_reasoning,
            "estimated_spend_usd": new_spend,
            "elapsed_execution_seconds": new_elapsed,
            "active_model_provider": response.provider or active_adapter.provider_name,
            "active_model_name": response.model_name or active_adapter.model_name,
            "enabled_tool_families": list(enabled_families),
            "tool_discovery_calls_used": discovery_calls_used,
            "steps_executed": steps_executed,
        }
        if ws_refreshed and working_state is not None:
            base_updates["task_working_state"] = working_state.to_dict()
            base_updates["stored_output_refs"] = stored_output_refs
            base_updates["blocked_non_idempotent_tools"] = blocked_non_idemp_state

        if (
            budget.max_tokens_per_call is not None
            and response.usage.total_tokens > budget.max_tokens_per_call
        ):
            return {
                **base_updates,
                "halt_reason": "BUDGET_EXCEEDED_CALL_TOKENS",
                "halt_message": (
                    f"Single model call exceeded per-call token budget "
                    f"({response.usage.total_tokens}/{budget.max_tokens_per_call})"
                ),
                "next_route": "stop",
            }
        if new_total > budget.max_tokens:
            return {
                **base_updates,
                "halt_reason": "BUDGET_EXCEEDED_TOKENS",
                "halt_message": f"Model usage exceeded token budget ({new_total}/{budget.max_tokens})",
                "next_route": "stop",
            }
        if new_spend > budget.max_spend_usd:
            return {
                **base_updates,
                "halt_reason": "BUDGET_EXCEEDED_SPEND",
                "halt_message": (
                    f"Model usage exceeded spend limit (${new_spend:.6f} > ${budget.max_spend_usd:.6f})"
                ),
                "next_route": "stop",
            }
        if new_elapsed >= budget.max_execution_seconds:
            return {
                **base_updates,
                "halt_reason": "BUDGET_EXCEEDED_TIME",
                "halt_message": (
                    f"Exceeded maximum execution duration ({new_elapsed:.3f}s >= "
                    f"{budget.max_execution_seconds:.3f}s)"
                ),
                "next_route": "stop",
            }

        messages_out = list(state.get("messages") or [])

        if response.clarification_request is not None:
            messages_out.append(
                ModelMessage(
                    role=ModelRole.ASSISTANT,
                    content=response.content,
                ).to_dict()
            )
            clarification_prompt = dict(response.clarification_request)
            clarification_prompt.setdefault("question", response.content or "Input required")
            return {
                **base_updates,
                "messages": messages_out,
                "pending_clarification": {
                    "logical_key": f"clarify:{execution_id}:step-{new_steps}",
                    "prompt": clarification_prompt,
                },
                "next_route": "clarify",
            }

        if response.tool_calls:
            messages_out.append(
                ModelMessage(
                    role=ModelRole.ASSISTANT,
                    content=response.content,
                    tool_calls=response.tool_calls,
                ).to_dict()
            )
            runtime_calls = [
                tc
                for tc in response.tool_calls
                if tc.tool_id.startswith(_RESERVED_RUNTIME_ACTION_PREFIX)
            ]
            control_calls = [
                tc
                for tc in response.tool_calls
                if tc.tool_id.startswith(_RESERVED_CONTROL_ACTION_PREFIX)
            ]
            regular_calls = [
                tc
                for tc in response.tool_calls
                if not tc.tool_id.startswith(_RESERVED_CONTROL_PREFIXES)
            ]

            if runtime_calls and not control_calls:
                current_enabled_families = list(enabled_families)
                current_discovery_calls = discovery_calls_used
                for rtc in runtime_calls:
                    if rtc.tool_id == RUNTIME_DISCOVER_TOOLS_ACTION:
                        disc_outcome = handle_discover_tools_call(
                            raw_args=rtc.arguments,
                            authorized_by_family=authorized_by_family,
                            currently_enabled_families=current_enabled_families,
                            discovery_calls_used=current_discovery_calls,
                            max_discovery_calls=max_tool_discovery_calls_per_task,
                        )
                        current_enabled_families = list(disc_outcome.updated_enabled_families)
                        current_discovery_calls += 1
                        rt_payload = disc_outcome.payload
                        log_event(
                            _LOGGER,
                            logging.INFO,
                            "agent.tool_discovery.executed",
                            f"Processed runtime.discover_tools ({disc_outcome.status})",
                            module="MOD-04",
                            task_id=task_id,
                            correlation_id=corr_id,
                            metadata={
                                "status": disc_outcome.status,
                                "newly_enabled_families": list(disc_outcome.newly_enabled_families),
                                "already_enabled_families": list(disc_outcome.already_enabled_families),
                                "rejected_families": list(disc_outcome.rejected_families),
                                "enabled_families": current_enabled_families,
                                "discovery_calls_used": current_discovery_calls,
                            },
                        )
                    elif rtc.tool_id == RUNTIME_READ_TOOL_OUTPUT_ACTION and pools is not None:
                        raw_ref = str(rtc.arguments.get("output_ref") or "").strip()
                        raw_off = rtc.arguments.get("offset", 0)
                        raw_lim = rtc.arguments.get("limit", DEFAULT_TOOL_OUTPUT_CHUNK_LIMIT)
                        raw_field_path = rtc.arguments.get("field_path")
                        raw_query = rtc.arguments.get("query")
                        rt_payload = read_tool_output_chunk(
                            pools=pools,
                            tenant_id=tenant_id,
                            task_id=task_id,
                            owner_user_id=owner_user_id,
                            output_ref=raw_ref,
                            offset=raw_off,
                            limit=raw_lim,
                            field_path=raw_field_path,
                            query=raw_query,
                        )
                        log_event(
                            _LOGGER,
                            logging.INFO,
                            "agent.tool_output.retrieved",
                            f"Retrieved stored tool output chunk ({rt_payload.get('status')})",
                            module="MOD-04",
                            task_id=task_id,
                            correlation_id=corr_id,
                            metadata={
                                "output_ref": raw_ref[:64],
                                "tool_id": rt_payload.get("tool_id"),
                                "provenance": rt_payload.get("provenance"),
                                "found": bool(rt_payload.get("found")),
                                "offset": rt_payload.get("offset", raw_off),
                                "limit": rt_payload.get("limit", raw_lim),
                                "field_path": rt_payload.get("field_path"),
                                "has_query": raw_query is not None,
                                "returned_chars": rt_payload.get("returned_chars", 0),
                                "total_chars": rt_payload.get("total_chars", 0),
                                "has_more": bool(rt_payload.get("has_more")),
                            },
                        )
                    else:
                        rt_payload = {
                            "status": "UNSUPPORTED_RUNTIME_ACTION",
                            "found": False,
                            "error": f"Unsupported runtime action {rtc.tool_id!r}.",
                        }
                    rt_provenance = (
                        str(rt_payload.get("provenance") or "untrusted_external")
                        if rtc.tool_id == RUNTIME_READ_TOOL_OUTPUT_ACTION and rt_payload.get("found")
                        else "internal_trusted"
                    )
                    messages_out.append(
                        ModelMessage(
                            role=ModelRole.TOOL,
                            content=json.dumps(rt_payload, ensure_ascii=False, separators=(",", ":")),
                            tool_call_id=rtc.call_id,
                            tool_name=rtc.tool_id,
                            provenance=rt_provenance,
                        ).to_dict()
                    )

                if not regular_calls:
                    return {
                        **base_updates,
                        "messages": messages_out,
                        "stored_output_refs": stored_output_refs,
                        "enabled_tool_families": current_enabled_families,
                        "tool_discovery_calls_used": current_discovery_calls,
                        "pending_tool_call": None,
                        "queued_tool_calls": [],
                        "pending_approval_id": None,
                        "pending_clarification": None,
                        "tool_retry_count": 0,
                        "next_route": "reason",
                    }

                new_seq = int(state.get("tool_step_seq") or 0) + 1
                first_tc = regular_calls[0].to_dict()
                queued = [tc.to_dict() for tc in regular_calls[1:]]
                pending_tool_call, next_route = _build_pending_tool_dispatch(
                    first_tc,
                    step_seq=new_seq,
                    tool_targets=tool_targets,
                    default_target=default_target,
                )
                return {
                    **base_updates,
                    "messages": messages_out,
                    "stored_output_refs": stored_output_refs,
                    "enabled_tool_families": current_enabled_families,
                    "tool_discovery_calls_used": current_discovery_calls,
                    "tool_step_seq": new_seq,
                    "pending_tool_call": pending_tool_call,
                    "queued_tool_calls": queued,
                    "pending_approval_id": None,
                    "tool_retry_count": 0,
                    "next_route": next_route,
                }

            if control_calls:
                choice_calls = [
                    tc for tc in control_calls if tc.tool_id == INTERACTION_REQUEST_CHOICE_ACTION
                ]
                unknown_control_calls = [
                    tc for tc in control_calls if tc.tool_id != INTERACTION_REQUEST_CHOICE_ACTION
                ]

                # Reject unsupported control actions, disallowed channels, exceeded caps, or >1 choice calls.
                if unknown_control_calls or not can_request_choice or len(choice_calls) != 1:
                    if unknown_control_calls:
                        reason = (
                            f"Unsupported runtime control action(s): "
                            f"{[tc.tool_id for tc in unknown_control_calls]}."
                        )
                        err_code = "UNSUPPORTED_CONTROL_ACTION"
                    elif not state.get("supports_interactive_choices"):
                        reason = (
                            "Current channel does not support interactive choices; "
                            "respond using normal text."
                        )
                        err_code = "INTERACTIVE_CHOICES_UNSUPPORTED"
                    elif interactions_used >= max_interactions:
                        reason = (
                            f"Maximum interactive choices per task reached ({max_interactions}); "
                            "continue or conclude using normal text."
                        )
                        err_code = "MAX_INTERACTIONS_REACHED"
                    else:
                        reason = "Only one interaction.request_choice call is allowed per step."
                        err_code = "REJECTED_MULTIPLE_CHOICES"

                    for tc in response.tool_calls:
                        if tc.tool_id.startswith(_RESERVED_CONTROL_ACTION_PREFIX):
                            body = {"status": err_code, "reason": reason}
                        else:
                            body = {
                                "status": "NOT_EXECUTED",
                                "reason": (
                                    "Batch rejected before dispatch due to invalid interaction "
                                    "control request. Sequence actions cleanly."
                                ),
                            }
                        messages_out.append(
                            ModelMessage(
                                role=ModelRole.TOOL,
                                content=json.dumps(body),
                                tool_call_id=tc.call_id,
                                tool_name=tc.tool_id,
                                provenance="internal_trusted",
                            ).to_dict()
                        )
                    return {
                        **base_updates,
                        "messages": messages_out,
                        "pending_tool_call": None,
                        "queued_tool_calls": [],
                        "pending_approval_id": None,
                        "pending_clarification": None,
                        "tool_retry_count": 0,
                        "next_route": "reason",
                    }

                choice_tc = choice_calls[0]

                # Mixed tool-call safety: classify all non-choice tools fail-closed via MOD-07.
                if regular_calls:
                    non_read_only_ids: list[str] = []
                    for tc in regular_calls:
                        tdef = tool_registry.get_tool_definition(tc.tool_id, include_disabled=False)
                        if tdef is None or tdef.sensitivity_tier != SensitivityTier.READ_ONLY:
                            non_read_only_ids.append(tc.tool_id)

                    if non_read_only_ids:
                        log_event(
                            _LOGGER,
                            logging.WARNING,
                            "agent.interaction.mixed_batch_rejected",
                            "Rejected mixed batch combining interaction.request_choice with non-read-only tools",
                            module="MOD-04",
                            task_id=task_id,
                            correlation_id=corr_id,
                            metadata={
                                "blocked_tool_ids": non_read_only_ids,
                                "regular_tool_count": len(regular_calls),
                            },
                        )
                        for tc in response.tool_calls:
                            if tc.tool_id == INTERACTION_REQUEST_CHOICE_ACTION:
                                body = {
                                    "status": "REJECTED_MIXED_BATCH",
                                    "reason": (
                                        "Cannot combine interaction.request_choice with write, "
                                        "sensitive, irreversible, or unknown tool calls in the "
                                        "same turn. Sequence user choice and side-effecting tool "
                                        "calls in separate steps."
                                    ),
                                    "blocked_tool_ids": non_read_only_ids,
                                }
                            else:
                                body = {
                                    "status": "NOT_EXECUTED",
                                    "reason": (
                                        "Mixed batch combining interaction.request_choice with "
                                        "non-read-only tool calls was rejected before dispatch. "
                                        "Sequence actions in separate steps."
                                    ),
                                }
                            messages_out.append(
                                ModelMessage(
                                    role=ModelRole.TOOL,
                                    content=json.dumps(body),
                                    tool_call_id=tc.call_id,
                                    tool_name=tc.tool_id,
                                    provenance="internal_trusted",
                                ).to_dict()
                            )
                        return {
                            **base_updates,
                            "messages": messages_out,
                            "pending_tool_call": None,
                            "queued_tool_calls": [],
                            "pending_approval_id": None,
                            "pending_clarification": None,
                            "tool_retry_count": 0,
                            "next_route": "reason",
                        }

                    # All regular tools in mixed batch are verified READ_ONLY: execute them first
                    # through MOD-08 and defer interaction.request_choice to the next reasoning step.
                    messages_out.append(
                        ModelMessage(
                            role=ModelRole.TOOL,
                            content=json.dumps(
                                {
                                    "status": "DEFERRED",
                                    "reason": (
                                        "Read-only tool calls are executing first; call "
                                        "interaction.request_choice on the next step after "
                                        "reviewing tool outputs."
                                    ),
                                }
                            ),
                            tool_call_id=choice_tc.call_id,
                            tool_name=choice_tc.tool_id,
                            provenance="internal_trusted",
                        ).to_dict()
                    )
                    new_seq = int(state.get("tool_step_seq") or 0) + 1
                    first_tc = regular_calls[0].to_dict()
                    queued = [tc.to_dict() for tc in regular_calls[1:]]
                    pending_tool_call, next_route = _build_pending_tool_dispatch(
                        first_tc,
                        step_seq=new_seq,
                        tool_targets=tool_targets,
                        default_target=default_target,
                    )
                    return {
                        **base_updates,
                        "messages": messages_out,
                        "tool_step_seq": new_seq,
                        "pending_tool_call": pending_tool_call,
                        "queued_tool_calls": queued,
                        "pending_approval_id": None,
                        "tool_retry_count": 0,
                        "next_route": next_route,
                    }

                # Pure single interaction.request_choice: validate & sanitize before MOD-03 suspension.
                normalized_choice, validation_err = validate_and_normalize_choice_request(
                    choice_tc.arguments
                )
                if validation_err is not None or normalized_choice is None:
                    messages_out.append(
                        ModelMessage(
                            role=ModelRole.TOOL,
                            content=json.dumps(
                                {
                                    "status": "INVALID_CHOICE_REQUEST",
                                    "error": validation_err or "Invalid choice request payload.",
                                }
                            ),
                            tool_call_id=choice_tc.call_id,
                            tool_name=choice_tc.tool_id,
                            provenance="internal_trusted",
                        ).to_dict()
                    )
                    return {
                        **base_updates,
                        "messages": messages_out,
                        "pending_tool_call": None,
                        "queued_tool_calls": [],
                        "pending_approval_id": None,
                        "pending_clarification": None,
                        "tool_retry_count": 0,
                        "next_route": "reason",
                    }

                return {
                    **base_updates,
                    "messages": messages_out,
                    "pending_tool_call": None,
                    "queued_tool_calls": [],
                    "pending_approval_id": None,
                    "pending_clarification": {
                        "logical_key": f"choice:{execution_id}:step-{new_steps}",
                        "prompt": normalized_choice,
                        "tool_call_id": choice_tc.call_id,
                        "tool_name": INTERACTION_REQUEST_CHOICE_ACTION,
                    },
                    "next_route": "clarify",
                }

            new_seq = int(state.get("tool_step_seq") or 0) + 1
            first_tc = response.tool_calls[0].to_dict()
            queued = [tc.to_dict() for tc in response.tool_calls[1:]]
            pending_tool_call, next_route = _build_pending_tool_dispatch(
                first_tc,
                step_seq=new_seq,
                tool_targets=tool_targets,
                default_target=default_target,
            )
            return {
                **base_updates,
                "messages": messages_out,
                "tool_step_seq": new_seq,
                "pending_tool_call": pending_tool_call,
                "queued_tool_calls": queued,
                "pending_approval_id": None,
                "tool_retry_count": 0,
                "next_route": next_route,
            }

        messages_out.append(
            ModelMessage(role=ModelRole.ASSISTANT, content=response.content).to_dict()
        )
        return {
            **base_updates,
            "messages": messages_out,
            "final_answer": response.content,
            "pending_tool_call": None,
            "queued_tool_calls": [],
            "pending_approval_id": None,
            "pending_clarification": None,
            "next_route": "verify_goal",
        }

    def _clarification_node(state: AgentRuntimeState, config: RunnableConfig) -> dict[str, Any]:
        cfg = config["configurable"]
        task_id = UUID(state["task_id"])
        worker_id = str(cfg["worker_id"])
        claim_epoch = int(cfg["claim_epoch"])
        corr_id = UUID(str(cfg["correlation_id"])) if cfg.get("correlation_id") else None
        clarif = dict(state.get("pending_clarification") or {})
        logical_key = str(clarif.get("logical_key") or f"clarify:{state['execution_id']}")
        prompt_payload = dict(clarif.get("prompt") or {"question": "Clarification needed"})
        expires_at = datetime.now(timezone.utc) + timedelta(seconds=clarification_ttl_secs)
        interaction_type = InteractionType(
            str(clarif.get("interaction_type") or InteractionType.CLARIFICATION.value)
        )
        waiting_reason = WaitingReason(
            str(clarif.get("waiting_reason") or WaitingReason.USER_CLARIFICATION.value)
        )

        _check_lease_alive(cfg)
        task_manager.prepare_suspension(
            task_id=task_id,
            worker_id=worker_id,
            claim_epoch=claim_epoch,
            logical_interaction_key=logical_key,
            interaction_type=interaction_type,
            waiting_reason=waiting_reason,
            prompt_payload=prompt_payload,
            expires_at=expires_at,
            correlation_id=corr_id,
        )

        resume_payload = interrupt(prompt_payload)
        _check_lease_alive(cfg)
        steps_executed = list(state.get("steps_executed") or [])
        steps_executed.append(
            "session_handoff_interrupt"
            if interaction_type == InteractionType.SESSION_HANDOFF
            else "clarification_interrupt"
        )
        messages_out = list(state.get("messages") or [])
        tool_call_id = clarif.get("tool_call_id")
        if tool_call_id is not None and str(tool_call_id).strip():
            observation = _resolve_choice_resume_observation(prompt_payload, resume_payload)
            messages_out.append(
                ModelMessage(
                    role=ModelRole.TOOL,
                    content=json.dumps(observation),
                    tool_call_id=str(tool_call_id),
                    tool_name=str(clarif.get("tool_name") or INTERACTION_REQUEST_CHOICE_ACTION),
                    provenance="user_interaction",
                ).to_dict()
            )
        elif interaction_type == InteractionType.SESSION_HANDOFF:
            handoff_obs = _resolve_choice_resume_observation(prompt_payload, resume_payload)
            messages_out.append(
                ModelMessage(
                    role=ModelRole.USER,
                    content=(
                        f"Human takeover completed ({json.dumps(handoff_obs, default=str)}). "
                        "If the user completed the barrier, re-check the current browser page before continuing; "
                        "if cancelled, stop without retrying the blocked action."
                    ),
                ).to_dict()
            )
        else:
            answer_text = (
                resume_payload.get("answer")
                if isinstance(resume_payload, Mapping) and "answer" in resume_payload
                else json.dumps(resume_payload, default=str)
            )
            messages_out.append(
                ModelMessage(
                    role=ModelRole.USER,
                    content=f"User clarification response: {answer_text}",
                ).to_dict()
            )
        return {
            "messages": messages_out,
            "pending_clarification": None,
            "interactions_used": int(state.get("interactions_used") or 0) + 1,
            "elapsed_execution_seconds": _compute_elapsed(state, cfg),
            "next_route": "reason",
            "steps_executed": steps_executed,
        }

    def _approval_node(state: AgentRuntimeState, config: RunnableConfig) -> dict[str, Any]:
        cfg = config["configurable"]
        task_id = UUID(state["task_id"])
        owner_user_id = UUID(state["owner_user_id"])
        worker_id = str(cfg["worker_id"])
        claim_epoch = int(cfg["claim_epoch"])
        corr_id = UUID(str(cfg["correlation_id"])) if cfg.get("correlation_id") else None
        pending = dict(state.get("pending_tool_call") or {})
        tool_id = str(pending["tool_id"])
        arguments = dict(pending.get("arguments") or {})
        target_res = str(pending.get("target_resource") or "default")
        logical_step_id = str(pending["logical_step_id"])
        logical_key = f"approve:{state['execution_id']}:{logical_step_id}"

        tool_def = tool_registry.get_tool_definition(tool_id, include_disabled=False)
        if tool_def is None:
            messages_out = list(state.get("messages") or [])
            messages_out.append(
                ModelMessage(
                    role=ModelRole.TOOL,
                    content=json.dumps({"error": "UNKNOWN_OR_DISABLED_TOOL", "tool_id": tool_id}),
                    tool_call_id=str(pending["call_id"]),
                    tool_name=tool_id,
                    provenance="internal_trusted",
                ).to_dict()
            )
            return _drain_next_queued_tool_or_reason(
                state,
                cfg,
                messages_out=messages_out,
                steps_executed=list(state.get("steps_executed") or []),
            )

        canonical_target = format_ref("resource", target_res)
        action_preview: dict[str, Any] | None = None
        bound_arguments: dict[str, Any] = dict(arguments)

        # On LangGraph interrupt resume, reuse the exact preview & bound_arguments already persisted
        # in PostgreSQL so a target mutation between preview and approval is caught at execution time
        # instead of silently re-fingerprinting the mutated target.
        existing_inter = task_manager.get_interaction_by_logical_key(
            task_id=task_id,
            logical_interaction_key=logical_key,
        )
        if existing_inter is not None and isinstance(existing_inter.prompt_payload, Mapping):
            persisted_preview = existing_inter.prompt_payload.get("action_preview")
            persisted_bound = existing_inter.prompt_payload.get("bound_arguments")
            if isinstance(persisted_preview, Mapping):
                action_preview = dict(persisted_preview)
            if isinstance(persisted_bound, Mapping):
                bound_arguments = dict(persisted_bound)
        elif gateway.has_preview_provider(tool_def.tool_id):
            preview_intent = ToolCallIntent(
                tenant_id=UUID(state["tenant_id"]),
                actor_user_id=owner_user_id,
                agent_id=state["agent_id"],
                instance_id=state["instance_id"],
                task_id=task_id,
                execution_id=UUID(state["execution_id"]),
                logical_step_id=logical_step_id,
                tool_id=tool_def.tool_id,
                arguments=arguments,
                target_resource=target_res,
                worker_id=worker_id,
                claim_epoch=claim_epoch,
                correlation_id=corr_id,
            )
            try:
                preview_res = gateway.prepare_approval_preview(preview_intent)
            except (
                AuthorizationDeniedError,
                AuthorizationUnavailableError,
                InvalidToolArgumentsError,
                UnknownOrDisabledToolError,
                TerminalToolError,
                SafeRetryableToolError,
            ) as exc:
                messages_out = list(state.get("messages") or [])
                messages_out.append(
                    ModelMessage(
                        role=ModelRole.TOOL,
                        content=json.dumps(
                            {
                                "error": getattr(exc, "error_code", type(exc).__name__),
                                "tool_id": tool_def.tool_id,
                                "detail": str(exc),
                                "preview_failed": True,
                            }
                        ),
                        tool_call_id=str(pending["call_id"]),
                        tool_name=tool_def.tool_id,
                        provenance="internal_trusted",
                    ).to_dict()
                )
                return _drain_next_queued_tool_or_reason(
                    state,
                    cfg,
                    messages_out=messages_out,
                    steps_executed=list(state.get("steps_executed") or []),
                )
            if isinstance(preview_res, Mapping):
                if isinstance(preview_res.get("preview"), Mapping):
                    action_preview = dict(preview_res["preview"])
                if isinstance(preview_res.get("bound_arguments"), Mapping):
                    bound_arguments = dict(preview_res["bound_arguments"])

        sanitized_args = redact_audit_details(bound_arguments)
        args_preview = json.dumps(sanitized_args, sort_keys=True, default=str)
        if len(args_preview) > 500:
            args_preview = args_preview[:497] + "..."
        if action_preview is not None:
            op_label = str(action_preview.get("operation_label") or tool_def.display_name or tool_def.tool_id)
            src_disp = str(action_preview.get("source_display_path") or "")
            dst_disp = str(action_preview.get("target_display_path") or "")
            summary_lines = [f"Please confirm **{op_label}**:"]
            if action_preview.get("name"):
                summary_lines.append(f"- **Name:** `{action_preview['name']}`")
            if src_disp:
                summary_lines.append(f"- **Path:** `{src_disp}`")
            if dst_disp:
                summary_lines.append(f"- **Destination:** `{dst_disp}`")
            if action_preview.get("entry_type"):
                summary_lines.append(f"- **Type:** {action_preview['entry_type']}")
            if action_preview.get("size_human"):
                size_detail = f"{action_preview['size_human']} ({int(action_preview.get('size_bytes') or 0):,} bytes)"
                if action_preview.get("entry_type") == "directory":
                    item_cnt = int(action_preview.get("estimated_item_count") or 0)
                    trunc_note = "+" if action_preview.get("scan_truncated") else ""
                    size_detail = f"{item_cnt}{trunc_note} item(s), {size_detail}"
                summary_lines.append(f"- **Size:** {size_detail}")
            if action_preview.get("modified_at"):
                summary_lines.append(f"- **Modified:** `{action_preview['modified_at']}`")
            raw_warnings = action_preview.get("warnings")
            if isinstance(raw_warnings, list) and raw_warnings:
                summary_lines.append("- **Warnings:** " + " ".join(str(w) for w in raw_warnings[:4]))
            prompt_summary = "\n".join(summary_lines)
            approve_label = "Confirm"
            reject_label = "Cancel"
            title_text = f"Confirm Action: {op_label}"
        else:
            prompt_summary = (
                f"Approve executing `{tool_def.tool_id}@{tool_def.tool_version}` "
                f"({tool_def.sensitivity_tier.value}) on `{canonical_target}`?\n"
                f"Arguments: `{args_preview}`"
            )
            approve_label = "Approve"
            reject_label = "Reject"
            title_text = f"Approval Required: {tool_def.display_name or tool_def.tool_id}"

        prompt_payload: dict[str, Any] = {
            "presentation_kind": PresentationKind.APPROVAL.value,
            "title": title_text,
            "prompt": prompt_summary,
            "tool_id": tool_def.tool_id,
            "tool_version": tool_def.tool_version,
            "sensitivity_tier": tool_def.sensitivity_tier.value,
            "target_resource": canonical_target,
            "logical_step_id": logical_step_id,
            "arguments": sanitized_args,
            "options": [
                {
                    "option_id": "approve",
                    "label": approve_label,
                    "decision": "APPROVE",
                    "style": "primary",
                },
                {
                    "option_id": "reject",
                    "label": reject_label,
                    "decision": "REJECT",
                    "style": "danger",
                },
            ],
        }
        if action_preview is not None:
            prompt_payload["action_preview"] = action_preview
            prompt_payload["bound_arguments"] = bound_arguments
        _check_lease_alive(cfg)
        prep = task_manager.prepare_suspension(
            task_id=task_id,
            worker_id=worker_id,
            claim_epoch=claim_epoch,
            logical_interaction_key=logical_key,
            interaction_type=InteractionType.APPROVAL,
            waiting_reason=WaitingReason.APPROVAL_REQUIRED,
            prompt_payload=prompt_payload,
            approval_spec=ApprovalSpec(
                user_id=format_ref("user", str(owner_user_id)),
                tool_id=tool_def.tool_id,
                tool_version=tool_def.tool_version,
                target_resource=format_ref("resource", target_res),
                arguments=bound_arguments,
                automation_generation=cfg.get("automation_generation"),
            ),
            correlation_id=corr_id,
        )

        resume_payload = interrupt(prompt_payload)
        _check_lease_alive(cfg)
        steps_executed = list(state.get("steps_executed") or [])
        steps_executed.append("approval_interrupt")

        decision = ""
        if isinstance(resume_payload, Mapping) and resume_payload.get("decision") is not None:
            decision = str(resume_payload["decision"]).upper()
        elif cfg.get("approved_approval_id") or (prep.approval and prep.approval.status == "APPROVED"):
            decision = "APPROVE"
        else:
            decision = "REJECT"

        if decision == "APPROVE":
            resolved_approval_id = (
                str(prep.approval.approval_id)
                if prep.approval is not None
                else str(cfg.get("approved_approval_id") or "")
            )
            updated_pending = dict(pending)
            updated_pending["arguments"] = bound_arguments
            return {
                "pending_tool_call": updated_pending,
                "pending_approval_id": resolved_approval_id or None,
                "next_route": "execute_tool",
                "steps_executed": steps_executed,
            }

        messages_out = list(state.get("messages") or [])
        messages_out.append(
            ModelMessage(
                role=ModelRole.TOOL,
                content=json.dumps(
                    {
                        "approved": False,
                        "decision": "REJECT",
                        "tool_id": tool_def.tool_id,
                        "message": "User explicitly rejected executing this action.",
                    }
                ),
                tool_call_id=str(pending["call_id"]),
                tool_name=tool_def.tool_id,
                provenance="internal_trusted",
            ).to_dict()
        )
        return _drain_next_queued_tool_or_reason(
            state,
            cfg,
            messages_out=messages_out,
            steps_executed=steps_executed,
        )

    def _execute_tool_node(state: AgentRuntimeState, config: RunnableConfig) -> dict[str, Any]:
        cfg = config["configurable"]
        task_id = UUID(state["task_id"])
        tenant_id = UUID(state["tenant_id"])
        owner_user_id = UUID(state["owner_user_id"])
        execution_id = UUID(state["execution_id"])
        worker_id = str(cfg["worker_id"])
        claim_epoch = int(cfg["claim_epoch"])
        corr_id = UUID(str(cfg["correlation_id"])) if cfg.get("correlation_id") else None
        resume_token_raw = cfg.get("resume_token_id")
        resume_token_id = UUID(str(resume_token_raw)) if resume_token_raw else None

        budget = TaskBudget.from_dict(state["budget"])
        elapsed = _compute_elapsed(state, cfg)
        steps_executed = list(state.get("steps_executed") or [])
        steps_executed.append("execute_tool")

        _check_lease_alive(cfg)
        snapshot = task_state.get_task_snapshot(task_id)
        _assert_snapshot_claim_ownership(snapshot, task_id=task_id, cfg=cfg)
        if (
            snapshot is None
            or snapshot.cancellation_requested
            or snapshot.status in TERMINAL_TASK_STATUSES
        ):
            return {
                "halt_reason": "TASK_CANCELLED",
                "halt_message": "Task cancellation requested before tool execution",
                "elapsed_execution_seconds": elapsed,
                "next_route": "stop",
                "steps_executed": steps_executed,
            }

        if elapsed >= budget.max_execution_seconds:
            return {
                "halt_reason": "BUDGET_EXCEEDED_TIME",
                "halt_message": (
                    f"Exceeded maximum execution duration ({elapsed:.3f}s >= "
                    f"{budget.max_execution_seconds:.3f}s)"
                ),
                "elapsed_execution_seconds": elapsed,
                "next_route": "stop",
                "steps_executed": steps_executed,
            }

        pending = dict(state.get("pending_tool_call") or {})
        tool_id = str(pending["tool_id"])
        call_id = str(pending["call_id"])
        logical_step_id = str(pending["logical_step_id"])
        arguments = dict(pending.get("arguments") or {})
        target_res = str(pending.get("target_resource") or "default")
        approval_raw = state.get("pending_approval_id") or cfg.get("approved_approval_id")
        approval_id = UUID(str(approval_raw)) if approval_raw else None
        retry_count = int(state.get("tool_retry_count") or 0)

        messages_out = list(state.get("messages") or [])

        # Defense-in-depth: reserved runtime control actions must never be forwarded to MOD-08.
        if tool_id.startswith(_RESERVED_CONTROL_ACTION_PREFIX):
            messages_out.append(
                ModelMessage(
                    role=ModelRole.TOOL,
                    content=json.dumps(
                        {
                            "error": "CONTROL_ACTION_NOT_EXECUTABLE_IN_GATEWAY",
                            "tool_id": tool_id,
                        }
                    ),
                    tool_call_id=call_id,
                    tool_name=tool_id,
                    provenance="internal_trusted",
                ).to_dict()
            )
            return _drain_next_queued_tool_or_reason(
                state,
                cfg,
                messages_out=messages_out,
                steps_executed=steps_executed,
            )

        # M6.4 / M7 Stage 2B lifecycle guard: block memory write/forget tools unless explicitly
        # enabled via ORBI_MEMORY_CURATION_ENABLED (requiring hardened standalone interactions).
        if (not allow_memory_curation_tools) and tool_id in _DEFERRED_RUNTIME_MEMORY_WRITE_TOOLS:
            log_event(
                _LOGGER,
                logging.WARNING,
                "agent.tool.deferred_memory_write_blocked",
                f"Blocked deferred runtime execution of {tool_id!r}",
                module="MOD-04",
                task_id=task_id,
                correlation_id=corr_id,
                metadata={"tool_id": tool_id, "logical_step_id": logical_step_id},
            )
            messages_out.append(
                ModelMessage(
                    role=ModelRole.TOOL,
                    content=json.dumps(
                        {
                            "error": "TOOL_DEFERRED_IN_RUNTIME",
                            "error_code": "MEMORY_WRITE_TOOL_DEFERRED",
                            "tool_id": tool_id,
                            "detail": (
                                f"{tool_id} is deferred in the M6.4 agent runtime pending "
                                "bound LangGraph clarification/confirmation lifecycle integration."
                            ),
                        }
                    ),
                    tool_call_id=call_id,
                    tool_name=tool_id,
                    provenance="internal_trusted",
                ).to_dict()
            )
            return _drain_next_queued_tool_or_reason(
                state,
                cfg,
                messages_out=messages_out,
                steps_executed=steps_executed,
            )

        # Verification Loop V1.2: Never re-execute a non-idempotent write tool whose prior
        # execution in this task returned an ambiguous/failed verification verdict.
        blocked_non_idemp = list(state.get("blocked_non_idempotent_tools") or [])
        if tool_id in blocked_non_idemp:
            log_event(
                _LOGGER,
                logging.WARNING,
                "agent.verification.non_idempotent_retry_blocked",
                f"Blocked automatic retry of non-idempotent tool {tool_id!r} after ambiguous verification",
                module="MOD-04",
                task_id=task_id,
                correlation_id=corr_id,
                metadata={"tool_id": tool_id, "logical_step_id": logical_step_id},
            )
            if corr_id is not None:
                audit_service.record_event(
                    correlation_id=corr_id,
                    tenant_id=tenant_id,
                    task_id=task_id,
                    event_type="NON_IDEMPOTENT_AMBIGUOUS_RETRY_BLOCKED",
                    actor=worker_id,
                    outcome=AuditOutcome.DENIED,
                    details={"tool_id": tool_id, "logical_step_id": logical_step_id},
                )
            messages_out.append(
                ModelMessage(
                    role=ModelRole.TOOL,
                    content=json.dumps(
                        {
                            "error": "NON_IDEMPOTENT_AMBIGUOUS_RETRY_BLOCKED",
                            "tool_id": tool_id,
                            "detail": (
                                f"Tool {tool_id!r} is non-idempotent and already executed with an "
                                "ambiguous or failed postcondition verification. Re-executing it "
                                "automatically is prohibited to prevent duplicate side effects."
                            ),
                        }
                    ),
                    tool_call_id=call_id,
                    tool_name=tool_id,
                    provenance="internal_trusted",
                ).to_dict()
            )
            return _drain_next_queued_tool_or_reason(
                state,
                cfg,
                messages_out=messages_out,
                steps_executed=steps_executed,
            )

        intent = ToolCallIntent(
            tenant_id=tenant_id,
            actor_user_id=owner_user_id,
            agent_id=state["agent_id"],
            instance_id=state["instance_id"],
            task_id=task_id,
            execution_id=execution_id,
            logical_step_id=logical_step_id,
            tool_id=tool_id,
            arguments=arguments,
            target_resource=target_res,
            worker_id=worker_id,
            claim_epoch=claim_epoch,
            correlation_id=corr_id,
            resume_token_id=resume_token_id,
            approval_id=approval_id,
        )

        try:
            result = gateway.execute_tool_intent(intent)
        except StaleClaimEpochFencedError:
            raise
        except TaskCancelledOrNotRunnableError as exc:
            return {
                "halt_reason": "TASK_CANCELLED",
                "halt_message": str(exc),
                "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                "next_route": "stop",
                "steps_executed": steps_executed,
            }
        except TaskNotRunnableError as exc:
            return {
                "halt_reason": "TASK_NOT_RUNNABLE",
                "halt_message": str(exc),
                "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                "next_route": "stop",
                "steps_executed": steps_executed,
            }
        except AuthorizationUnavailableError as exc:
            return {
                "halt_reason": "AUTHORIZATION_UNAVAILABLE",
                "halt_message": str(exc),
                "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                "next_route": "stop",
                "steps_executed": steps_executed,
            }
        except UncertainExecutionEscalationError as exc:
            return {
                "halt_reason": "UNCERTAIN_EXECUTION_ESCALATED",
                "halt_message": (
                    f"{exc} (receipt_id={exc.receipt_id}, "
                    f"action_idempotency_key={exc.action_idempotency_key})"
                ),
                "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                "next_route": "stop",
                "steps_executed": steps_executed,
            }
        except ApprovalInvalidatedError as exc:
            messages_out.append(
                ModelMessage(
                    role=ModelRole.TOOL,
                    content=json.dumps(
                        {
                            "error": "APPROVAL_INVALIDATED",
                            "reason": exc.reason,
                            "detail": str(exc),
                        }
                    ),
                    tool_call_id=call_id,
                    tool_name=tool_id,
                    provenance="internal_trusted",
                ).to_dict()
            )
            return _drain_next_queued_tool_or_reason(
                state,
                cfg,
                messages_out=messages_out,
                steps_executed=steps_executed,
            )
        except ApprovalRequiredError as exc:
            if (
                allow_approval_interrupts
                and tool_registry.get_tool_definition(tool_id, include_disabled=False)
                is not None
            ):
                return {
                    "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                    "next_route": "approval",
                    "steps_executed": steps_executed,
                }
            messages_out.append(
                ModelMessage(
                    role=ModelRole.TOOL,
                    content=json.dumps(
                        {
                            "error": "APPROVAL_REQUIRED",
                            "detail": str(exc),
                            "guidance": (
                                "Human approval is required for this sensitive action, but "
                                "interactive sensitive-tool approvals are currently disabled "
                                "(ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS=false). Do NOT substitute "
                                "another tool or claim the action succeeded; explain clearly to the "
                                "user that sensitive tool approvals must be enabled."
                            ),
                        }
                    ),
                    tool_call_id=call_id,
                    tool_name=tool_id,
                    provenance="internal_trusted",
                ).to_dict()
            )
            return _drain_next_queued_tool_or_reason(
                state,
                cfg,
                messages_out=messages_out,
                steps_executed=steps_executed,
            )
        except SafeRetryableToolError as exc:
            if retry_count < budget.max_safe_tool_retries:
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "agent.tool.retry_scheduled",
                    f"Scheduled safe retry for tool {tool_id!r}",
                    module="MOD-04",
                    task_id=task_id,
                    correlation_id=corr_id,
                    metadata={
                        "tool_id": tool_id,
                        "logical_step_id": logical_step_id,
                        "retry_attempt": retry_count + 1,
                        "error_code": exc.error_code,
                    },
                )
                if corr_id is not None:
                    audit_service.record_event(
                        correlation_id=corr_id,
                        tenant_id=tenant_id,
                        task_id=task_id,
                        event_type="agent.tool.safe_retry_scheduled",
                        actor=worker_id,
                        outcome=AuditOutcome.INFO,
                        details={
                            "tool_id": tool_id,
                            "logical_step_id": logical_step_id,
                            "retry_attempt": retry_count + 1,
                            "error_code": exc.error_code,
                        },
                    )
                return {
                    "tool_retry_count": retry_count + 1,
                    "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                    "next_route": "execute_tool",
                    "steps_executed": steps_executed,
                }
            log_event(
                _LOGGER,
                logging.WARNING,
                "agent.tool.failed",
                f"Tool {tool_id!r} exhausted safe retries ({exc.error_code})",
                module="MOD-04",
                task_id=task_id,
                correlation_id=corr_id,
                metadata={
                    "tool_id": tool_id,
                    "logical_step_id": logical_step_id,
                    "error_type": type(exc).__name__,
                    "error_code": exc.error_code,
                    "retry_exhausted": True,
                },
            )
            if tool_id == _MEMORY_SEARCH_TOOL_ID and exc.error_code in (
                "MEMORY_AUTHZ_UNAVAILABLE",
                "MEMORY_AUTHZ_DENIED",
            ):
                assembled_err = mem_assembler.assemble_authz_error(
                    error_code=exc.error_code,
                    detail=str(exc),
                    retry_exhausted=True,
                )
                tool_err_content = assembled_err.serialized_text
            else:
                tool_err_content = json.dumps(
                    {
                        "error": exc.error_code,
                        "retry_exhausted": True,
                        "detail": str(exc),
                    }
                )
            messages_out.append(
                ModelMessage(
                    role=ModelRole.TOOL,
                    content=tool_err_content,
                    tool_call_id=call_id,
                    tool_name=tool_id,
                    provenance="internal_trusted",
                ).to_dict()
            )
            return _drain_next_queued_tool_or_reason(
                state,
                cfg,
                messages_out=messages_out,
                steps_executed=steps_executed,
            )
        except (
            UnknownOrDisabledToolError,
            InvalidToolArgumentsError,
            AuthorizationDeniedError,
            TerminalToolError,
        ) as exc:
            err_code = getattr(exc, "error_code", None)
            log_event(
                _LOGGER,
                logging.WARNING,
                "agent.tool.failed",
                f"Tool {tool_id!r} returned error to model ({type(exc).__name__})",
                module="MOD-04",
                task_id=task_id,
                correlation_id=corr_id,
                metadata={
                    "tool_id": tool_id,
                    "logical_step_id": logical_step_id,
                    "error_type": type(exc).__name__,
                    "error_code": err_code,
                },
            )
            if tool_id == _MEMORY_SEARCH_TOOL_ID and (
                isinstance(exc, AuthorizationDeniedError)
                or err_code in ("MEMORY_AUTHZ_DENIED", "MEMORY_AUTHZ_UNAVAILABLE")
            ):
                assembled_err = mem_assembler.assemble_authz_error(
                    error_code=str(err_code or "MEMORY_AUTHZ_DENIED"),
                    detail=str(exc),
                    retry_exhausted=False,
                )
                err_content = assembled_err.serialized_text
            else:
                err_payload: dict[str, Any] = {
                    "error": type(exc).__name__,
                    "detail": str(exc),
                }
                if err_code is not None:
                    err_payload["error_code"] = str(err_code)
                err_content = json.dumps(err_payload)
            messages_out.append(
                ModelMessage(
                    role=ModelRole.TOOL,
                    content=err_content,
                    tool_call_id=call_id,
                    tool_name=tool_id,
                    provenance="internal_trusted",
                ).to_dict()
            )
            return _drain_next_queued_tool_or_reason(
                state,
                cfg,
                messages_out=messages_out,
                steps_executed=steps_executed,
            )

        observed_output: Any = result.output
        stored_output_refs = list(state.get("stored_output_refs") or [])
        tool_output_refs_by_call_id = dict(state.get("tool_output_refs_by_call_id") or {})
        receipt_ref_str = str(result.receipt_id)
        tool_output_refs_by_call_id[call_id] = receipt_ref_str

        if result.tool_id == _MEMORY_SEARCH_TOOL_ID and isinstance(result.output, Mapping):
            assembled = mem_assembler.assemble_from_search_output(result.output)
            observed_output = assembled.payload
            tool_msg_content = assembled.serialized_text
            log_event(
                _LOGGER,
                logging.INFO,
                "memory.context.assembled",
                f"Assembled bounded memory context ({assembled.status.value})",
                module="MOD-04",
                task_id=task_id,
                correlation_id=corr_id,
                metadata={
                    "status": assembled.status.value,
                    "included_count": assembled.included_count,
                    "omitted_count": assembled.omitted_count,
                    "dropped_unsafe_count": assembled.dropped_unsafe_count,
                    "truncated": assembled.truncated,
                    "degraded": assembled.degraded,
                    "degraded_branches": list(assembled.degraded_branches),
                    "char_count": assembled.char_count,
                    "approx_tokens": assembled.approx_tokens,
                },
            )
        else:
            formatted_out = format_tool_output_for_model(
                result.output,
                receipt_id=result.receipt_id,
                tool_id=result.tool_id,
                inline_max_chars=tool_output_inline_max_chars,
            )
            tool_msg_content = formatted_out.content
            if formatted_out.is_preview:
                if receipt_ref_str not in stored_output_refs:
                    stored_output_refs.append(receipt_ref_str)
                log_event(
                    _LOGGER,
                    logging.INFO,
                    "agent.tool_output.previewed",
                    f"Returned bounded preview for large tool output ({result.tool_id})",
                    module="MOD-04",
                    task_id=task_id,
                    correlation_id=corr_id,
                    metadata={
                        "tool_id": result.tool_id,
                        "output_ref": receipt_ref_str,
                        "total_chars": formatted_out.total_chars,
                        "preview_chars": formatted_out.preview_chars,
                        "omitted_chars": formatted_out.omitted_chars,
                    },
                )

        tool_result_summary = {
            "receipt_id": str(result.receipt_id),
            "action_idempotency_key": result.action_idempotency_key,
            "tool_id": result.tool_id,
            "tool_version": result.tool_version,
            "provenance": result.provenance.value,
            "output": observed_output,
            "replayed_from_receipt": result.replayed_from_receipt,
            "cancelled_after_external_commit": result.cancelled_after_external_commit,
        }
        raw_ws_exec = state.get("task_working_state")
        current_ws = (
            TaskWorkingState.from_dict(raw_ws_exec)
            if isinstance(raw_ws_exec, Mapping)
            else TaskWorkingState(
                task_id=str(task_id),
                execution_id=str(execution_id),
                goal=str(state.get("goal") or ""),
            )
        )
        step_handles, step_summary = extract_handles_and_summary(result.output)
        updated_ws = current_ws.with_completed_step(
            CompletedStepProjection(
                receipt_id=str(result.receipt_id),
                logical_step_id=logical_step_id,
                tool_id=result.tool_id,
                tool_version=result.tool_version,
                status=result.status.value,
                receipt_kind=result.receipt_kind.value,
                provenance=result.provenance.value,
                output_pruned=False,
                key_handles=step_handles,
                outcome_summary=step_summary,
            )
        )
        updated_ws_dict = updated_ws.to_dict()
        updated_enabled_families = sorted(
            {
                *(str(f).strip().lower() for f in (state.get("enabled_tool_families") or ())),
                extract_tool_family(result.tool_id),
            }
        )
        if result.cancelled_after_external_commit:
            return {
                "last_tool_result": tool_result_summary,
                "pending_tool_call": None,
                "queued_tool_calls": [],
                "pending_approval_id": None,
                "tool_retry_count": 0,
                "halt_reason": "CANCELLED_AFTER_EXTERNAL_COMMIT",
                "halt_message": "Task was cancelled concurrently during external tool dispatch",
                "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                "next_route": "stop",
                "steps_executed": steps_executed,
            }

        executed_tool_def = tool_registry.get_tool_definition(
            result.tool_id,
            version=result.tool_version,
            include_disabled=True,
        )
        verif_spec = (
            executed_tool_def.verification_spec if executed_tool_def is not None else None
        )
        if verif_spec is not None and verif_spec.policy != VerificationPolicy.NONE:
            return {
                "messages": messages_out,
                "last_tool_result": tool_result_summary,
                "stored_output_refs": stored_output_refs,
                "tool_output_refs_by_call_id": tool_output_refs_by_call_id,
                "task_working_state": updated_ws_dict,
                "enabled_tool_families": updated_enabled_families,
                "pending_step_verification": {
                    "call_id": call_id,
                    "logical_step_id": logical_step_id,
                    "tool_id": result.tool_id,
                    "tool_version": result.tool_version,
                    "target_resource": target_res,
                    "action_arguments": arguments,
                    "action_output": observed_output,
                    "tool_msg_content": tool_msg_content,
                    "action_receipt_id": str(result.receipt_id),
                    "action_idempotency_key": result.action_idempotency_key,
                    "provider_reference_id": result.provider_reference_id,
                    "provenance": result.provenance.value,
                },
                "pending_approval_id": None,
                "tool_retry_count": 0,
                "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                "next_route": "verify_step",
                "steps_executed": steps_executed,
            }

        messages_out.append(
            ModelMessage(
                role=ModelRole.TOOL,
                content=tool_msg_content,
                tool_call_id=call_id,
                tool_name=result.tool_id,
                provenance=result.provenance.value,
            ).to_dict()
        )

        # Safe-stop human takeover pause (e.g. CAPTCHA or authentication wall from MOD-13).
        if (
            isinstance(observed_output, Mapping)
            and observed_output.get("human_takeover_required") is True
        ):
            barrier = (
                dict(observed_output.get("barrier") or {})
                if isinstance(observed_output.get("barrier"), Mapping)
                else {}
            )
            barrier_kind = str(barrier.get("kind") or "HUMAN_VERIFICATION")
            barrier_reason = str(
                barrier.get("reason")
                or "Human verification or authentication is required before continuing."
            )
            barrier_url = str(barrier.get("url") or observed_output.get("url") or "")
            # Abort any remaining queued tool calls in this batch so the agent never acts past a barrier.
            for skipped_tc in list(state.get("queued_tool_calls") or []):
                messages_out.append(
                    ModelMessage(
                        role=ModelRole.TOOL,
                        content=json.dumps(
                            {
                                "status": "PAUSED_FOR_HUMAN_TAKEOVER",
                                "executed": False,
                                "reason": barrier_reason,
                            }
                        ),
                        tool_call_id=str(skipped_tc["call_id"]),
                        tool_name=str(skipped_tc["tool_id"]),
                        provenance="internal_trusted",
                    ).to_dict()
                )
            prompt_lines = [barrier_reason]
            if barrier_url:
                prompt_lines.append(f"Page: {barrier_url}")
            prompt_lines.append(
                "Please complete this step manually, then select Resume to continue or Cancel to stop."
            )
            return {
                "messages": messages_out,
                "last_tool_result": tool_result_summary,
                "pending_tool_call": None,
                "queued_tool_calls": [],
                "pending_approval_id": None,
                "tool_retry_count": 0,
                "pending_clarification": {
                    "logical_key": f"handoff:{execution_id}:{logical_step_id}",
                    "interaction_type": InteractionType.SESSION_HANDOFF.value,
                    "waiting_reason": WaitingReason.SESSION_HANDOFF.value,
                    "prompt": {
                        "presentation_kind": PresentationKind.CONFIRMATION.value,
                        "title": f"Human Takeover Required ({barrier_kind})",
                        "prompt": "\n".join(prompt_lines),
                        "barrier": barrier,
                        "options": [
                            {
                                "option_id": "resume",
                                "label": "I completed it — Resume",
                                "value": "resume",
                                "style": "primary",
                            },
                            {
                                "option_id": "cancel",
                                "label": "Cancel",
                                "value": "cancel",
                                "style": "danger",
                            },
                        ],
                    },
                },
                "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                "next_route": "clarify",
                "steps_executed": steps_executed,
            }

        return _drain_next_queued_tool_or_reason(
            state,
            cfg,
            messages_out=messages_out,
            steps_executed=steps_executed,
            extra={
                "last_tool_result": tool_result_summary,
                "stored_output_refs": stored_output_refs,
                "tool_output_refs_by_call_id": tool_output_refs_by_call_id,
                "task_working_state": updated_ws_dict,
                "enabled_tool_families": updated_enabled_families,
            },
        )

    def _verify_step_node(state: AgentRuntimeState, config: RunnableConfig) -> dict[str, Any]:
        cfg = config["configurable"]
        task_id = UUID(state["task_id"])
        tenant_id = UUID(state["tenant_id"])
        owner_user_id = UUID(state["owner_user_id"])
        execution_id = UUID(state["execution_id"])
        worker_id = str(cfg["worker_id"])
        claim_epoch = int(cfg["claim_epoch"])
        corr_id = UUID(str(cfg["correlation_id"])) if cfg.get("correlation_id") else uuid4()
        resume_token_raw = cfg.get("resume_token_id")
        resume_token_id = UUID(str(resume_token_raw)) if resume_token_raw else None

        budget = TaskBudget.from_dict(state["budget"])
        elapsed = _compute_elapsed(state, cfg)
        steps_executed = list(state.get("steps_executed") or [])
        steps_executed.append("verify_step")
        _check_lease_alive(cfg)

        pending_verif = dict(state.get("pending_step_verification") or {})
        call_id = str(pending_verif["call_id"])
        logical_step_id = str(pending_verif["logical_step_id"])
        tool_id = str(pending_verif["tool_id"])
        tool_version = str(pending_verif["tool_version"])
        target_res = str(pending_verif.get("target_resource") or "default")
        action_args = dict(pending_verif.get("action_arguments") or {})
        raw_action_output = pending_verif.get("action_output")
        action_output_dict: dict[str, Any] = (
            dict(raw_action_output)
            if isinstance(raw_action_output, Mapping)
            else {"value": raw_action_output}
        )
        tool_msg_content = str(pending_verif.get("tool_msg_content") or "{}")
        action_receipt_id = UUID(str(pending_verif["action_receipt_id"]))
        provider_ref = pending_verif.get("provider_reference_id")
        provenance_str = str(pending_verif.get("provenance") or "internal_trusted")

        action_tool = tool_registry.get_tool_definition(
            tool_id,
            version=tool_version,
            include_disabled=True,
        )
        spec = action_tool.verification_spec if action_tool is not None else None
        if action_tool is None or spec is None or spec.policy == VerificationPolicy.NONE:
            messages_out = list(state.get("messages") or [])
            messages_out.append(
                ModelMessage(
                    role=ModelRole.TOOL,
                    content=tool_msg_content,
                    tool_call_id=call_id,
                    tool_name=tool_id,
                    provenance=provenance_str,
                ).to_dict()
            )
            return _drain_next_queued_tool_or_reason(
                state,
                cfg,
                messages_out=messages_out,
                steps_executed=steps_executed,
                extra={"pending_step_verification": None},
            )

        is_non_idempotent = (
            not action_tool.idempotent
            and action_tool.external_idempotency_mode
            == ExternalIdempotencyMode.NON_IDEMPOTENT_NO_RECONCILE
        )
        recovery_attempts = int(state.get("verification_recovery_attempts") or 0)
        can_attempt_recovery = (
            not is_non_idempotent
            and recovery_attempts < _MAX_VERIFICATION_RECOVERY_ATTEMPTS
        )

        verif_status = VerificationStatus.UNVERIFIED
        verif_method = spec.method or VerificationMethod.RECEIPT_ASSERTION
        expected_summary: dict[str, Any] = {}
        observed_summary: dict[str, Any] = {}
        mismatch_reason: str | None = None
        last_probe_receipt_id: UUID | None = None
        is_recoverable = False

        if spec.policy == VerificationPolicy.BEST_EFFORT and spec.method is None:
            verif_status = VerificationStatus.UNVERIFIED
            verif_method = VerificationMethod.RECEIPT_ASSERTION
            expected_summary = {"policy": spec.policy.value}
            observed_summary = {"action_receipt_id": str(action_receipt_id)}
            mismatch_reason = (
                spec.unverifiable_reason
                or "Action outcome cannot be independently verified"
            )
            is_recoverable = False

        elif spec.method in (
            VerificationMethod.RECEIPT_ASSERTION,
            VerificationMethod.EVIDENCE_PRESENCE,
        ):
            audit_service.record_verification_event(
                event_type=VerificationAuditEventType.VERIFICATION_STARTED,
                correlation_id=corr_id,
                tenant_id=tenant_id,
                task_id=task_id,
                actor=worker_id,
                execution_id=execution_id,
                action_receipt_id=action_receipt_id,
                scope="STEP",
                tool_id=tool_id,
                verification_method=spec.method.value,
            )
            receipt_target = {
                **action_output_dict,
                "provider_reference_id": provider_ref,
            }
            if spec.assertions:
                eval_res = evaluate_postcondition_assertions(
                    spec.assertions,
                    action_args=action_args,
                    action_output=action_output_dict,
                    target_payload=receipt_target,
                )
                expected_summary = eval_res.expected_summary
                observed_summary = eval_res.observed_summary
                if eval_res.passed:
                    verif_status = VerificationStatus.VERIFIED
                    mismatch_reason = None
                    is_recoverable = False
                else:
                    verif_status = VerificationStatus.FAILED
                    mismatch_reason = eval_res.mismatch_reason
                    is_recoverable = can_attempt_recovery
            else:
                verif_status = (
                    VerificationStatus.VERIFIED
                    if bool(action_output_dict)
                    else VerificationStatus.FAILED
                )
                expected_summary = {"non_empty_evidence": True}
                observed_summary = {"has_output": bool(action_output_dict)}
                if verif_status == VerificationStatus.FAILED:
                    mismatch_reason = "Action produced empty evidence payload"
                    is_recoverable = can_attempt_recovery

        elif spec.method == VerificationMethod.READ_BACK_PROBE:
            assert spec.probe_tool_id is not None
            assert spec.probe_tool_version is not None
            try:
                probe_args = build_probe_arguments(
                    spec,
                    action_args=action_args,
                    action_output=action_output_dict,
                )
            except VerificationArgumentMappingError as exc:
                audit_service.record_verification_event(
                    event_type=VerificationAuditEventType.VERIFICATION_STARTED,
                    correlation_id=corr_id,
                    tenant_id=tenant_id,
                    task_id=task_id,
                    actor=worker_id,
                    execution_id=execution_id,
                    action_receipt_id=action_receipt_id,
                    scope="STEP",
                    tool_id=tool_id,
                    probe_tool_id=spec.probe_tool_id,
                    verification_method=VerificationMethod.READ_BACK_PROBE.value,
                )
                verif_status = VerificationStatus.FAILED
                expected_summary = {"probe_arg_mapping": dict(spec.probe_arg_mapping)}
                observed_summary = {"action_output": action_output_dict}
                mismatch_reason = str(exc)
                is_recoverable = can_attempt_recovery
            else:
                tool_targets = dict(state.get("tool_target_resources") or {})
                probe_target_res = tool_targets.get(spec.probe_tool_id, target_res)
                delays = spec.retry_delays_ms or (0,)

                for attempt_idx, delay_ms in enumerate(delays, start=1):
                    _check_lease_alive(cfg)
                    if attempt_idx > 1 and delay_ms > 0:
                        usage_check = gateway.get_task_verification_probe_usage(
                            task_id,
                            max_probes_override=budget.max_verification_probes_per_task,
                        )
                        if usage_check.remaining > 0:
                            time.sleep(min(int(delay_ms), 500) / 1000.0)

                    probe_intent = VerificationProbeIntent(
                        tenant_id=tenant_id,
                        actor_user_id=owner_user_id,
                        agent_id=state["agent_id"],
                        instance_id=state["instance_id"],
                        task_id=task_id,
                        execution_id=execution_id,
                        parent_action_receipt_id=action_receipt_id,
                        logical_step_id=f"verify:{logical_step_id}:attempt-{attempt_idx}",
                        probe_tool_id=spec.probe_tool_id,
                        probe_tool_version=spec.probe_tool_version,
                        arguments=probe_args,
                        target_resource=probe_target_res,
                        worker_id=worker_id,
                        claim_epoch=claim_epoch,
                        correlation_id=corr_id,
                        resume_token_id=resume_token_id,
                        max_verification_probes_per_task=budget.max_verification_probes_per_task,
                    )
                    try:
                        probe_res = gateway.execute_verification_probe(probe_intent)
                    except StaleClaimEpochFencedError:
                        raise
                    except TaskCancelledOrNotRunnableError as exc:
                        return {
                            "pending_step_verification": None,
                            "halt_reason": "TASK_CANCELLED",
                            "halt_message": str(exc),
                            "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                            "next_route": "stop",
                            "steps_executed": steps_executed,
                        }
                    except TaskNotRunnableError as exc:
                        return {
                            "pending_step_verification": None,
                            "halt_reason": "TASK_NOT_RUNNABLE",
                            "halt_message": str(exc),
                            "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                            "next_route": "stop",
                            "steps_executed": steps_executed,
                        }
                    except VerificationProbeBudgetExceededError as exc:
                        verif_status = VerificationStatus.UNVERIFIED
                        expected_summary = {
                            "probe_tool": f"{spec.probe_tool_id}@{spec.probe_tool_version}"
                        }
                        observed_summary = {
                            "probes_used": exc.probes_used,
                            "max_probes": exc.max_probes,
                        }
                        mismatch_reason = (
                            f"Verification probe budget exhausted "
                            f"({exc.probes_used}/{exc.max_probes})"
                        )
                        is_recoverable = False
                        break
                    except SafeRetryableToolError as exc:
                        has_more_attempts = attempt_idx < len(delays)
                        if has_more_attempts:
                            rem = gateway.get_task_verification_probe_usage(
                                task_id,
                                max_probes_override=budget.max_verification_probes_per_task,
                            ).remaining
                            if rem > 0:
                                continue
                        verif_status = VerificationStatus.UNVERIFIED
                        expected_summary = {
                            "probe_tool": f"{spec.probe_tool_id}@{spec.probe_tool_version}"
                        }
                        observed_summary = {"error_code": exc.error_code}
                        mismatch_reason = (
                            f"Verification probe {spec.probe_tool_id}@{spec.probe_tool_version} "
                            f"failed ({exc.error_code}): {exc}"
                        )
                        is_recoverable = False
                        break
                    except GatewayError as exc:
                        err_code = getattr(exc, "error_code", None)
                        err_label = (
                            f"{type(exc).__name__}:{err_code}"
                            if err_code
                            else type(exc).__name__
                        )
                        verif_status = VerificationStatus.UNVERIFIED
                        expected_summary = {
                            "probe_tool": f"{spec.probe_tool_id}@{spec.probe_tool_version}"
                        }
                        observed_summary = {
                            "error_type": type(exc).__name__,
                            "error_code": err_code,
                        }
                        mismatch_reason = (
                            f"Verification probe {spec.probe_tool_id}@{spec.probe_tool_version} "
                            f"failed ({err_label}): {exc}"
                        )
                        is_recoverable = False
                        break

                    last_probe_receipt_id = probe_res.receipt_id
                    eval_res = evaluate_postcondition_assertions(
                        spec.assertions,
                        action_args=action_args,
                        action_output=action_output_dict,
                        target_payload=probe_res.output,
                    )
                    expected_summary = eval_res.expected_summary
                    observed_summary = eval_res.observed_summary
                    if eval_res.passed:
                        verif_status = VerificationStatus.VERIFIED
                        mismatch_reason = None
                        is_recoverable = False
                        break

                    has_more_attempts = attempt_idx < len(delays)
                    if has_more_attempts:
                        rem = gateway.get_task_verification_probe_usage(
                            task_id,
                            max_probes_override=budget.max_verification_probes_per_task,
                        ).remaining
                        if rem > 0:
                            continue
                    verif_status = VerificationStatus.FAILED
                    mismatch_reason = eval_res.mismatch_reason
                    is_recoverable = can_attempt_recovery
                    break

        verif_record = task_manager.record_verification_evidence(
            tenant_id=tenant_id,
            task_id=task_id,
            execution_id=execution_id,
            scope=VerificationScope.STEP,
            action_receipt_id=action_receipt_id,
            probe_receipt_id=last_probe_receipt_id,
            tool_id=tool_id,
            verification_method=verif_method,
            status=verif_status,
            expected_summary=expected_summary,
            observed_summary=observed_summary,
            mismatch_reason=mismatch_reason,
            recoverable=is_recoverable,
            actor=worker_id,
            correlation_id=corr_id,
        )

        action_receipt = gateway.get_receipt(action_receipt_id)
        operation_key: list[str] | None = None
        if action_receipt is not None and action_receipt.get("canonical_arguments_hash"):
            operation_key = [
                str(action_receipt["tool_id"]),
                str(action_receipt["tool_version"]),
                str(action_receipt["target_resource"]),
                str(action_receipt["canonical_arguments_hash"]),
            ]

        step_verifications = [dict(item) for item in (state.get("step_verifications") or [])]
        if verif_status == VerificationStatus.VERIFIED and operation_key is not None:
            for prior in step_verifications:
                if (
                    prior.get("operation_key") == operation_key
                    and prior.get("recoverable") is True
                    and prior.get("status") == VerificationStatus.FAILED.value
                    and prior.get("superseded_by_receipt_id") is None
                ):
                    prior["superseded_by_receipt_id"] = str(action_receipt_id)

        step_entry = {
            "verification_id": str(verif_record.verification_id),
            "action_receipt_id": str(action_receipt_id),
            "probe_receipt_id": str(last_probe_receipt_id) if last_probe_receipt_id else None,
            "logical_step_id": logical_step_id,
            "tool_id": tool_id,
            "tool_version": tool_version,
            "target_resource": target_res,
            "operation_key": operation_key,
            "policy": spec.policy.value,
            "method": verif_method.value,
            "status": verif_status.value,
            "mismatch_reason": verif_record.mismatch_reason,
            "recoverable": is_recoverable,
            "non_idempotent": is_non_idempotent,
            "superseded_by_receipt_id": None,
        }
        step_verifications.append(step_entry)

        blocked_non_idemp = list(state.get("blocked_non_idempotent_tools") or [])
        if verif_status != VerificationStatus.VERIFIED and is_non_idempotent:
            if tool_id not in blocked_non_idemp:
                blocked_non_idemp.append(tool_id)

        last_tool_result = dict(state.get("last_tool_result") or {})
        last_tool_result["verification"] = {
            "verification_id": str(verif_record.verification_id),
            "status": verif_status.value,
            "policy": spec.policy.value,
            "probe_receipt_id": str(last_probe_receipt_id) if last_probe_receipt_id else None,
            "recoverable": is_recoverable,
            "mismatch_reason": verif_record.mismatch_reason,
        }

        messages_out = list(state.get("messages") or [])
        if verif_status == VerificationStatus.VERIFIED:
            messages_out.append(
                ModelMessage(
                    role=ModelRole.TOOL,
                    content=tool_msg_content,
                    tool_call_id=call_id,
                    tool_name=tool_id,
                    provenance=provenance_str,
                ).to_dict()
            )
            return _drain_next_queued_tool_or_reason(
                state,
                cfg,
                messages_out=messages_out,
                steps_executed=steps_executed,
                extra={
                    "pending_step_verification": None,
                    "step_verifications": step_verifications,
                    "blocked_non_idempotent_tools": blocked_non_idemp,
                    "last_tool_result": last_tool_result,
                },
            )

        if is_non_idempotent:
            guidance = (
                f"Tool {tool_id!r} is non-idempotent and returned an ambiguous or failed "
                "postcondition verification. Automatic retry is prohibited to prevent duplicate "
                "side effects. Do NOT re-call this tool; report the unverified/failed state."
            )
        elif is_recoverable:
            guidance = (
                "Postcondition verification failed despite transport success. Do NOT claim the "
                "goal succeeded. Inspect the mismatch and take a bounded corrective action if appropriate."
            )
        else:
            guidance = (
                "Postcondition verification could not confirm the expected outcome and automatic "
                "recovery is unavailable or exhausted. Do NOT claim verified completion."
            )

        feedback_payload = {
            "tool_output": raw_action_output,
            "verification": {
                "status": verif_status.value,
                "policy": spec.policy.value,
                "verification_id": str(verif_record.verification_id),
                "action_receipt_id": str(action_receipt_id),
                "probe_receipt_id": str(last_probe_receipt_id) if last_probe_receipt_id else None,
                "recoverable": is_recoverable,
                "non_idempotent": is_non_idempotent,
                "mismatch_reason": verif_record.mismatch_reason,
                "expected": verif_record.expected_summary,
                "observed": verif_record.observed_summary,
                "guidance": guidance,
            },
        }
        messages_out.append(
            ModelMessage(
                role=ModelRole.TOOL,
                content=json.dumps(feedback_payload),
                tool_call_id=call_id,
                tool_name=tool_id,
                provenance=provenance_str,
            ).to_dict()
        )

        # If a REQUIRED step failed/unverified or a deterministic assertion failed, abort any
        # queued dependent tool calls in the current batch and return to reasoning immediately.
        if (
            verif_status == VerificationStatus.FAILED
            or spec.policy == VerificationPolicy.REQUIRED
        ):
            queued = list(state.get("queued_tool_calls") or [])
            if verif_status == VerificationStatus.UNVERIFIED:
                skip_reason = (
                    f"Skipped and not executed because prior step {tool_id!r} could not be "
                    "verified (UNVERIFIED)."
                )
            else:
                skip_reason = (
                    f"Skipped and not executed because prior step {tool_id!r} failed "
                    "postcondition verification (FAILED)."
                )
            for skipped_tc in queued:
                messages_out.append(
                    ModelMessage(
                        role=ModelRole.TOOL,
                        content=json.dumps(
                            {
                                "status": "SKIPPED_AFTER_VERIFICATION_FAILURE",
                                "executed": False,
                                "prior_tool_id": tool_id,
                                "prior_verification_status": verif_status.value,
                                "reason": skip_reason,
                            }
                        ),
                        tool_call_id=str(skipped_tc["call_id"]),
                        tool_name=str(skipped_tc["tool_id"]),
                        provenance="internal_trusted",
                    ).to_dict()
                )
            new_recovery_attempts = (
                recovery_attempts + 1 if is_recoverable else recovery_attempts
            )
            return {
                "messages": messages_out,
                "pending_tool_call": None,
                "queued_tool_calls": [],
                "pending_approval_id": None,
                "tool_retry_count": 0,
                "pending_step_verification": None,
                "step_verifications": step_verifications,
                "verification_recovery_attempts": new_recovery_attempts,
                "blocked_non_idempotent_tools": blocked_non_idemp,
                "last_tool_result": last_tool_result,
                "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                "next_route": "reason",
                "steps_executed": steps_executed,
            }

        # BEST_EFFORT step with UNVERIFIED status may continue draining remaining queued calls.
        return _drain_next_queued_tool_or_reason(
            state,
            cfg,
            messages_out=messages_out,
            steps_executed=steps_executed,
            extra={
                "pending_step_verification": None,
                "step_verifications": step_verifications,
                "blocked_non_idempotent_tools": blocked_non_idemp,
                "last_tool_result": last_tool_result,
            },
        )

    def _verify_goal_node(state: AgentRuntimeState, config: RunnableConfig) -> dict[str, Any]:
        cfg = config["configurable"]
        task_id = UUID(state["task_id"])
        tenant_id = UUID(state["tenant_id"])
        execution_id = UUID(state["execution_id"])
        worker_id = str(cfg["worker_id"])
        corr_id = UUID(str(cfg["correlation_id"])) if cfg.get("correlation_id") else uuid4()
        budget = TaskBudget.from_dict(state["budget"])
        steps_used = int(state.get("steps_used") or 0)
        steps_executed = list(state.get("steps_executed") or [])
        steps_executed.append("verify_goal")
        _check_lease_alive(cfg)

        step_verifications = [dict(item) for item in (state.get("step_verifications") or [])]
        if not step_verifications:
            summary = task_manager.summarize_task_verification(task_id, tenant_id=tenant_id)
            return {
                "verification_summary": summary.to_dict(),
                "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                "next_route": "conclude",
                "steps_executed": steps_executed,
            }

        active_steps = [
            s for s in step_verifications if s.get("superseded_by_receipt_id") is None
        ]
        unmet_required = [
            s
            for s in active_steps
            if s.get("policy") == VerificationPolicy.REQUIRED.value
            and s.get("status") != VerificationStatus.VERIFIED.value
        ]

        if unmet_required:
            goal_recovery_used = int(state.get("goal_verification_recovery_attempts") or 0)
            probe_usage = gateway.get_task_verification_probe_usage(
                task_id,
                max_probes_override=budget.max_verification_probes_per_task,
            )
            can_recover_at_goal = (
                goal_recovery_used < _MAX_GOAL_VERIFICATION_RECOVERY_ATTEMPTS
                and steps_used < budget.max_steps
                and all(
                    bool(s.get("recoverable")) and not bool(s.get("non_idempotent"))
                    for s in unmet_required
                )
                and (
                    probe_usage.remaining > 0
                    or all(
                        s.get("method") != VerificationMethod.READ_BACK_PROBE.value
                        for s in unmet_required
                    )
                )
            )
            reasons = [
                f"{s.get('tool_id')}: {s.get('mismatch_reason') or s.get('status')}"
                for s in unmet_required
            ]
            primary_reason = "; ".join(reasons)

            if can_recover_at_goal:
                audit_service.record_event(
                    correlation_id=corr_id,
                    tenant_id=tenant_id,
                    task_id=task_id,
                    event_type="COMPLETION_GATE_BLOCKED",
                    actor=worker_id,
                    outcome=AuditOutcome.FAILURE,
                    details={
                        "unmet_required_tools": [s.get("tool_id") for s in unmet_required],
                        "reasons": reasons,
                        "goal_recovery_attempt": goal_recovery_used + 1,
                    },
                )
                messages_out = list(state.get("messages") or [])
                messages_out.append(
                    ModelMessage(
                        role=ModelRole.USER,
                        content=(
                            "[VERIFICATION_COMPLETION_GATE_BLOCKED] Task completion blocked because "
                            f"required postcondition verification did not pass ({primary_reason}). "
                            "Do not claim the action succeeded; perform a bounded corrective action "
                            "if safe or explain the failure."
                        ),
                    ).to_dict()
                )
                return {
                    "messages": messages_out,
                    "final_answer": None,
                    "goal_verification_recovery_attempts": goal_recovery_used + 1,
                    "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                    "next_route": "reason",
                    "steps_executed": steps_executed,
                }

            task_manager.record_verification_evidence(
                tenant_id=tenant_id,
                task_id=task_id,
                execution_id=execution_id,
                scope=VerificationScope.GOAL,
                verification_method=VerificationMethod.EVIDENCE_PRESENCE,
                status=VerificationStatus.FAILED,
                expected_summary={
                    "required_verified_tools": [s.get("tool_id") for s in unmet_required]
                },
                observed_summary={
                    "unmet_statuses": {
                        str(s.get("logical_step_id")): str(s.get("status"))
                        for s in unmet_required
                    }
                },
                mismatch_reason=primary_reason,
                recoverable=False,
                actor=worker_id,
                correlation_id=corr_id,
            )
            summary = task_manager.summarize_task_verification(task_id, tenant_id=tenant_id)
            return {
                "verification_summary": summary.to_dict(),
                "halt_reason": "VERIFICATION_FAILED",
                "halt_message": primary_reason,
                "elapsed_execution_seconds": _compute_elapsed(state, cfg),
                "next_route": "stop",
                "steps_executed": steps_executed,
            }

        unverified_best_effort = [
            s
            for s in active_steps
            if s.get("status") != VerificationStatus.VERIFIED.value
        ]
        if unverified_best_effort:
            goal_status = VerificationStatus.UNVERIFIED
            goal_reason = (
                str(unverified_best_effort[-1].get("mismatch_reason") or "").strip()
                or "Best-effort verification could not independently confirm the outcome"
            )
        else:
            goal_status = VerificationStatus.VERIFIED
            goal_reason = None

        task_manager.record_verification_evidence(
            tenant_id=tenant_id,
            task_id=task_id,
            execution_id=execution_id,
            scope=VerificationScope.GOAL,
            verification_method=VerificationMethod.EVIDENCE_PRESENCE,
            status=goal_status,
            expected_summary={"checked_steps": len(active_steps)},
            observed_summary={
                "verified_steps": sum(
                    1
                    for s in active_steps
                    if s.get("status") == VerificationStatus.VERIFIED.value
                ),
                "unverified_steps": len(unverified_best_effort),
            },
            mismatch_reason=goal_reason,
            recoverable=False,
            actor=worker_id,
            correlation_id=corr_id,
        )
        summary = task_manager.summarize_task_verification(task_id, tenant_id=tenant_id)
        return {
            "verification_summary": summary.to_dict(),
            "elapsed_execution_seconds": _compute_elapsed(state, cfg),
            "next_route": "conclude",
            "steps_executed": steps_executed,
        }

    def _conclude_node(state: AgentRuntimeState, config: RunnableConfig) -> dict[str, Any]:
        steps_executed = list(state.get("steps_executed") or [])
        steps_executed.append("conclude")
        return {
            "elapsed_execution_seconds": _compute_elapsed(state, config["configurable"]),
            "steps_executed": steps_executed,
        }

    def _route_next(state: AgentRuntimeState) -> str:
        return str(state.get("next_route") or "stop")

    builder = StateGraph(AgentRuntimeState)
    builder.add_node("reason", _reason_node)
    builder.add_node("clarify", _clarification_node)
    builder.add_node("approval", _approval_node)
    builder.add_node("execute_tool", _execute_tool_node)
    builder.add_node("verify_step", _verify_step_node)
    builder.add_node("verify_goal", _verify_goal_node)
    builder.add_node("conclude", _conclude_node)

    builder.add_edge(START, "reason")
    builder.add_conditional_edges(
        "reason",
        _route_next,
        {
            "reason": "reason",
            "clarify": "clarify",
            "approval": "approval",
            "execute_tool": "execute_tool",
            "verify_goal": "verify_goal",
            "conclude": "conclude",
            "stop": END,
        },
    )
    builder.add_edge("clarify", "reason")
    builder.add_conditional_edges(
        "approval",
        _route_next,
        {
            "execute_tool": "execute_tool",
            "approval": "approval",
            "reason": "reason",
        },
    )
    builder.add_conditional_edges(
        "execute_tool",
        _route_next,
        {
            "reason": "reason",
            "clarify": "clarify",
            "execute_tool": "execute_tool",
            "verify_step": "verify_step",
            "approval": "approval",
            "stop": END,
        },
    )
    builder.add_conditional_edges(
        "verify_step",
        _route_next,
        {
            "reason": "reason",
            "execute_tool": "execute_tool",
            "approval": "approval",
            "stop": END,
        },
    )
    builder.add_conditional_edges(
        "verify_goal",
        _route_next,
        {
            "conclude": "conclude",
            "reason": "reason",
            "stop": END,
        },
    )
    builder.add_edge("conclude", END)

    return builder.compile(checkpointer=checkpointer.saver)
