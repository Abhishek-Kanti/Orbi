"""MOD-04: Bounded LangGraph StateGraph for agent reasoning, discovery, HITL, and MOD-08 execution."""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable, Mapping
from typing import Any, TypedDict
from uuid import UUID

from langchain_core.runnables import RunnableConfig
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from orbi.logging_config import log_event, sanitize_log_text
from orbi.modules.mod03_tasks import (
    TERMINAL_TASK_STATUSES,
    ApprovalSpec,
    InteractionType,
    TaskManager,
    TaskStatePort,
    TaskStatus,
    WaitingReason,
)
from orbi.modules.mod04_runtime.checkpointer import OrbiPostgresCheckpointer
from orbi.modules.mod04_runtime.memory_context import (
    MemoryContextAssembler,
    MemoryContextBudget,
)
from orbi.modules.mod04_runtime.model_adapter import ModelAdapterError, ModelAdapterPort
from orbi.modules.mod04_runtime.model_selection import ModelSelectionContext, ModelSelector
from orbi.modules.mod04_runtime.models import (
    ModelGenerateRequest,
    ModelMessage,
    ModelRole,
    TaskBudget,
    ToolSchemaSpec,
)
from orbi.modules.mod04_runtime.prompts import PromptLoader, build_memory_guidance_section
from orbi.modules.mod07_tool_registry import SensitivityTier, ToolRegistry
from orbi.modules.mod08_gateway import (
    ApprovalInvalidatedError,
    ApprovalRequiredError,
    AuthorizationDeniedError,
    AuthorizationUnavailableError,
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
)
from orbi.modules.mod09_authz import ToolDiscoveryService, format_ref
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_LOGGER = logging.getLogger("orbi.mod04_runtime")
_MEMORY_SEARCH_TOOL_ID = "memory.search"
_DEFERRED_RUNTIME_MEMORY_WRITE_TOOLS: frozenset[str] = frozenset(
    {"memory.remember", "memory.forget"}
)


class AgentRuntimeState(TypedDict, total=False):
    """JSON-serializable intra-turn LangGraph scratchpad (subordinate to MOD-03)."""

    task_id: str
    execution_id: str
    tenant_id: str
    owner_user_id: str
    agent_id: str
    instance_id: str
    goal: str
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
    budget: dict[str, Any]
    steps_used: int
    prompt_tokens_used: int
    completion_tokens_used: int
    total_tokens_used: int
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
    memory_context_assembler: MemoryContextAssembler | None = None,
    clock: Callable[[], float] | None = None,
    allow_approval_interrupts: bool = False,
    _v02_approval_execution_unlock_token: str | None = None,
) -> Any:
    """Construct and compile the bounded MOD-04 ``StateGraph`` over ``PostgresSaver``."""
    if allow_approval_interrupts and (
        _v02_approval_execution_unlock_token != "ORBI_V02_HITL_TEST_HARNESS_ONLY"
    ):
        raise ValueError(
            "allow_approval_interrupts=True is prohibited in the Orbi v0.1 runtime: "
            "SENSITIVE_WRITE and IRREVERSIBLE tools must remain hard-blocked until v0.2"
        )
    timer = clock or time.monotonic
    mem_assembler = memory_context_assembler or MemoryContextAssembler(MemoryContextBudget())

    def _compute_elapsed(state: AgentRuntimeState, cfg: Mapping[str, Any]) -> float:
        prior = float(state.get("prior_elapsed_seconds") or 0.0)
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

        snapshot = task_state.get_task_snapshot(task_id)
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
        # M6.4 Stage 2 lifecycle guard: defer memory.remember / memory.forget from active
        # LangGraph discovery until MOD-03 clarification/confirmation integrates with interrupt().
        runtime_authorized_tools = tuple(
            tool
            for tool in discovery.authorized_tools
            if tool.tool_id not in _DEFERRED_RUNTIME_MEMORY_WRITE_TOOLS
        )
        authorized_specs = tuple(
            ToolSchemaSpec.from_tool_definition(
                tool,
                default_target_resource=tool_targets.get(tool.tool_id, default_target),
            )
            for tool in runtime_authorized_tools
        )
        authorized_by_id = {tool.tool_id: tool for tool in runtime_authorized_tools}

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
        mem_section = build_memory_guidance_section(
            has_memory_search=_MEMORY_SEARCH_TOOL_ID in authorized_by_id,
        )
        if (
            mem_section is not None
            and raw_model_messages
            and raw_model_messages[0].role == ModelRole.SYSTEM
        ):
            raw_model_messages[0] = ModelMessage(
                role=ModelRole.SYSTEM,
                content=PromptLoader.append_sections(raw_model_messages[0].content, (mem_section,)),
            )
        model_messages = tuple(raw_model_messages)
        request = ModelGenerateRequest(
            messages=model_messages,
            authorized_tools=authorized_specs,
            remaining_tokens=max(0, budget.max_tokens - total_used),
            remaining_spend_usd=max(0.0, budget.max_spend_usd - spend_used),
            model_profile=str(cfg.get("model_profile") or "default"),
            metadata={
                "task_id": str(task_id),
                "correlation_id": str(corr_id) if corr_id else None,
                "execution_id": execution_id,
                "agent_id": state["agent_id"],
                "prompt_version": state.get("prompt_version"),
                "prompt_content_hash": state.get("prompt_content_hash"),
            },
        )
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

        new_steps = steps_used + 1
        new_prompt = prompt_used + response.usage.prompt_tokens
        new_completion = completion_used + response.usage.completion_tokens
        new_total = total_used + response.usage.total_tokens
        new_spend = round(spend_used + response.usage.estimated_cost_usd, 8)
        new_elapsed = _compute_elapsed(state, cfg)

        base_updates: dict[str, Any] = {
            "steps_used": new_steps,
            "prompt_tokens_used": new_prompt,
            "completion_tokens_used": new_completion,
            "total_tokens_used": new_total,
            "estimated_spend_usd": new_spend,
            "elapsed_execution_seconds": new_elapsed,
            "active_model_provider": response.provider or active_adapter.provider_name,
            "active_model_name": response.model_name or active_adapter.model_name,
            "steps_executed": steps_executed,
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
            "next_route": "conclude",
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

        task_manager.prepare_suspension(
            task_id=task_id,
            worker_id=worker_id,
            claim_epoch=claim_epoch,
            logical_interaction_key=logical_key,
            interaction_type=InteractionType.CLARIFICATION,
            waiting_reason=WaitingReason.USER_CLARIFICATION,
            prompt_payload=prompt_payload,
            correlation_id=corr_id,
        )

        resume_payload = interrupt(prompt_payload)
        steps_executed = list(state.get("steps_executed") or [])
        steps_executed.append("clarification_interrupt")
        answer_text = (
            resume_payload.get("answer")
            if isinstance(resume_payload, Mapping) and "answer" in resume_payload
            else json.dumps(resume_payload, default=str)
        )
        messages_out = list(state.get("messages") or [])
        messages_out.append(
            ModelMessage(
                role=ModelRole.USER,
                content=f"User clarification response: {answer_text}",
            ).to_dict()
        )
        return {
            "messages": messages_out,
            "pending_clarification": None,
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

        prompt_payload = {
            "tool_id": tool_def.tool_id,
            "tool_version": tool_def.tool_version,
            "sensitivity_tier": tool_def.sensitivity_tier.value,
            "target_resource": format_ref("resource", target_res),
            "logical_step_id": logical_step_id,
            "arguments": arguments,
        }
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
                arguments=arguments,
                automation_generation=cfg.get("automation_generation"),
            ),
            correlation_id=corr_id,
        )

        resume_payload = interrupt(prompt_payload)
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
            return {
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

        snapshot = task_state.get_task_snapshot(task_id)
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

        # M6.4 Stage 2 lifecycle guard: never dispatch deferred memory write/forget tools
        # through the active LangGraph loop so MOD-03 task state cannot be mutated outside
        # LangGraph interrupt() and M6.2 clarification/confirmation invariants remain intact.
        if tool_id in _DEFERRED_RUNTIME_MEMORY_WRITE_TOOLS:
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
                    content=json.dumps({"error": "APPROVAL_REQUIRED", "detail": str(exc)}),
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
            tool_msg_content = json.dumps(result.output)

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

        messages_out.append(
            ModelMessage(
                role=ModelRole.TOOL,
                content=tool_msg_content,
                tool_call_id=call_id,
                tool_name=result.tool_id,
                provenance=result.provenance.value,
            ).to_dict()
        )
        return _drain_next_queued_tool_or_reason(
            state,
            cfg,
            messages_out=messages_out,
            steps_executed=steps_executed,
            extra={"last_tool_result": tool_result_summary},
        )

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
    builder.add_node("conclude", _conclude_node)

    builder.add_edge(START, "reason")
    builder.add_conditional_edges(
        "reason",
        _route_next,
        {
            "clarify": "clarify",
            "approval": "approval",
            "execute_tool": "execute_tool",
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
            "execute_tool": "execute_tool",
            "approval": "approval",
            "stop": END,
        },
    )
    builder.add_edge("conclude", END)

    return builder.compile(checkpointer=checkpointer.saver)
