"""MOD-04: AgentRuntime orchestrating LangGraph turns, checkpoints, budgets, and MOD-03 sync."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import replace
from typing import Any
from uuid import UUID, uuid4

from langchain_core.runnables import RunnableConfig
from langgraph.types import Command

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.logging_config import log_context, log_event
from orbi.modules.mod03_tasks import (
    TERMINAL_TASK_STATUSES,
    ClaimedTaskWork,
    InvalidTaskStateTransitionError,
    StaleWorkerClaimError,
    TaskManager,
    TaskNotFoundError,
    TaskRecord,
    TaskStatePort,
    TaskStatus,
    VerificationStatus,
)
from orbi.modules.mod04_runtime.checkpointer import OrbiPostgresCheckpointer
from orbi.modules.mod04_runtime.context_manager import ContextManager
from orbi.modules.mod04_runtime.conversation_context import (
    ConversationContextAssembler,
    ConversationContextBudget,
    StoredConversationSummaryProvider,
    compact_completed_turn_messages,
)
from orbi.modules.mod04_runtime.tool_discovery import parse_initial_tool_families
from orbi.modules.mod04_runtime.graph import AgentRuntimeState, build_agent_state_graph
from orbi.modules.mod04_runtime.memory_context import (
    MemoryContextAssembler,
    MemoryContextBudget,
)
from orbi.modules.mod04_runtime.memory_startup import (
    StartupMemoryBudget,
    StartupMemoryContextProvider,
)
from orbi.modules.mod04_runtime.model_adapter import ModelAdapterPort
from orbi.modules.mod04_runtime.model_selection import ModelSelector
from orbi.modules.mod04_runtime.models import (
    BudgetUsage,
    ModelMessage,
    ModelRole,
    TaskBudget,
    TurnOutcome,
)
from orbi.modules.mod04_runtime.prompts import LoadedPrompt, PromptLoader
from orbi.modules.mod06_agent_registry import AgentDefinition, AgentRegistry
from orbi.modules.mod07_tool_registry import ToolRegistry
from orbi.modules.mod08_gateway import StaleClaimEpochFencedError, ToolExecutionGateway
from orbi.modules.mod09_authz import ToolDiscoveryService
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_LOGGER = logging.getLogger("orbi.mod04_runtime")


class _ActiveLeaseHeartbeat:
    """Fenced background lease renewer for a single active MOD-04 task turn.

    Renews ``TaskManager.heartbeat_lease`` on a bounded interval while the turn is
    executing. Stops immediately on turn exit, cancellation, or claim loss, and
    exposes ``assert_lease_alive()`` so the turn halts before any further LLM call,
    tool dispatch, suspension, or commit after losing its lease.
    """

    def __init__(
        self,
        *,
        task_manager: TaskManager,
        task_id: UUID,
        worker_id: str,
        claim_epoch: int,
        lease_ttl_seconds: float,
        heartbeat_interval_seconds: float | None = None,
        correlation_id: UUID | None = None,
        trace_id: UUID | None = None,
    ) -> None:
        self._task_manager = task_manager
        self._task_id = task_id
        self._worker_id = worker_id
        self._claim_epoch = int(claim_epoch)
        self._lease_ttl_seconds = max(0.1, float(lease_ttl_seconds))
        default_interval = max(0.05, min(self._lease_ttl_seconds / 3.0, 10.0))
        self._interval = (
            max(0.02, float(heartbeat_interval_seconds))
            if heartbeat_interval_seconds is not None
            else default_interval
        )
        self._correlation_id = correlation_id
        self._trace_id = trace_id

        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._lease_lost_event = threading.Event()
        self._loss_error: StaleWorkerClaimError | None = None
        self._renewals = 0
        self._last_known_deadline = time.monotonic() + self._lease_ttl_seconds
        self._thread: threading.Thread | None = None

    @property
    def renewals(self) -> int:
        """Number of successful lease renewals performed during this turn."""
        with self._lock:
            return self._renewals

    @property
    def lease_lost(self) -> bool:
        """Return ``True`` once heartbeat detects loss of claim ownership."""
        return self._lease_lost_event.is_set()

    def start(self) -> None:
        """Start the daemon heartbeat renewal thread."""
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._run,
            name=f"orbi-lease-hb-{str(self._task_id)[:8]}",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        """Signal the heartbeat thread to stop and wait briefly for clean exit."""
        self._stop_event.set()
        thread = self._thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=max(1.0, min(self._interval * 2.0 + 0.5, 5.0)))

    def assert_lease_alive(self) -> None:
        """Raise ``StaleWorkerClaimError`` immediately if this worker lost its lease."""
        if not self._lease_lost_event.is_set():
            now = time.monotonic()
            with self._lock:
                past_deadline = now >= self._last_known_deadline
            if past_deadline:
                self._mark_lost(
                    StaleWorkerClaimError(
                        f"Worker {self._worker_id!r} (epoch={self._claim_epoch}) lease deadline "
                        f"elapsed without renewal for task {self._task_id}"
                    )
                )
        if not self._lease_lost_event.is_set():
            return
        with self._lock:
            err = self._loss_error
        raise err or StaleWorkerClaimError(
            f"Worker {self._worker_id!r} (epoch={self._claim_epoch}) lost lease for task {self._task_id}"
        )

    def _mark_lost(self, exc: StaleWorkerClaimError) -> None:
        with self._lock:
            if self._loss_error is None:
                self._loss_error = exc
        self._lease_lost_event.set()
        self._stop_event.set()
        log_event(
            _LOGGER,
            logging.WARNING,
            "agent.lease.lost",
            f"Active-turn lease heartbeat lost claim ownership ({type(exc).__name__})",
            module="MOD-04",
            task_id=self._task_id,
            trace_id=self._trace_id,
            correlation_id=self._correlation_id,
            metadata={
                "worker_id": self._worker_id,
                "claim_epoch": self._claim_epoch,
                "renewals": self.renewals,
            },
        )

    def _run(self) -> None:
        wait_seconds = self._interval
        while not self._stop_event.wait(timeout=wait_seconds):
            if self._stop_event.is_set():
                break
            call_started = time.monotonic()
            try:
                updated = self._task_manager.heartbeat_lease(
                    self._task_id,
                    worker_id=self._worker_id,
                    claim_epoch=self._claim_epoch,
                    lease_ttl_seconds=self._lease_ttl_seconds,
                )
            except StaleWorkerClaimError as exc:
                self._mark_lost(exc)
                return
            except (TaskNotFoundError, InvalidTaskStateTransitionError) as exc:
                self._mark_lost(StaleWorkerClaimError(str(exc)))
                return
            except Exception as exc:
                now = time.monotonic()
                with self._lock:
                    remaining = self._last_known_deadline - now
                if remaining <= 0.0:
                    self._mark_lost(
                        StaleWorkerClaimError(
                            f"Lease heartbeat failed past lease deadline for task {self._task_id}: "
                            f"{type(exc).__name__}: {exc}"
                        )
                    )
                    return
                wait_seconds = min(self._interval, max(0.05, remaining / 2.0))
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "agent.lease.heartbeat_transient_error",
                    f"Transient lease heartbeat error ({type(exc).__name__}); will retry before expiry",
                    module="MOD-04",
                    task_id=self._task_id,
                    trace_id=self._trace_id,
                    correlation_id=self._correlation_id,
                    metadata={
                        "worker_id": self._worker_id,
                        "claim_epoch": self._claim_epoch,
                        "error_type": type(exc).__name__,
                        "retry_in_seconds": round(wait_seconds, 3),
                    },
                )
                continue

            with self._lock:
                self._renewals += 1
                self._last_known_deadline = call_started + self._lease_ttl_seconds
            wait_seconds = self._interval
            if updated.cancellation_requested or updated.status in TERMINAL_TASK_STATUSES:
                self._stop_event.set()
                return

    def __enter__(self) -> _ActiveLeaseHeartbeat:
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.stop()


def _extract_usage(state: Mapping[str, Any], elapsed_seconds: float) -> BudgetUsage:
    raw_cached = state.get("cached_input_tokens_used")
    raw_reasoning = state.get("reasoning_tokens_used")
    return BudgetUsage(
        steps_used=int(state.get("steps_used") or 0),
        prompt_tokens=int(state.get("prompt_tokens_used") or 0),
        completion_tokens=int(state.get("completion_tokens_used") or 0),
        total_tokens=int(state.get("total_tokens_used") or 0),
        estimated_spend_usd=float(state.get("estimated_spend_usd") or 0.0),
        elapsed_seconds=float(state.get("elapsed_execution_seconds") or elapsed_seconds),
        cached_input_tokens=int(raw_cached) if raw_cached is not None else None,
        reasoning_tokens=int(raw_reasoning) if raw_reasoning is not None else None,
    )


class AgentRuntime:
    """MOD-04 bounded LangGraph agent execution runtime integrated with MOD-03/06/07/08/09/15."""

    def __init__(
        self,
        *,
        pools: DatabasePools,
        settings: OrbiSettings,
        task_manager: TaskManager,
        task_state: TaskStatePort,
        agent_registry: AgentRegistry,
        tool_registry: ToolRegistry,
        discovery_service: ToolDiscoveryService,
        gateway: ToolExecutionGateway,
        model_adapter: ModelAdapterPort,
        model_selector: ModelSelector | None = None,
        prompt_loader: PromptLoader | None = None,
        memory_context_assembler: MemoryContextAssembler | None = None,
        conversation_context_assembler: ConversationContextAssembler | None = None,
        startup_memory_provider: StartupMemoryContextProvider | None = None,
        personalization_provider: Any | None = None,
        context_manager: ContextManager | None = None,
        audit_service: AuditService,
        instance_id: str,
        checkpointer: OrbiPostgresCheckpointer | None = None,
        clock: Callable[[], float] | None = None,
        allow_approval_interrupts: bool = False,
        _v02_approval_execution_unlock_token: str | None = None,
    ) -> None:
        _ = _v02_approval_execution_unlock_token
        if allow_approval_interrupts and getattr(task_manager, "_approval_hmac_secret", None) is None:
            raise ValueError(
                "allow_approval_interrupts=True requires task_manager.approval_hmac_secret to be configured"
            )
        self._pools = pools
        self._settings = settings
        self._task_manager = task_manager
        self._task_state = task_state
        self._agent_registry = agent_registry
        self._tool_registry = tool_registry
        self._discovery_service = discovery_service
        self._gateway = gateway
        self._model_adapter = model_adapter
        self._model_selector = model_selector
        self._prompt_loader = prompt_loader or PromptLoader(settings.core_system_prompt_path)
        self._core_prompt: LoadedPrompt = self._prompt_loader.load_core_system_prompt()
        self._memory_context_assembler = memory_context_assembler or MemoryContextAssembler(
            MemoryContextBudget.from_settings(settings)
        )
        self._conversation_context_assembler = (
            conversation_context_assembler
            or ConversationContextAssembler(
                ConversationContextBudget.from_settings(settings),
                summary_provider=(
                    StoredConversationSummaryProvider()
                    if settings.conversation_summary_enabled
                    else None
                ),
            )
        )
        self._startup_memory_provider = startup_memory_provider
        self._context_manager = context_manager or ContextManager(
            pools=pools,
            prompt_loader=self._prompt_loader,
            conversation_assembler=self._conversation_context_assembler,
            memory_assembler=self._memory_context_assembler,
            startup_memory_provider=self._startup_memory_provider,
            personalization_provider=personalization_provider,
            conversation_memory_enabled=settings.conversation_memory_enabled,
        )
        self._audit_service = audit_service
        self._instance_id = instance_id
        self._checkpointer = checkpointer or OrbiPostgresCheckpointer(pools)
        self._clock = clock or time.monotonic
        self._graph = build_agent_state_graph(
            model_adapter=model_adapter,
            model_selector=model_selector,
            discovery_service=discovery_service,
            tool_registry=tool_registry,
            gateway=gateway,
            task_manager=task_manager,
            task_state=task_state,
            audit_service=audit_service,
            checkpointer=self._checkpointer,
            pools=pools,
            memory_context_assembler=self._memory_context_assembler,
            context_manager=self._context_manager,
            clock=self._clock,
            default_clarification_ttl_seconds=settings.default_clarification_ttl_seconds,
            max_user_interactions_per_task=settings.max_user_interactions_per_task,
            progressive_tool_discovery_enabled=settings.progressive_tool_discovery_enabled,
            initial_tool_families=parse_initial_tool_families(settings.initial_tool_families),
            max_tool_discovery_calls_per_task=settings.max_tool_discovery_calls_per_task,
            allow_memory_curation_tools=bool(
                settings.memory_tools_enabled and settings.memory_curation_enabled
            ),
            allow_approval_interrupts=allow_approval_interrupts,
            _v02_approval_execution_unlock_token=_v02_approval_execution_unlock_token,
        )

    @property
    def checkpointer(self) -> OrbiPostgresCheckpointer:
        """Expose the PostgreSQL LangGraph checkpointer wrapper."""
        return self._checkpointer

    @property
    def core_prompt(self) -> LoadedPrompt:
        """Expose the validated version-controlled core system prompt metadata."""
        return self._core_prompt

    @property
    def context_manager(self) -> ContextManager:
        """Expose the MOD-04 ContextManager facade."""
        return self._context_manager

    def setup(self, *, force: bool = False) -> bool:
        """Initialize ``langgraph_checkpoints`` tables once."""
        return self._checkpointer.setup_once(force=force)

    def poll_and_run_once(
        self,
        *,
        worker_id: str,
        lease_ttl_seconds: float | None = None,
        budget_override: TaskBudget | None = None,
        correlation_id: UUID | None = None,
    ) -> TurnOutcome | None:
        """Claim the next runnable or resume task from MOD-03 and execute one bounded turn."""
        claimed = self._task_manager.claim_next_task(
            worker_id=worker_id,
            lease_ttl_seconds=lease_ttl_seconds,
            correlation_id=correlation_id,
        )
        if claimed is None:
            return None
        return self.run_claimed_task(
            claimed,
            lease_ttl_seconds=lease_ttl_seconds,
            budget_override=budget_override,
            correlation_id=correlation_id,
        )

    def _resolve_effective_lease_ttl(
        self,
        claimed: ClaimedTaskWork,
        lease_ttl_seconds: float | None,
    ) -> float:
        """Determine the lease TTL to use for active-turn heartbeats without inflating short leases."""
        if lease_ttl_seconds is not None:
            return max(0.1, float(lease_ttl_seconds))
        task = claimed.task
        if task.lease_expires_at is not None and task.updated_at is not None:
            inferred = (task.lease_expires_at - task.updated_at).total_seconds()
            if inferred > 0.05:
                return min(float(inferred), float(self._settings.worker_lease_ttl_seconds))
        return float(self._settings.worker_lease_ttl_seconds)

    def run_claimed_task(
        self,
        claimed: ClaimedTaskWork,
        *,
        lease_ttl_seconds: float | None = None,
        heartbeat_interval_seconds: float | None = None,
        budget_override: TaskBudget | None = None,
        correlation_id: UUID | None = None,
        before_commit_hook: Callable[[], None] | None = None,
    ) -> TurnOutcome:
        """Execute or resume a claimed MOD-03 task inside a checkpointed LangGraph turn."""
        self.setup()
        corr_id = correlation_id or uuid4()
        task = claimed.task
        wall_started = time.monotonic()
        effective_lease_ttl = self._resolve_effective_lease_ttl(claimed, lease_ttl_seconds)
        with log_context(
            correlation_id=corr_id,
            task_id=task.task_id,
            trace_id=task.trace_id,
        ):
            start_meta: dict[str, Any] = {
                "agent_id": task.agent_id,
                "worker_id": claimed.worker_id,
                "claim_epoch": claimed.claim_epoch,
                "lease_ttl_seconds": effective_lease_ttl,
                "is_recovery": claimed.is_recovery,
                "is_resume": claimed.is_resume,
                "prompt_version": self._core_prompt.version,
                "prompt_content_hash": self._core_prompt.content_hash,
            }
            if task.parent_trace_id is not None:
                start_meta["parent_trace_id"] = str(task.parent_trace_id)
            log_event(
                _LOGGER,
                logging.INFO,
                "agent.turn.started",
                "Starting MOD-04 LangGraph agent turn",
                module="MOD-04",
                task_id=task.task_id,
                trace_id=task.trace_id,
                correlation_id=corr_id,
                metadata=start_meta,
            )
            try:
                outcome = self._run_claimed_task_core(
                    claimed=claimed,
                    corr_id=corr_id,
                    lease_ttl_seconds=effective_lease_ttl,
                    heartbeat_interval_seconds=heartbeat_interval_seconds,
                    budget_override=budget_override,
                    before_commit_hook=before_commit_hook,
                )
                outcome = replace(
                    outcome,
                    trace_id=task.trace_id,
                    correlation_id=corr_id,
                )
            except (StaleWorkerClaimError, StaleClaimEpochFencedError) as exc:
                self._audit_service.record_event(
                    correlation_id=corr_id,
                    tenant_id=task.tenant_id,
                    task_id=task.task_id,
                    event_type="agent.turn.lease_lost",
                    actor=claimed.worker_id,
                    outcome=AuditOutcome.FAILURE,
                    details={
                        "worker_id": claimed.worker_id,
                        "claim_epoch": claimed.claim_epoch,
                        "error_type": type(exc).__name__,
                    },
                )
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "agent.turn.lease_lost",
                    f"Aborted MOD-04 turn cleanly after losing worker claim ({type(exc).__name__})",
                    module="MOD-04",
                    task_id=task.task_id,
                    trace_id=task.trace_id,
                    correlation_id=corr_id,
                    duration_ms=(time.monotonic() - wall_started) * 1000.0,
                    metadata={
                        "agent_id": task.agent_id,
                        "worker_id": claimed.worker_id,
                        "claim_epoch": claimed.claim_epoch,
                        "error_type": type(exc).__name__,
                    },
                )
                raise
            except BaseException as exc:
                log_event(
                    _LOGGER,
                    logging.ERROR,
                    "agent.turn.exception",
                    f"Unhandled exception during MOD-04 turn ({type(exc).__name__})",
                    module="MOD-04",
                    task_id=task.task_id,
                    trace_id=task.trace_id,
                    correlation_id=corr_id,
                    duration_ms=(time.monotonic() - wall_started) * 1000.0,
                    metadata={
                        "agent_id": task.agent_id,
                        "worker_id": claimed.worker_id,
                        "claim_epoch": claimed.claim_epoch,
                        "error_type": type(exc).__name__,
                    },
                    exc_info=True,
                )
                raise

            duration_ms = (time.monotonic() - wall_started) * 1000.0
            if outcome.status == TaskStatus.COMPLETED:
                event_name = "agent.turn.completed"
                lvl = logging.INFO
            elif outcome.status == TaskStatus.WAITING_FOR_USER:
                event_name = "agent.turn.suspended"
                lvl = logging.INFO
            else:
                event_name = "agent.turn.failed"
                lvl = logging.ERROR
            turn_log_meta: dict[str, Any] = {
                "agent_id": task.agent_id,
                "worker_id": claimed.worker_id,
                "claim_epoch": claimed.claim_epoch,
                "status": outcome.status.value,
                "steps_used": outcome.usage.steps_used,
                "llm_calls": outcome.usage.steps_used,
                "prompt_tokens": outcome.usage.prompt_tokens,
                "completion_tokens": outcome.usage.completion_tokens,
                "total_tokens": outcome.usage.total_tokens,
                "cumulative_task_tokens": outcome.usage.total_tokens,
                "error_code": outcome.error_code,
                "resumed_from_checkpoint": outcome.resumed_from_checkpoint,
            }
            if outcome.usage.cached_input_tokens is not None:
                turn_log_meta["cached_input_tokens"] = outcome.usage.cached_input_tokens
            if outcome.usage.reasoning_tokens is not None:
                turn_log_meta["reasoning_tokens"] = outcome.usage.reasoning_tokens
            log_event(
                _LOGGER,
                lvl,
                event_name,
                f"Finished MOD-04 turn ({outcome.status.value})",
                module="MOD-04",
                task_id=task.task_id,
                trace_id=task.trace_id,
                correlation_id=corr_id,
                duration_ms=duration_ms,
                metadata=turn_log_meta,
            )
            return outcome

    def _run_claimed_task_core(
        self,
        *,
        claimed: ClaimedTaskWork,
        corr_id: UUID,
        lease_ttl_seconds: float,
        heartbeat_interval_seconds: float | None = None,
        budget_override: TaskBudget | None = None,
        before_commit_hook: Callable[[], None] | None = None,
    ) -> TurnOutcome:
        task = claimed.task
        turn_started_at = self._clock()

        agent = self._agent_registry.get_agent_definition(
            task.agent_id,
            include_disabled=False,
        )
        if agent is None:
            failed = self._task_manager.fail_task_turn(
                task_id=task.task_id,
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                error_code="AGENT_NOT_FOUND_OR_DISABLED",
                error_message=f"Agent {task.agent_id!r} is missing or disabled in MOD-06",
                correlation_id=corr_id,
            )
            return TurnOutcome(
                task_id=task.task_id,
                execution_id=task.execution_id,
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                status=failed.status,
                error_code="AGENT_NOT_FOUND_OR_DISABLED",
                error_message=failed.error_message,
            )

        budget = self._resolve_budget(agent=agent, task=task, budget_override=budget_override)
        latest_tuple = self._checkpointer.saver.get_tuple(
            {"configurable": {"thread_id": task.thread_id, "checkpoint_ns": ""}}
        )
        latest_checkpoint_id = (
            str(latest_tuple.checkpoint["id"]) if latest_tuple is not None else None
        )
        prior_elapsed = 0.0
        if latest_tuple is not None:
            chan_vals = latest_tuple.checkpoint.get("channel_values") or {}
            prior_elapsed = float(chan_vals.get("elapsed_execution_seconds") or 0.0)

        heartbeat = _ActiveLeaseHeartbeat(
            task_manager=self._task_manager,
            task_id=task.task_id,
            worker_id=claimed.worker_id,
            claim_epoch=claimed.claim_epoch,
            lease_ttl_seconds=lease_ttl_seconds,
            heartbeat_interval_seconds=heartbeat_interval_seconds,
            correlation_id=corr_id,
            trace_id=task.trace_id,
        )

        base_configurable: dict[str, Any] = {
            "thread_id": task.thread_id,
            "worker_id": claimed.worker_id,
            "claim_epoch": claimed.claim_epoch,
            "correlation_id": str(corr_id),
            "resume_token_id": (
                str(claimed.resume_token_id) if claimed.resume_token_id else None
            ),
            "approved_approval_id": (
                str(claimed.approved_approval_id) if claimed.approved_approval_id else None
            ),
            "automation_generation": task.automation_generation,
            "model_profile": agent.model_profile,
            "model_selection_id": task.input_payload.get("model_selection_id"),
            "user_preferred_model_id": task.input_payload.get("user_preferred_model_id"),
            "turn_started_at": turn_started_at,
            "prior_elapsed_seconds": prior_elapsed,
            "lease_guard": heartbeat.assert_lease_alive,
            "reconstruct_working_state_from_db": bool(claimed.is_recovery or claimed.is_resume),
        }

        resumed_from_ckpt = False
        with heartbeat:
            if claimed.is_resume:
                verified_ckpt_id = task.current_checkpoint_id
                if not verified_ckpt_id or not self._checkpointer.verify_checkpoint(
                    task.thread_id, verified_ckpt_id, require_interrupt=True
                ):
                    heartbeat.stop()
                    failed = self._task_manager.fail_task_turn(
                        task_id=task.task_id,
                        worker_id=claimed.worker_id,
                        claim_epoch=claimed.claim_epoch,
                        error_code="TASK_NOT_RESUMABLE",
                        error_message=(
                            f"Verified __interrupt__ checkpoint missing for thread {task.thread_id}"
                        ),
                        correlation_id=corr_id,
                    )
                    return TurnOutcome(
                        task_id=task.task_id,
                        execution_id=task.execution_id,
                        worker_id=claimed.worker_id,
                        claim_epoch=claimed.claim_epoch,
                        status=failed.status,
                        error_code="TASK_NOT_RESUMABLE",
                        error_message=failed.error_message,
                    )
                resumed_from_ckpt = True
                if (
                    claimed.is_recovery
                    and latest_checkpoint_id is not None
                    and latest_checkpoint_id != verified_ckpt_id
                ):
                    # Resumed turn already moved past interrupt() before worker crashed: resume from latest.
                    output = self._graph.invoke(None, config={"configurable": base_configurable})
                else:
                    resume_cfg: RunnableConfig = {
                        "configurable": {
                            **base_configurable,
                            "checkpoint_ns": "",
                            "checkpoint_id": verified_ckpt_id,
                        }
                    }
                    output = self._graph.invoke(
                        Command(resume=dict(claimed.interaction_response or {})),
                        config=resume_cfg,
                    )
            elif claimed.is_recovery and latest_tuple is not None:
                interrupt_ckpt = self._checkpointer.get_latest_interrupt_checkpoint_id(
                    task.thread_id
                )
                if (
                    task.status == TaskStatus.SUSPENDING_FOR_USER
                    and task.active_interaction_id is not None
                    and interrupt_ckpt is not None
                    and self._checkpointer.verify_checkpoint(
                        task.thread_id, interrupt_ckpt, require_interrupt=True
                    )
                ):
                    heartbeat.assert_lease_alive()
                    heartbeat.stop()
                    waiting_task = self._task_manager.commit_suspension_waiting(
                        task_id=task.task_id,
                        interaction_id=task.active_interaction_id,
                        worker_id=claimed.worker_id,
                        claim_epoch=claimed.claim_epoch,
                        checkpoint_id=interrupt_ckpt,
                        correlation_id=corr_id,
                    )
                    return TurnOutcome(
                        task_id=task.task_id,
                        execution_id=task.execution_id,
                        worker_id=claimed.worker_id,
                        claim_epoch=claimed.claim_epoch,
                        status=waiting_task.status,
                        checkpoint_id=interrupt_ckpt,
                        interaction_id=task.active_interaction_id,
                        usage=BudgetUsage(elapsed_seconds=prior_elapsed),
                    )
                output = self._graph.invoke(None, config={"configurable": base_configurable})
            else:
                initial_state = self._build_initial_state(agent=agent, task=task, budget=budget)
                output = self._graph.invoke(
                    initial_state, config={"configurable": base_configurable}
                )

            heartbeat.assert_lease_alive()
            elapsed_total = prior_elapsed + max(0.0, self._clock() - turn_started_at)
            usage = _extract_usage(output, elapsed_total)

            if before_commit_hook is not None:
                before_commit_hook()

            heartbeat.assert_lease_alive()
            heartbeat.stop()

        return self._finalize_turn(
            claimed=claimed,
            output=output,
            usage=usage,
            resumed_from_checkpoint=resumed_from_ckpt,
            correlation_id=corr_id,
        )

    def _finalize_turn(
        self,
        *,
        claimed: ClaimedTaskWork,
        output: Mapping[str, Any],
        usage: BudgetUsage,
        resumed_from_checkpoint: bool,
        correlation_id: UUID,
    ) -> TurnOutcome:
        task = claimed.task

        if "__interrupt__" in output:
            ckpt_id = self._checkpointer.get_latest_interrupt_checkpoint_id(task.thread_id)
            if not ckpt_id or not self._checkpointer.verify_checkpoint(
                task.thread_id, ckpt_id, require_interrupt=True
            ):
                failed = self._task_manager.fail_task_turn(
                    task_id=task.task_id,
                    worker_id=claimed.worker_id,
                    claim_epoch=claimed.claim_epoch,
                    error_code="CHECKPOINT_INTERRUPT_MISSING",
                    error_message="LangGraph interrupted without verifiable Postgres checkpoint",
                    correlation_id=correlation_id,
                )
                return TurnOutcome(
                    task_id=task.task_id,
                    execution_id=task.execution_id,
                    worker_id=claimed.worker_id,
                    claim_epoch=claimed.claim_epoch,
                    status=failed.status,
                    resumed_from_checkpoint=resumed_from_checkpoint,
                    usage=usage,
                    error_code="CHECKPOINT_INTERRUPT_MISSING",
                    error_message=failed.error_message,
                )

            refreshed = self._task_manager.require_task(task.task_id)
            interaction_id = refreshed.active_interaction_id
            if interaction_id is None:
                raise RuntimeError(
                    f"Task {task.task_id} interrupted without active_interaction_id"
                )
            self._task_manager.commit_suspension_waiting(
                task_id=task.task_id,
                interaction_id=interaction_id,
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                checkpoint_id=ckpt_id,
                correlation_id=correlation_id,
            )
            approval_id = self._lookup_approval_id_for_interaction(interaction_id)
            self._audit_service.record_event(
                correlation_id=correlation_id,
                tenant_id=task.tenant_id,
                task_id=task.task_id,
                interaction_id=interaction_id,
                event_type="agent.turn.suspended",
                actor=claimed.worker_id,
                outcome=AuditOutcome.INFO,
                details={
                    "checkpoint_id": ckpt_id,
                    "approval_id": str(approval_id) if approval_id else None,
                    "usage": usage.to_dict(),
                },
            )
            return TurnOutcome(
                task_id=task.task_id,
                execution_id=task.execution_id,
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                status=TaskStatus.WAITING_FOR_USER,
                checkpoint_id=ckpt_id,
                interaction_id=interaction_id,
                approval_id=approval_id,
                resumed_from_checkpoint=resumed_from_checkpoint,
                usage=usage,
            )

        halt_reason = output.get("halt_reason")
        halt_message = str(output.get("halt_message") or halt_reason or "")
        if halt_reason == "CANCELLED_AFTER_EXTERNAL_COMMIT":
            return TurnOutcome(
                task_id=task.task_id,
                execution_id=task.execution_id,
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                status=TaskStatus.CANCELLED_AFTER_EXTERNAL_COMMIT,
                resumed_from_checkpoint=resumed_from_checkpoint,
                usage=usage,
            )

        if halt_reason == "TASK_CANCELLED":
            current = self._task_manager.require_task(task.task_id)
            if current.status in TERMINAL_TASK_STATUSES:
                final_status = current.status
            elif current.cancellation_requested:
                final_status = self._task_manager.complete_task_turn(
                    task_id=task.task_id,
                    worker_id=claimed.worker_id,
                    claim_epoch=claimed.claim_epoch,
                    result_payload={"cancelled": True, "usage": usage.to_dict()},
                    correlation_id=correlation_id,
                ).status
            else:
                final_status = self._task_manager.fail_task_turn(
                    task_id=task.task_id,
                    worker_id=claimed.worker_id,
                    claim_epoch=claimed.claim_epoch,
                    error_code="TASK_CANCELLED",
                    error_message=halt_message,
                    correlation_id=correlation_id,
                ).status
            return TurnOutcome(
                task_id=task.task_id,
                execution_id=task.execution_id,
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                status=final_status,
                resumed_from_checkpoint=resumed_from_checkpoint,
                usage=usage,
                error_code="TASK_CANCELLED",
                error_message=halt_message,
            )

        if halt_reason is not None:
            raw_verif = output.get("verification_summary")
            verif_dict = dict(raw_verif) if isinstance(raw_verif, Mapping) else None
            verif_status = (
                VerificationStatus(str(verif_dict["status"]))
                if verif_dict is not None and verif_dict.get("status")
                else None
            )
            failed = self._task_manager.fail_task_turn(
                task_id=task.task_id,
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                error_code=str(halt_reason),
                error_message=halt_message,
                correlation_id=correlation_id,
            )
            event_type = (
                "agent.budget.exceeded"
                if str(halt_reason).startswith("BUDGET_EXCEEDED_")
                else "agent.turn.failed"
            )
            self._audit_service.record_event(
                correlation_id=correlation_id,
                tenant_id=task.tenant_id,
                task_id=task.task_id,
                event_type=event_type,
                actor=claimed.worker_id,
                outcome=AuditOutcome.FAILURE,
                details={
                    "error_code": str(halt_reason),
                    "error_message": halt_message,
                    "verification_status": verif_status.value if verif_status else None,
                    "usage": usage.to_dict(),
                },
            )
            return TurnOutcome(
                task_id=task.task_id,
                execution_id=task.execution_id,
                worker_id=claimed.worker_id,
                claim_epoch=claimed.claim_epoch,
                status=failed.status,
                resumed_from_checkpoint=resumed_from_checkpoint,
                usage=usage,
                error_code=str(halt_reason),
                error_message=halt_message,
                verification_status=verif_status,
                verification_summary=verif_dict,
            )

        final_answer = str(output.get("final_answer") or "")
        ckpt_latest = self._checkpointer.get_latest_checkpoint_id(task.thread_id)
        raw_verif = output.get("verification_summary")
        if isinstance(raw_verif, Mapping):
            verif_dict = dict(raw_verif)
        else:
            verif_dict = self._task_manager.summarize_task_verification(
                task.task_id, tenant_id=task.tenant_id
            ).to_dict()
        verif_status = VerificationStatus(
            str(verif_dict.get("status") or VerificationStatus.NOT_REQUIRED.value)
        )
        completed_turn_messages = None
        if self._settings.conversation_memory_enabled and task.conversation_id is not None:
            raw_msgs = output.get("messages") or []
            start_idx = int(output.get("turn_history_start_index") or 1)
            slice_raw = raw_msgs[start_idx:] if start_idx < len(raw_msgs) else []
            turn_model_msgs = [ModelMessage.from_dict(m) for m in slice_raw if isinstance(m, Mapping)]
            if not turn_model_msgs:
                fallback_goal = str(
                    task.input_payload.get("goal")
                    or task.input_payload.get("prompt")
                    or task.title
                    or ""
                )
                turn_model_msgs = [
                    ModelMessage(role=ModelRole.USER, content=fallback_goal),
                    ModelMessage(role=ModelRole.ASSISTANT, content=final_answer),
                ]
            completed_turn_messages = compact_completed_turn_messages(
                turn_model_msgs,
                budget=self._conversation_context_assembler.budget,
            )
        completed = self._task_manager.complete_task_turn(
            task_id=task.task_id,
            worker_id=claimed.worker_id,
            claim_epoch=claimed.claim_epoch,
            result_payload={
                "final_answer": final_answer,
                "last_tool_result": output.get("last_tool_result"),
                "verification": verif_dict,
                "usage": usage.to_dict(),
                "steps_executed": output.get("steps_executed", []),
            },
            completed_turn_messages=completed_turn_messages,
            correlation_id=correlation_id,
        )
        self._audit_service.record_event(
            correlation_id=correlation_id,
            tenant_id=task.tenant_id,
            task_id=task.task_id,
            event_type="agent.turn.completed",
            actor=claimed.worker_id,
            outcome=AuditOutcome.SUCCESS,
            details={
                "provider": output.get("active_model_provider") or self._model_adapter.provider_name,
                "model_name": output.get("active_model_name") or self._model_adapter.model_name,
                "checkpoint_id": ckpt_latest,
                "verification_status": verif_status.value,
                "usage": usage.to_dict(),
            },
        )
        return TurnOutcome(
            task_id=task.task_id,
            execution_id=task.execution_id,
            worker_id=claimed.worker_id,
            claim_epoch=claimed.claim_epoch,
            status=completed.status,
            final_answer=final_answer,
            checkpoint_id=ckpt_latest,
            resumed_from_checkpoint=resumed_from_checkpoint,
            usage=usage,
            verification_status=verif_status,
            verification_summary=verif_dict,
        )

    def _resolve_budget(
        self,
        *,
        agent: AgentDefinition,
        task: TaskRecord,
        budget_override: TaskBudget | None,
    ) -> TaskBudget:
        if budget_override is not None:
            return budget_override
        raw = dict(task.input_payload.get("budget") or {})
        default_steps = min(agent.max_steps_per_turn, self._settings.default_max_steps_per_task)
        default_tokens = min(agent.max_tokens_per_turn, self._settings.default_max_tokens_per_task)
        resolved_max_tokens = int(raw.get("max_tokens", default_tokens))
        if "max_tokens_per_call" in raw:
            raw_per_call = raw.get("max_tokens_per_call")
            resolved_max_tokens_per_call = int(raw_per_call) if raw_per_call is not None else None
        else:
            resolved_max_tokens_per_call = self._settings.default_max_tokens_per_call
        return TaskBudget(
            max_steps=int(raw.get("max_steps", default_steps)),
            max_tokens=resolved_max_tokens,
            max_tokens_per_call=resolved_max_tokens_per_call,
            max_execution_seconds=float(
                raw.get("max_execution_seconds", self._settings.default_max_execution_seconds)
            ),
            max_spend_usd=float(
                raw.get("max_spend_usd", self._settings.max_inference_spend_usd_per_task)
            ),
            max_safe_tool_retries=int(raw.get("max_safe_tool_retries", 2)),
            max_verification_probes_per_task=int(
                raw.get(
                    "max_verification_probes_per_task",
                    self._settings.max_verification_probes_per_task,
                )
            ),
        )

    def _build_initial_state(
        self,
        *,
        agent: AgentDefinition,
        task: TaskRecord,
        budget: TaskBudget,
    ) -> AgentRuntimeState:
        goal = str(
            task.input_payload.get("goal")
            or task.input_payload.get("prompt")
            or task.title
            or ""
        )
        default_target = str(
            task.input_payload.get("target_resource")
            or task.input_payload.get("default_target_resource")
            or "default"
        )
        tool_targets = {
            str(k): str(v)
            for k, v in dict(task.input_payload.get("tool_target_resources") or {}).items()
        }
        raw_caps = task.input_payload.get("channel_capabilities")
        supports_interactive_choices = bool(
            isinstance(raw_caps, Mapping)
            and raw_caps.get("supports_interactive_choices") is True
        )
        bundle = self._context_manager.build_startup_context(
            agent=agent,
            task=task,
            task_manager=self._task_manager,
            goal=goal,
        )
        system_prompt_text = bundle.system_prompt_text
        loaded_prompt = bundle.loaded_prompt
        history_messages = [m.to_dict() for m in bundle.history_messages]
        active_conversation_id = bundle.conversation_id
        has_conversation_summary = bundle.has_conversation_summary
        working_state = bundle.working_state
        reconstructed_step_seq = (
            len(working_state.completed_steps)
            + len(working_state.uncertain_outcomes)
            + len(working_state.significant_errors)
            if working_state.reconstructed_from_db
            else 0
        )
        initial_messages = [
            ModelMessage(role=ModelRole.SYSTEM, content=system_prompt_text).to_dict(),
            *history_messages,
            ModelMessage(role=ModelRole.USER, content=goal).to_dict(),
        ]
        turn_history_start_index = 1 + len(history_messages)
        return {
            "task_id": str(task.task_id),
            "execution_id": str(task.execution_id),
            "tenant_id": str(task.tenant_id),
            "owner_user_id": str(task.owner_user_id),
            "agent_id": agent.agent_id,
            "instance_id": self._instance_id,
            "conversation_id": active_conversation_id,
            "turn_history_start_index": turn_history_start_index,
            "has_conversation_summary": has_conversation_summary,
            "goal": goal,
            "supports_interactive_choices": supports_interactive_choices,
            "interactions_used": 0,
            "default_target_resource": default_target,
            "tool_target_resources": tool_targets,
            "messages": initial_messages,
            "pending_tool_call": None,
            "queued_tool_calls": [],
            "tool_step_seq": reconstructed_step_seq,
            "pending_approval_id": None,
            "pending_clarification": None,
            "tool_retry_count": 0,
            "last_tool_result": None,
            "stored_output_refs": list(working_state.stored_output_refs),
            "tool_output_refs_by_call_id": {},
            "task_working_state": working_state.to_dict(),
            "startup_context_sections": [
                {"title": sec.title, "content": sec.content}
                for sec in bundle.startup_context_sections
            ],
            "startup_memory_metrics": (
                bundle.startup_memory_result.to_log_dict()
                if bundle.startup_memory_result is not None
                else None
            ),
            "enabled_tool_families": [],
            "tool_discovery_calls_used": 0,
            "pending_step_verification": None,
            "step_verifications": [],
            "verification_recovery_attempts": 0,
            "goal_verification_recovery_attempts": 0,
            "blocked_non_idempotent_tools": list(working_state.blocked_non_idempotent_tool_ids()),
            "verification_summary": None,
            "budget": budget.to_dict(),
            "steps_used": 0,
            "prompt_tokens_used": 0,
            "completion_tokens_used": 0,
            "total_tokens_used": 0,
            "cached_input_tokens_used": None,
            "reasoning_tokens_used": None,
            "estimated_spend_usd": 0.0,
            "prior_elapsed_seconds": 0.0,
            "elapsed_execution_seconds": 0.0,
            "active_model_provider": None,
            "active_model_name": None,
            "prompt_version": loaded_prompt.version,
            "prompt_content_hash": loaded_prompt.content_hash,
            "final_answer": None,
            "halt_reason": None,
            "halt_message": None,
            "steps_executed": [],
        }

    def _lookup_approval_id_for_interaction(self, interaction_id: UUID) -> UUID | None:
        with self._pools.app_connection() as conn:
            row = conn.execute(
                """
                SELECT approval_id
                FROM orbi_app.approval_requests
                WHERE interaction_id = %s
                """,
                (interaction_id,),
            ).fetchone()
            return row["approval_id"] if row is not None else None
