"""MOD-04: ContextManager facade and derived TaskWorkingState projection (CM-1).

Strict state-ownership boundary:
- ``MOD-03`` owns tasks, conversations, interactions, and task lifecycle state.
- ``MOD-08`` owns execution receipts (``step_execution_receipts``), approvals, and action outcomes.
- ``MOD-04`` owns this derived ``TaskWorkingState`` projection and prompt/context assembly.

``TaskWorkingState`` is NEVER persisted as a separate authoritative record. It is derived from
authoritative PostgreSQL rows (on task startup, resume, or crash recovery) and updated
incrementally in the transient LangGraph scratchpad during active turns.
"""

from __future__ import annotations

from datetime import datetime
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol
from uuid import UUID

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event, sanitize_log_text
from orbi.modules.mod03_tasks import TaskManager, TaskRecord
from orbi.modules.mod10_memory.models import MemoryAuthContext
from orbi.modules.mod04_runtime.context_budget import (
    BudgetedContextResult,
    estimate_tool_declarations_tokens,
    prepare_budgeted_context,
)
from orbi.modules.mod04_runtime.conversation_context import (
    AssembledConversationContext,
    ConversationContextAssembler,
    ConversationContextBudget,
)
from orbi.modules.mod04_runtime.memory_context import MemoryContextAssembler
from orbi.modules.mod04_runtime.memory_startup import (
    StartupMemoryContextProvider,
    StartupMemoryContextResult,
)
from orbi.modules.mod04_runtime.model_adapter import _build_provider_tool_definitions
from orbi.modules.mod04_runtime.models import (
    ModelMessage,
    ModelRole,
    TaskBudget,
    ToolSchemaSpec,
)
from orbi.modules.mod04_runtime.prompts import (
    LoadedPrompt,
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
from orbi.modules.mod04_runtime.tool_outputs import RUNTIME_READ_TOOL_OUTPUT_ACTION
from orbi.modules.mod06_agent_registry import AgentDefinition

_LOGGER = logging.getLogger("orbi.mod04_runtime")

_MAX_RENDERED_WORKING_STATE_CHARS = 1800
_MAX_COMPLETED_STEPS_DISPLAYED = 12
_MAX_ERRORS_DISPLAYED = 5
_HANDLE_SCALAR_KEYS: tuple[str, ...] = (
    "hwnd",
    "snapshot_id",
    "ref_id",
    "target_ref",
    "browser_session_id",
    "session_id",
    "url",
    "note_id",
    "memory_unit_id",
    "title",
    "process_name",
)
_OUTCOME_SUMMARY_KEYS: tuple[str, ...] = (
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
    "saved",
    "count",
    "value_length",
    "read_back_length",
)


def _safe_scalar_text(value: Any, *, max_len: int = 120) -> Any:
    if isinstance(value, str):
        cleaned = sanitize_log_text(value.strip(), max_string_len=max_len)
        return cleaned[:max_len]
    return value


def extract_handles_and_summary(
    sanitized_output: Any,
) -> tuple[dict[str, Any], str]:
    """Extract compact structural handles and a brief factual outcome summary from a receipt."""
    handles: dict[str, Any] = {}
    outcome_bits: list[str] = []
    if not isinstance(sanitized_output, Mapping):
        return handles, "completed"
    if sanitized_output.get("_pruned") is True:
        return handles, "completed (output pruned)"

    for key in _HANDLE_SCALAR_KEYS:
        val = sanitized_output.get(key)
        if val is not None and not isinstance(val, (dict, list)):
            handles[key] = _safe_scalar_text(val, max_len=120)

    win = sanitized_output.get("window")
    if isinstance(win, Mapping):
        for wkey in ("hwnd", "process_name", "title"):
            val = win.get(wkey)
            if val is not None and not isinstance(val, (dict, list)) and wkey not in handles:
                handles[wkey] = _safe_scalar_text(val, max_len=120)

    for key in _OUTCOME_SUMMARY_KEYS:
        val = sanitized_output.get(key)
        if val is not None and not isinstance(val, (dict, list)):
            outcome_bits.append(f"{key}={_safe_scalar_text(val, max_len=64)}")

    return handles, (", ".join(outcome_bits[:5]) if outcome_bits else "completed")


@dataclass(frozen=True)
class CompletedStepProjection:
    """Derived projection of one ``CONFIRMED_SUCCESS`` MOD-08 execution receipt."""

    receipt_id: str
    logical_step_id: str
    tool_id: str
    tool_version: str
    status: str = "CONFIRMED_SUCCESS"
    receipt_kind: str = "ACTION"
    provenance: str = "untrusted_external"
    output_pruned: bool = False
    key_handles: dict[str, Any] = field(default_factory=dict)
    outcome_summary: str = "completed"

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "logical_step_id": self.logical_step_id,
            "tool_id": self.tool_id,
            "tool_version": self.tool_version,
            "status": self.status,
            "receipt_kind": self.receipt_kind,
            "provenance": self.provenance,
            "output_pruned": self.output_pruned,
            "key_handles": dict(self.key_handles),
            "outcome_summary": self.outcome_summary,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> CompletedStepProjection:
        return cls(
            receipt_id=str(data["receipt_id"]),
            logical_step_id=str(data["logical_step_id"]),
            tool_id=str(data["tool_id"]),
            tool_version=str(data.get("tool_version") or "1.0.0"),
            status=str(data.get("status") or "CONFIRMED_SUCCESS"),
            receipt_kind=str(data.get("receipt_kind") or "ACTION"),
            provenance=str(data.get("provenance") or "untrusted_external"),
            output_pruned=bool(data.get("output_pruned", False)),
            key_handles=dict(data.get("key_handles") or {}),
            outcome_summary=str(data.get("outcome_summary") or "completed"),
        )


@dataclass(frozen=True)
class UncertainOutcomeProjection:
    """Derived projection of an ``UNKNOWN_OUTCOME`` or uncertain non-idempotent receipt."""

    receipt_id: str
    logical_step_id: str
    tool_id: str
    action_idempotency_key: str
    external_idempotency_mode: str
    status: str
    error_code: str | None = None
    do_not_retry: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "logical_step_id": self.logical_step_id,
            "tool_id": self.tool_id,
            "action_idempotency_key": self.action_idempotency_key,
            "external_idempotency_mode": self.external_idempotency_mode,
            "status": self.status,
            "error_code": self.error_code,
            "do_not_retry": self.do_not_retry,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> UncertainOutcomeProjection:
        return cls(
            receipt_id=str(data["receipt_id"]),
            logical_step_id=str(data["logical_step_id"]),
            tool_id=str(data["tool_id"]),
            action_idempotency_key=str(data.get("action_idempotency_key") or ""),
            external_idempotency_mode=str(
                data.get("external_idempotency_mode") or "NON_IDEMPOTENT_NO_RECONCILE"
            ),
            status=str(data.get("status") or "UNKNOWN_OUTCOME"),
            error_code=str(data["error_code"]) if data.get("error_code") is not None else None,
            do_not_retry=bool(data.get("do_not_retry", True)),
        )


@dataclass(frozen=True)
class PendingInteractionProjection:
    """Derived projection of a pending MOD-03 interaction or ADR-004 approval request."""

    interaction_id: str
    interaction_type: str
    status: str
    approval_id: str | None = None
    tool_id: str | None = None
    target_resource: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "interaction_id": self.interaction_id,
            "interaction_type": self.interaction_type,
            "status": self.status,
            "approval_id": self.approval_id,
            "tool_id": self.tool_id,
            "target_resource": self.target_resource,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> PendingInteractionProjection:
        return cls(
            interaction_id=str(data["interaction_id"]),
            interaction_type=str(data["interaction_type"]),
            status=str(data.get("status") or "PENDING"),
            approval_id=str(data["approval_id"]) if data.get("approval_id") is not None else None,
            tool_id=str(data["tool_id"]) if data.get("tool_id") is not None else None,
            target_resource=(
                str(data["target_resource"]) if data.get("target_resource") is not None else None
            ),
        )


@dataclass(frozen=True)
class StepErrorProjection:
    """Derived projection of a confirmed failed MOD-08 execution receipt."""

    receipt_id: str
    logical_step_id: str
    tool_id: str
    status: str
    error_code: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "logical_step_id": self.logical_step_id,
            "tool_id": self.tool_id,
            "status": self.status,
            "error_code": self.error_code,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> StepErrorProjection:
        return cls(
            receipt_id=str(data["receipt_id"]),
            logical_step_id=str(data["logical_step_id"]),
            tool_id=str(data["tool_id"]),
            status=str(data["status"]),
            error_code=str(data["error_code"]) if data.get("error_code") is not None else None,
        )


@dataclass(frozen=True)
class TaskWorkingState:
    """Derived, JSON-serializable structured working state for an active or recovered task."""

    task_id: str
    execution_id: str
    goal: str
    reconstructed_from_db: bool = False
    completed_steps: tuple[CompletedStepProjection, ...] = ()
    active_handles: dict[str, Any] = field(default_factory=dict)
    pending_approvals: tuple[PendingInteractionProjection, ...] = ()
    unresolved_dependencies: tuple[PendingInteractionProjection, ...] = ()
    significant_errors: tuple[StepErrorProjection, ...] = ()
    uncertain_outcomes: tuple[UncertainOutcomeProjection, ...] = ()
    stored_output_refs: tuple[str, ...] = ()

    def has_material_state(self) -> bool:
        """Return ``True`` when at least one derived fact exists beyond an empty fresh task."""
        return bool(
            self.completed_steps
            or self.active_handles
            or self.pending_approvals
            or self.unresolved_dependencies
            or self.significant_errors
            or self.uncertain_outcomes
        )

    def blocked_non_idempotent_tool_ids(self) -> tuple[str, ...]:
        """Return tool IDs that must NEVER be blindly retried due to uncertain non-idempotent outcomes."""
        seen: list[str] = []
        for item in self.uncertain_outcomes:
            if item.do_not_retry and item.tool_id not in seen:
                seen.append(item.tool_id)
        return tuple(seen)

    def with_completed_step(self, step: CompletedStepProjection) -> TaskWorkingState:
        """Return a new projection incorporating a newly committed ``CONFIRMED_SUCCESS`` step."""
        existing = [s for s in self.completed_steps if s.receipt_id != step.receipt_id]
        existing.append(step)
        merged_handles = dict(self.active_handles)
        merged_handles.update(step.key_handles)
        refs = list(self.stored_output_refs)
        if not step.output_pruned and step.receipt_id not in refs:
            refs.append(step.receipt_id)
        return TaskWorkingState(
            task_id=self.task_id,
            execution_id=self.execution_id,
            goal=self.goal,
            reconstructed_from_db=self.reconstructed_from_db,
            completed_steps=tuple(existing),
            active_handles=merged_handles,
            pending_approvals=self.pending_approvals,
            unresolved_dependencies=self.unresolved_dependencies,
            significant_errors=self.significant_errors,
            uncertain_outcomes=self.uncertain_outcomes,
            stored_output_refs=tuple(refs),
        )

    def with_step_error(self, error: StepErrorProjection) -> TaskWorkingState:
        """Return a new projection recording a significant step failure."""
        existing = [e for e in self.significant_errors if e.receipt_id != error.receipt_id]
        existing.append(error)
        return TaskWorkingState(
            task_id=self.task_id,
            execution_id=self.execution_id,
            goal=self.goal,
            reconstructed_from_db=self.reconstructed_from_db,
            completed_steps=self.completed_steps,
            active_handles=dict(self.active_handles),
            pending_approvals=self.pending_approvals,
            unresolved_dependencies=self.unresolved_dependencies,
            significant_errors=tuple(existing[-_MAX_ERRORS_DISPLAYED:]),
            uncertain_outcomes=self.uncertain_outcomes,
            stored_output_refs=self.stored_output_refs,
        )

    def render_prompt_section(
        self,
        *,
        max_chars: int = _MAX_RENDERED_WORKING_STATE_CHARS,
    ) -> PromptSection | None:
        """Render a concise, deterministic prompt section for recovery or compacted reasoning."""
        if not self.has_material_state():
            return None

        lines: list[str] = [
            "Authoritative PostgreSQL task state projection (do NOT repeat confirmed steps; "
            "never blindly retry UNKNOWN_OUTCOME actions):"
        ]
        if self.completed_steps:
            displayed = self.completed_steps[-_MAX_COMPLETED_STEPS_DISPLAYED:]
            omitted = len(self.completed_steps) - len(displayed)
            lines.append("Completed actions:")
            if omitted > 0:
                lines.append(f"- ({omitted} earlier confirmed steps omitted)")
            for step in displayed:
                ref_note = (
                    "output=pruned"
                    if step.output_pruned
                    else f"output_ref={step.receipt_id}"
                )
                lines.append(
                    f"- {step.logical_step_id}: {step.tool_id} ({step.outcome_summary}; {ref_note})"
                )

        if self.active_handles:
            handle_bits = [
                f"{k}={_safe_scalar_text(v, max_len=80)}"
                for k, v in sorted(self.active_handles.items())
            ]
            lines.append("Active handles: " + ", ".join(handle_bits[:10]))

        if self.uncertain_outcomes:
            lines.append("UNCERTAIN OUTCOMES (DO NOT BLINDLY RETRY):")
            for unc in self.uncertain_outcomes:
                err_txt = f", error_code={unc.error_code}" if unc.error_code else ""
                lines.append(
                    f"- {unc.logical_step_id}: {unc.tool_id} status={unc.status} "
                    f"mode={unc.external_idempotency_mode} receipt_id={unc.receipt_id}{err_txt}"
                )

        if self.pending_approvals:
            lines.append("Pending approvals:")
            for app in self.pending_approvals:
                lines.append(
                    f"- approval_id={app.approval_id} tool={app.tool_id} "
                    f"target={app.target_resource} status={app.status}"
                )

        if self.unresolved_dependencies:
            lines.append("Unresolved interactions:")
            for dep in self.unresolved_dependencies:
                lines.append(
                    f"- interaction_id={dep.interaction_id} type={dep.interaction_type} "
                    f"status={dep.status}"
                )

        if self.significant_errors:
            lines.append("Recent errors:")
            for err in self.significant_errors[-_MAX_ERRORS_DISPLAYED:]:
                lines.append(
                    f"- {err.logical_step_id}: {err.tool_id} status={err.status} "
                    f"error_code={err.error_code or 'UNKNOWN'}"
                )

        if self.stored_output_refs:
            lines.append(
                f"Stored outputs retrievable via {RUNTIME_READ_TOOL_OUTPUT_ACTION}: "
                + ", ".join(self.stored_output_refs[-8:])
            )

        body = "\n".join(lines)
        if len(body) > max_chars:
            body = body[: max(64, max_chars - 24)].rstrip() + "\n...[working state clipped]"
        return PromptSection(title="Task Working State", content=body)

    def to_dict(self) -> dict[str, Any]:
        return {
            "task_id": self.task_id,
            "execution_id": self.execution_id,
            "goal": self.goal,
            "reconstructed_from_db": self.reconstructed_from_db,
            "completed_steps": [s.to_dict() for s in self.completed_steps],
            "active_handles": dict(self.active_handles),
            "pending_approvals": [p.to_dict() for p in self.pending_approvals],
            "unresolved_dependencies": [d.to_dict() for d in self.unresolved_dependencies],
            "significant_errors": [e.to_dict() for e in self.significant_errors],
            "uncertain_outcomes": [u.to_dict() for u in self.uncertain_outcomes],
            "stored_output_refs": list(self.stored_output_refs),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> TaskWorkingState:
        return cls(
            task_id=str(data["task_id"]),
            execution_id=str(data["execution_id"]),
            goal=str(data.get("goal") or ""),
            reconstructed_from_db=bool(data.get("reconstructed_from_db", False)),
            completed_steps=tuple(
                CompletedStepProjection.from_dict(s)
                for s in (data.get("completed_steps") or ())
                if isinstance(s, Mapping)
            ),
            active_handles=dict(data.get("active_handles") or {}),
            pending_approvals=tuple(
                PendingInteractionProjection.from_dict(p)
                for p in (data.get("pending_approvals") or ())
                if isinstance(p, Mapping)
            ),
            unresolved_dependencies=tuple(
                PendingInteractionProjection.from_dict(d)
                for d in (data.get("unresolved_dependencies") or ())
                if isinstance(d, Mapping)
            ),
            significant_errors=tuple(
                StepErrorProjection.from_dict(e)
                for e in (data.get("significant_errors") or ())
                if isinstance(e, Mapping)
            ),
            uncertain_outcomes=tuple(
                UncertainOutcomeProjection.from_dict(u)
                for u in (data.get("uncertain_outcomes") or ())
                if isinstance(u, Mapping)
            ),
            stored_output_refs=tuple(str(r) for r in (data.get("stored_output_refs") or ())),
        )


@dataclass(frozen=True)
class StartupContextBundle:
    """Result of ``ContextManager.build_startup_context`` for a newly initialized turn."""

    system_prompt_text: str
    loaded_prompt: LoadedPrompt
    history_messages: tuple[ModelMessage, ...]
    conversation_id: str | None
    has_conversation_summary: bool
    working_state: TaskWorkingState
    assembled_conversation: AssembledConversationContext | None
    startup_context_sections: tuple[PromptSection, ...] = ()
    startup_memory_result: StartupMemoryContextResult | None = None


@dataclass(frozen=True)
class PreparedModelContext:
    """Model-ready messages, sorted tool declarations, and budget metrics."""

    budgeted: BudgetedContextResult
    authorized_tools: tuple[ToolSchemaSpec, ...]
    estimated_tool_schema_tokens: int
    working_state_injected: bool


class PersonalizationProviderPort(Protocol):
    """Structural protocol for read-only M10 personalization context retrieval."""

    def get_personalization_context(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        subject_entity_ids: Sequence[str] = (),
        include_sensitive: bool = False,
        now_utc: datetime | None = None,
    ) -> Any:
        ...


class ContextManager:
    """MOD-04 facade coordinating prompt assembly, conversation context, working state, and budgets."""

    def __init__(
        self,
        *,
        pools: DatabasePools,
        prompt_loader: PromptLoader,
        conversation_assembler: ConversationContextAssembler,
        memory_assembler: MemoryContextAssembler,
        startup_memory_provider: StartupMemoryContextProvider | None = None,
        personalization_provider: PersonalizationProviderPort | None = None,
        conversation_memory_enabled: bool = False,
    ) -> None:
        self._pools = pools
        self._prompt_loader = prompt_loader
        self._conversation_assembler = conversation_assembler
        self._memory_assembler = memory_assembler
        self._startup_memory_provider = startup_memory_provider
        self._personalization_provider = personalization_provider
        self._conversation_memory_enabled = bool(conversation_memory_enabled)

    @property
    def conversation_assembler(self) -> ConversationContextAssembler:
        """Return the configured ``ConversationContextAssembler``."""
        return self._conversation_assembler

    @property
    def memory_assembler(self) -> MemoryContextAssembler:
        """Return the configured ``MemoryContextAssembler``."""
        return self._memory_assembler

    @property
    def prompt_loader(self) -> PromptLoader:
        """Return the configured ``PromptLoader``."""
        return self._prompt_loader

    def reconstruct_task_working_state(
        self,
        *,
        task_id: UUID,
        execution_id: UUID,
        tenant_id: UUID,
        owner_user_id: UUID,
        goal: str,
        correlation_id: UUID | None = None,
        emit_recovery_log: bool = False,
    ) -> TaskWorkingState:
        """Derive ``TaskWorkingState`` from authoritative PostgreSQL MOD-03 & MOD-08 records.

        Strictly scoped by ``(tenant_id, task_id, owner_user_id)``; never creates or modifies
        authoritative state.
        """
        with self._pools.app_connection() as conn:
            owner_row = conn.execute(
                """
                SELECT task_id, execution_id, status
                FROM orbi_app.tasks
                WHERE task_id = %s
                  AND tenant_id = %s
                  AND owner_user_id = %s
                """,
                (task_id, tenant_id, owner_user_id),
            ).fetchone()
            if owner_row is None:
                return TaskWorkingState(
                    task_id=str(task_id),
                    execution_id=str(execution_id),
                    goal=goal,
                    reconstructed_from_db=False,
                )

            receipt_rows = conn.execute(
                """
                SELECT
                    receipt_id,
                    logical_step_id,
                    tool_id,
                    tool_version,
                    action_idempotency_key,
                    external_idempotency_mode,
                    status,
                    sanitized_output,
                    output_provenance,
                    output_pruned_at,
                    error_code,
                    receipt_kind
                FROM orbi_app.step_execution_receipts
                WHERE task_id = %s
                  AND tenant_id = %s
                ORDER BY created_at ASC, receipt_id ASC
                """,
                (task_id, tenant_id),
            ).fetchall()

            interaction_rows = conn.execute(
                """
                SELECT
                    i.interaction_id,
                    i.interaction_type,
                    i.status,
                    a.approval_id,
                    a.tool_id,
                    a.target_resource,
                    a.status AS approval_status
                FROM orbi_app.interaction_requests i
                LEFT JOIN orbi_app.approval_requests a
                    ON a.interaction_id = i.interaction_id
                WHERE i.task_id = %s
                  AND i.tenant_id = %s
                  AND i.status = 'PENDING'
                ORDER BY i.created_at ASC
                """,
                (task_id, tenant_id),
            ).fetchall()

        completed_steps: list[CompletedStepProjection] = []
        active_handles: dict[str, Any] = {}
        significant_errors: list[StepErrorProjection] = []
        uncertain_outcomes: list[UncertainOutcomeProjection] = []
        stored_output_refs: list[str] = []

        for row in receipt_rows:
            receipt_id_str = str(row["receipt_id"])
            status = str(row["status"])
            logical_step_id = str(row["logical_step_id"])
            tool_id = str(row["tool_id"])
            tool_version = str(row["tool_version"])
            receipt_kind = str(row.get("receipt_kind") or "ACTION")
            mode = str(row.get("external_idempotency_mode") or "NON_IDEMPOTENT_NO_RECONCILE")
            error_code = str(row["error_code"]) if row.get("error_code") is not None else None
            sanitized_output = row.get("sanitized_output")
            output_pruned = row.get("output_pruned_at") is not None or (
                isinstance(sanitized_output, Mapping)
                and sanitized_output.get("_pruned") is True
            )
            raw_prov = row.get("output_provenance")
            provenance = (
                str(raw_prov)
                if raw_prov in ("internal_trusted", "untrusted_external")
                else "untrusted_external"
            )

            if status == "CONFIRMED_SUCCESS":
                handles, outcome_summary = extract_handles_and_summary(sanitized_output)
                active_handles.update(handles)
                completed_steps.append(
                    CompletedStepProjection(
                        receipt_id=receipt_id_str,
                        logical_step_id=logical_step_id,
                        tool_id=tool_id,
                        tool_version=tool_version,
                        status=status,
                        receipt_kind=receipt_kind,
                        provenance=provenance,
                        output_pruned=output_pruned,
                        key_handles=handles,
                        outcome_summary=outcome_summary,
                    )
                )
                if sanitized_output is not None and not output_pruned:
                    stored_output_refs.append(receipt_id_str)
            elif status == "UNKNOWN_OUTCOME" or (
                status == "DISPATCHING" and mode == "NON_IDEMPOTENT_NO_RECONCILE"
            ):
                uncertain_outcomes.append(
                    UncertainOutcomeProjection(
                        receipt_id=receipt_id_str,
                        logical_step_id=logical_step_id,
                        tool_id=tool_id,
                        action_idempotency_key=str(row.get("action_idempotency_key") or ""),
                        external_idempotency_mode=mode,
                        status=status,
                        error_code=error_code,
                        do_not_retry=True,
                    )
                )
            elif status in ("CONFIRMED_FAILURE_TERMINAL", "CONFIRMED_FAILURE_SAFE_TO_RETRY"):
                significant_errors.append(
                    StepErrorProjection(
                        receipt_id=receipt_id_str,
                        logical_step_id=logical_step_id,
                        tool_id=tool_id,
                        status=status,
                        error_code=error_code,
                    )
                )

        pending_approvals: list[PendingInteractionProjection] = []
        unresolved_dependencies: list[PendingInteractionProjection] = []
        for irow in interaction_rows:
            proj = PendingInteractionProjection(
                interaction_id=str(irow["interaction_id"]),
                interaction_type=str(irow["interaction_type"]),
                status=str(irow["status"]),
                approval_id=(
                    str(irow["approval_id"]) if irow.get("approval_id") is not None else None
                ),
                tool_id=str(irow["tool_id"]) if irow.get("tool_id") is not None else None,
                target_resource=(
                    str(irow["target_resource"])
                    if irow.get("target_resource") is not None
                    else None
                ),
            )
            if proj.approval_id is not None or proj.interaction_type == "APPROVAL":
                pending_approvals.append(proj)
            else:
                unresolved_dependencies.append(proj)

        has_db_facts = bool(
            completed_steps
            or uncertain_outcomes
            or significant_errors
            or pending_approvals
            or unresolved_dependencies
        )
        working_state = TaskWorkingState(
            task_id=str(task_id),
            execution_id=str(execution_id),
            goal=goal,
            reconstructed_from_db=has_db_facts,
            completed_steps=tuple(completed_steps),
            active_handles=active_handles,
            pending_approvals=tuple(pending_approvals),
            unresolved_dependencies=tuple(unresolved_dependencies),
            significant_errors=tuple(significant_errors[-_MAX_ERRORS_DISPLAYED:]),
            uncertain_outcomes=tuple(uncertain_outcomes),
            stored_output_refs=tuple(stored_output_refs),
        )

        if emit_recovery_log and has_db_facts:
            log_event(
                _LOGGER,
                logging.INFO,
                "task.recovery.reconstructed",
                (
                    f"Reconstructed TaskWorkingState from PostgreSQL "
                    f"({len(completed_steps)} completed, {len(uncertain_outcomes)} uncertain, "
                    f"{len(pending_approvals)} pending approvals)"
                ),
                module="MOD-04",
                task_id=task_id,
                correlation_id=correlation_id,
                metadata={
                    "completed_steps_count": len(completed_steps),
                    "uncertain_outcomes_count": len(uncertain_outcomes),
                    "pending_approvals_count": len(pending_approvals),
                    "unresolved_dependencies_count": len(unresolved_dependencies),
                    "significant_errors_count": len(significant_errors),
                    "stored_output_refs_count": len(stored_output_refs),
                },
            )
        return working_state

    def build_startup_context(
        self,
        *,
        agent: AgentDefinition,
        task: TaskRecord,
        task_manager: TaskManager,
        goal: str,
        correlation_id: UUID | None = None,
    ) -> StartupContextBundle:
        """Assemble static system prompt, bounded conversation context, and derived working state."""
        system_prompt_text, loaded_prompt = self._prompt_loader.compose_system_prompt(agent=agent)
        history_messages: tuple[ModelMessage, ...] = ()
        active_conversation_id: str | None = None
        has_conversation_summary = False
        assembled_ctx: AssembledConversationContext | None = None
        summary_section: PromptSection | None = None
        existing_summary_text: str | None = None

        if self._conversation_memory_enabled and task.conversation_id is not None:
            snapshot = task_manager.conversations.load_recent_context(
                conversation_id=task.conversation_id,
                tenant_id=task.tenant_id,
                owner_user_id=task.owner_user_id,
                agent_id=agent.agent_id,
                token_budget_hint=self._conversation_assembler.budget.recent_budget_tokens,
            )
            assembled_ctx = self._conversation_assembler.assemble(snapshot)
            if assembled_ctx.summary_section is not None:
                summary_section = assembled_ctx.summary_section
                existing_summary_text = snapshot.summary_text or summary_section.content
                has_conversation_summary = True
            history_messages = assembled_ctx.messages
            active_conversation_id = str(task.conversation_id)
            log_event(
                _LOGGER,
                logging.INFO,
                "conversation.context.assembled",
                f"Assembled recent conversation context ({assembled_ctx.included_turns} turns)",
                module="MOD-04",
                task_id=task.task_id,
                trace_id=task.trace_id,
                correlation_id=correlation_id,
                metadata={
                    "conversation_id": active_conversation_id,
                    "included_turns": assembled_ctx.included_turns,
                    "omitted_turns": assembled_ctx.omitted_turns,
                    "included_messages": assembled_ctx.included_messages,
                    "total_tokens": assembled_ctx.total_tokens,
                    "budget_tokens": assembled_ctx.budget_tokens,
                    "truncated_oversized": assembled_ctx.truncated_oversized,
                    "include_historical_tool_transcripts": (
                        self._conversation_assembler.budget.include_historical_tool_transcripts
                    ),
                },
            )

        # CM-3: Bounded startup preferences + task-relevant memory retrieval via MOD-10 facade.
        startup_mem_res: StartupMemoryContextResult | None = None
        ordered_startup_sections: list[PromptSection] = []
        if self._startup_memory_provider is not None and self._startup_memory_provider.enabled:
            startup_mem_res = self._startup_memory_provider.assemble_for_task(
                tenant_id=task.tenant_id,
                owner_user_id=task.owner_user_id,
                goal=goal,
                existing_summary_text=existing_summary_text,
                task_id=task.task_id,
                correlation_id=correlation_id,
            )
            if startup_mem_res.startup_preferences_section is not None:
                ordered_startup_sections.append(startup_mem_res.startup_preferences_section)
            if startup_mem_res.task_relevant_section is not None:
                ordered_startup_sections.append(startup_mem_res.task_relevant_section)

        # M10: Bounded, fail-closed continuous personalization context for the authenticated user.
        if self._personalization_provider is not None and task.owner_user_id is not None:
            try:
                p_auth = MemoryAuthContext(
                    tenant_id=task.tenant_id,
                    actor_user_id=task.owner_user_id,
                    actor_principal=f"user:{task.owner_user_id}",
                    correlation_id=correlation_id,
                )
                p_resp = self._personalization_provider.get_personalization_context(
                    auth_ctx=p_auth,
                    include_sensitive=False,
                )
                if (
                    p_resp is not None
                    and not getattr(p_resp, "failed_closed", True)
                    and not getattr(p_resp, "is_baseline_fallback", True)
                    and getattr(p_resp, "profile", None) is not None
                ):
                    lines: list[str] = []
                    goal_lower = (goal or "").lower()
                    for entry in p_resp.profile.entries[:10]:
                        if getattr(entry, "is_sensitive", False):
                            continue
                        scope = getattr(entry, "contextual_scope", None)
                        if scope is not None and scope.lower() not in goal_lower:
                            continue
                        origin = "explicit" if getattr(entry, "is_explicit", False) else "inferred"
                        scope_tag = f"[{scope}] " if scope else ""
                        lines.append(f"- {scope_tag}({origin}) {entry.value}")
                    if lines:
                        ordered_startup_sections.append(
                            PromptSection(
                                title="[Continuous Personalization Context]",
                                content="\n".join(lines)[:1200],
                            )
                        )
            except Exception:
                _LOGGER.debug(
                    "Personalization context retrieval failed closed; using baseline",
                    exc_info=True,
                )

        # Deterministic ordering: startup preferences -> task-relevant memories -> Stage B summary.
        if summary_section is not None:
            ordered_startup_sections.append(summary_section)

        working_state = self.reconstruct_task_working_state(
            task_id=task.task_id,
            execution_id=task.execution_id,
            tenant_id=task.tenant_id,
            owner_user_id=task.owner_user_id,
            goal=goal,
            correlation_id=correlation_id,
            emit_recovery_log=True,
        )
        return StartupContextBundle(
            system_prompt_text=system_prompt_text,
            loaded_prompt=loaded_prompt,
            history_messages=history_messages,
            conversation_id=active_conversation_id,
            has_conversation_summary=has_conversation_summary,
            working_state=working_state,
            assembled_conversation=assembled_ctx,
            startup_context_sections=tuple(ordered_startup_sections),
            startup_memory_result=startup_mem_res,
        )

    def prepare_model_request(
        self,
        *,
        raw_messages: Sequence[ModelMessage],
        authorized_tools: Sequence[ToolSchemaSpec],
        authorized_tool_ids: Sequence[str],
        turn_history_start_index: int,
        budget: TaskBudget,
        total_tokens_used: int,
        conversation_id: str | None,
        has_conversation_summary: bool,
        can_request_choice: bool,
        allow_approval_interrupts: bool,
        output_refs_by_call_id: Mapping[str, str],
        working_state: TaskWorkingState | None = None,
        include_working_state_in_prompt: bool = False,
        tool_family_directory_section: PromptSection | None = None,
        startup_context_sections: Sequence[PromptSection] = (),
    ) -> PreparedModelContext:
        """Assemble deterministic tool ordering, dynamic sections, and budgeted messages."""
        # Deterministic tool ordering helps prefix-cache stability without guaranteeing cache hits.
        sorted_tools = tuple(
            sorted(authorized_tools, key=lambda spec: (spec.tool_id, spec.tool_version))
        )
        authorized_set = set(authorized_tool_ids)
        has_notes_tools = any(tid.startswith("notes.") for tid in authorized_set)
        has_memory_search = "memory.search" in authorized_set
        has_memory_remember = "memory.remember" in authorized_set
        has_memory_forget = "memory.forget" in authorized_set
        has_memory_tools = has_memory_search or has_memory_remember or has_memory_forget

        dynamic_sections: list[PromptSection] = []
        mem_section = build_memory_guidance_section(
            has_memory_search=has_memory_search,
            has_memory_remember=has_memory_remember,
            has_memory_forget=has_memory_forget,
            has_notes_tools=has_notes_tools,
        )
        if mem_section is not None:
            dynamic_sections.append(mem_section)
        conv_section = build_conversation_context_guidance_section(
            has_conversation_context=bool(conversation_id),
            has_notes_tools=has_notes_tools,
            has_memory_tools=has_memory_tools,
            has_conversation_summary=bool(has_conversation_summary),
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
                sorted(tid for tid in authorized_set if tid.startswith("desktop."))
            ),
            has_notes_tools=has_notes_tools,
            approvals_enabled=allow_approval_interrupts,
        )
        if desktop_section is not None:
            dynamic_sections.append(desktop_section)
        fs_section = build_filesystem_guidance_section(
            authorized_fs_tool_ids=tuple(
                sorted(tid for tid in authorized_set if tid.startswith("fs."))
            ),
        )
        if fs_section is not None:
            dynamic_sections.append(fs_section)
        proc_section = build_process_guidance_section(
            authorized_process_tool_ids=tuple(
                sorted(tid for tid in authorized_set if tid.startswith("process."))
            ),
        )
        if proc_section is not None:
            dynamic_sections.append(proc_section)
        scr_section = build_screen_guidance_section(
            authorized_screen_tool_ids=tuple(
                sorted(tid for tid in authorized_set if tid.startswith("screen."))
            ),
        )
        if scr_section is not None:
            dynamic_sections.append(scr_section)
        if tool_family_directory_section is not None:
            dynamic_sections.append(tool_family_directory_section)
        # Canonical deterministic order: guidance + tool family directory -> startup preferences ->
        # task-relevant memories -> Stage B rolling summary -> reconstructed TaskWorkingState.
        for sec in startup_context_sections:
            if sec is not None and sec.title.strip() and sec.content.strip():
                dynamic_sections.append(sec)

        working_state_injected = False
        working_state_section: PromptSection | None = None
        if working_state is not None and (
            include_working_state_in_prompt
            or working_state.reconstructed_from_db
            or bool(working_state.uncertain_outcomes)
        ):
            working_state_section = working_state.render_prompt_section()

        messages_copy = list(raw_messages)
        if (
            dynamic_sections
            and messages_copy
            and messages_copy[0].role == ModelRole.SYSTEM
        ):
            messages_copy[0] = ModelMessage(
                role=ModelRole.SYSTEM,
                content=PromptLoader.append_sections(
                    messages_copy[0].content,
                    tuple(dynamic_sections),
                ),
            )

        # Inject reconstructed TaskWorkingState as a concise dynamic system-tail section
        # ONLY when material state was reconstructed from PostgreSQL (or explicitly requested),
        # preserving stable prompt prefixes during normal un-recovered steps.
        if (
            working_state_section is not None
            and messages_copy
            and messages_copy[0].role == ModelRole.SYSTEM
        ):
            messages_copy[0] = ModelMessage(
                role=ModelRole.SYSTEM,
                content=PromptLoader.append_sections(
                    messages_copy[0].content,
                    (working_state_section,),
                ),
            )
            working_state_injected = True

        provider_tool_decls, _ = _build_provider_tool_definitions(sorted_tools)
        est_tool_schema_tokens = estimate_tool_declarations_tokens(provider_tool_decls)
        remaining_task_budget = max(0, budget.max_tokens - int(total_tokens_used))

        budgeted = prepare_budgeted_context(
            messages_copy,
            turn_history_start_index=turn_history_start_index,
            tool_schema_tokens=est_tool_schema_tokens,
            remaining_task_budget_tokens=remaining_task_budget,
            max_tokens_per_call=budget.max_tokens_per_call,
            output_refs_by_call_id=output_refs_by_call_id,
        )
        return PreparedModelContext(
            budgeted=budgeted,
            authorized_tools=sorted_tools,
            estimated_tool_schema_tokens=est_tool_schema_tokens,
            working_state_injected=working_state_injected,
        )
