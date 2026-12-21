"""MOD-03: Task lifecycle models, enums, and state port contracts."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime
from enum import StrEnum
from typing import Any, Protocol
from uuid import UUID, uuid4

import psycopg

from orbi.modules.mod07_tool_registry import VerificationMethod


class TaskStatus(StrEnum):
    """Canonical MOD-03 task lifecycle states (HLD Section D.1)."""

    CREATED = "CREATED"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUSPENDING_FOR_USER = "SUSPENDING_FOR_USER"
    WAITING_FOR_USER = "WAITING_FOR_USER"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    CANCELLED_AFTER_EXTERNAL_COMMIT = "CANCELLED_AFTER_EXTERNAL_COMMIT"
    EXPIRED = "EXPIRED"


TERMINAL_TASK_STATUSES: frozenset[TaskStatus] = frozenset(
    {
        TaskStatus.COMPLETED,
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
        TaskStatus.CANCELLED_AFTER_EXTERNAL_COMMIT,
        TaskStatus.EXPIRED,
    }
)


class WaitingReason(StrEnum):
    """Reason a task transitioned into ``SUSPENDING_FOR_USER`` / ``WAITING_FOR_USER``."""

    USER_CLARIFICATION = "USER_CLARIFICATION"
    APPROVAL_REQUIRED = "APPROVAL_REQUIRED"
    SESSION_HANDOFF = "SESSION_HANDOFF"


class InteractionType(StrEnum):
    """Human-in-the-loop interaction types."""

    CLARIFICATION = "CLARIFICATION"
    APPROVAL = "APPROVAL"
    SESSION_HANDOFF = "SESSION_HANDOFF"


class PresentationKind(StrEnum):
    """Structured interactive presentation kinds owned by MOD-03 and rendered by MOD-18/MOD-01."""

    CHOICE = "CHOICE"
    CONFIRMATION = "CONFIRMATION"
    APPROVAL = "APPROVAL"
    CLARIFICATION = "CLARIFICATION"
    PAGINATION = "PAGINATION"


class InteractionStatus(StrEnum):
    """Lifecycle states of ``orbi_app.interaction_requests``."""

    PENDING = "PENDING"
    RESPONDED = "RESPONDED"
    CANCELLED = "CANCELLED"
    EXPIRED = "EXPIRED"


class ApprovalStatus(StrEnum):
    """Lifecycle states of ADR-004 ``orbi_app.approval_requests``."""

    PENDING = "PENDING"
    APPROVED = "APPROVED"
    CONSUMED = "CONSUMED"
    REJECTED = "REJECTED"
    INVALIDATED = "INVALIDATED"
    EXPIRED = "EXPIRED"


class ApprovalDecision(StrEnum):
    """Explicit human approval choices for ``APPROVAL`` interactions."""

    APPROVE = "APPROVE"
    REJECT = "REJECT"


class OutboxEventType(StrEnum):
    """Reliable lifecycle outbox event types (EVAL-04, DOC-HLD-001 §5.4 & M7 Stage 1)."""

    SUSPENDED_WAITING_FOR_USER = "SUSPENDED_WAITING_FOR_USER"
    DELIVER_INTERACTION_PROMPT = "DELIVER_INTERACTION_PROMPT"
    RESUME_TASK = "RESUME_TASK"
    MEMORY_CLARIFICATION_DECIDED = "MEMORY_CLARIFICATION_DECIDED"
    MEMORY_EXTRACTION_REQUESTED = "MEMORY_EXTRACTION_REQUESTED"
    CONVERSATION_SUMMARY_REQUESTED = "CONVERSATION_SUMMARY_REQUESTED"
    TASK_COMPLETED = "TASK_COMPLETED"
    TASK_FAILED = "TASK_FAILED"
    TASK_CANCELLED = "TASK_CANCELLED"
    TASK_EXPIRED = "TASK_EXPIRED"


class OutboxStatus(StrEnum):
    """Lifecycle states of ``orbi_app.task_lifecycle_outbox``."""

    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    PROCESSED = "PROCESSED"
    SUPERSEDED = "SUPERSEDED"


class VerificationScope(StrEnum):
    """Granularity of a persisted verification evidence record."""

    STEP = "STEP"
    GOAL = "GOAL"


class VerificationStatus(StrEnum):
    """Orthogonal verification verdict persisted independently of ``TaskStatus``."""

    NOT_REQUIRED = "NOT_REQUIRED"
    VERIFIED = "VERIFIED"
    UNVERIFIED = "UNVERIFIED"
    FAILED = "FAILED"


@dataclass(frozen=True)
class TaskExecutionSnapshot:
    """Minimal authoritative task lease & cancellation state consulted by MOD-08."""

    task_id: UUID
    tenant_id: UUID
    owner_principal: str
    execution_id: UUID
    status: TaskStatus
    task_version: int
    claim_epoch: int
    claimed_by_worker_id: str | None
    lease_expires_at: datetime | None
    cancellation_requested: bool = False
    resume_token_id: UUID | None = None
    expires_at: datetime | None = None


@dataclass(frozen=True)
class TaskRecord:
    """Full PostgreSQL-backed task row from ``orbi_app.tasks``."""

    task_id: UUID
    tenant_id: UUID
    owner_user_id: UUID
    owner_principal: str
    execution_id: UUID
    thread_id: str
    agent_id: str
    title: str
    input_payload: dict[str, Any]
    automation_generation: int | None
    status: TaskStatus
    task_version: int
    claim_epoch: int
    claimed_by_worker_id: str | None
    lease_expires_at: datetime | None
    cancellation_requested: bool
    waiting_reason: WaitingReason | None
    active_interaction_id: UUID | None
    resume_token_id: UUID | None
    current_checkpoint_id: str | None
    result_payload: dict[str, Any] | None
    error_code: str | None
    error_message: str | None
    expires_at: datetime | None
    created_at: datetime
    updated_at: datetime
    trace_id: UUID = field(default_factory=uuid4)
    parent_trace_id: UUID | None = None
    conversation_id: UUID | None = None

    def to_snapshot(self) -> TaskExecutionSnapshot:
        """Project this task row onto the lean ``TaskExecutionSnapshot`` contract."""
        return TaskExecutionSnapshot(
            task_id=self.task_id,
            tenant_id=self.tenant_id,
            owner_principal=self.owner_principal,
            execution_id=self.execution_id,
            status=self.status,
            task_version=self.task_version,
            claim_epoch=self.claim_epoch,
            claimed_by_worker_id=self.claimed_by_worker_id,
            lease_expires_at=self.lease_expires_at,
            cancellation_requested=self.cancellation_requested,
            resume_token_id=self.resume_token_id,
            expires_at=self.expires_at,
        )


@dataclass(frozen=True)
class InteractionRecord:
    """Row from ``orbi_app.interaction_requests``."""

    interaction_id: UUID
    tenant_id: UUID
    task_id: UUID
    execution_id: UUID
    logical_interaction_key: str
    interaction_type: InteractionType
    status: InteractionStatus
    interaction_version: int
    prompt_payload: dict[str, Any]
    response_payload: dict[str, Any] | None
    responded_by_user_id: UUID | None
    responded_at: datetime | None
    resume_token_id: UUID | None
    expires_at: datetime | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class ApprovalRecord:
    """Row from ADR-004 ``orbi_app.approval_requests``."""

    approval_id: UUID
    tenant_id: UUID
    task_id: UUID
    execution_id: UUID
    interaction_id: UUID
    user_id: str
    automation_generation: int | None
    tool_id: str
    tool_version: str
    canonical_arguments_hash: str
    target_resource: str
    policy_version: int
    binding_digest: str
    signature_hmac: str
    status: ApprovalStatus
    decided_by_user_id: UUID | None
    decided_at: datetime | None
    consumed_at: datetime | None
    consumed_receipt_id: UUID | None
    invalidation_reason: str | None
    expires_at: datetime
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class OutboxEventRecord:
    """Row from ``orbi_app.task_lifecycle_outbox``."""

    event_id: UUID
    tenant_id: UUID
    task_id: UUID
    execution_id: UUID
    interaction_id: UUID | None
    event_type: OutboxEventType
    payload: dict[str, Any]
    status: OutboxStatus
    claimed_by_worker_id: str | None
    lease_expires_at: datetime | None
    attempts: int
    last_error: str | None
    processed_at: datetime | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class ApprovalSpec:
    """Input specification for minting an ADR-004 action-bound approval during suspension."""

    user_id: str
    tool_id: str
    tool_version: str
    target_resource: str
    arguments: Mapping[str, Any] | None = None
    canonical_arguments_hash: str | None = None
    automation_generation: int | None = None
    ttl_seconds: int | None = None


@dataclass(frozen=True)
class ClaimedTaskWork:
    """Claimed task unit handed to a durable worker (queued, resume, or crash recovery)."""

    task: TaskRecord
    claim_epoch: int
    worker_id: str
    lease_expires_at: datetime
    is_resume: bool
    is_recovery: bool
    outbox_event_id: UUID | None = None
    interaction_id: UUID | None = None
    resume_token_id: UUID | None = None
    approved_approval_id: UUID | None = None
    interaction_response: dict[str, Any] | None = None


@dataclass(frozen=True)
class SuspensionPreparation:
    """Outcome of ``prepare_suspension`` (Phase 1 of two-phase checkpoint suspension)."""

    task: TaskRecord
    interaction: InteractionRecord
    approval: ApprovalRecord | None
    deduplicated: bool


@dataclass(frozen=True)
class InteractionSubmissionResult:
    """Outcome of ``submit_interaction_response``."""

    task: TaskRecord
    interaction: InteractionRecord
    approval: ApprovalRecord | None
    resume_event_id: UUID | None
    idempotent_replay: bool
    memory_clarification_event_id: UUID | None = None


@dataclass(frozen=True)
class StandaloneInteractionResult:
    """Outcome of ``create_standalone_interaction`` (non-suspending async prompt)."""

    task: TaskRecord
    interaction: InteractionRecord
    delivery_event_id: UUID
    deduplicated: bool


@dataclass(frozen=True)
class InteractionPageResult:
    """Authorized paginated slice of options for a pending ``MOD-03`` interaction."""

    interaction: InteractionRecord
    page: int
    page_size: int
    total_options: int
    total_pages: int
    options: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class ReconcileSummary:
    """Counts of repairs performed by ``TaskManager.reconcile_stale_state``."""

    expired_tasks: int
    expired_interactions: int
    expired_approvals: int
    requeued_outbox_events: int
    released_stale_task_leases: int


@dataclass(frozen=True)
class VerificationRecord:
    """Append-only row from ``orbi_app.verification_records``."""

    verification_id: UUID
    tenant_id: UUID
    task_id: UUID
    execution_id: UUID
    scope: VerificationScope
    action_receipt_id: UUID | None
    probe_receipt_id: UUID | None
    tool_id: str | None
    verification_method: VerificationMethod
    status: VerificationStatus
    expected_summary: dict[str, Any]
    observed_summary: dict[str, Any]
    mismatch_reason: str | None
    recoverable: bool
    created_at: datetime


@dataclass(frozen=True)
class VerificationSummary:
    """Authoritative Option-A task verification summary orthogonal to ``TaskStatus``."""

    status: VerificationStatus
    checked_steps: int
    verified_steps: int
    unverified_steps: int
    failed_steps: int
    evidence_ids: tuple[UUID, ...] = ()
    disclosure_note: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize to JSON-safe summary structure for ``tasks.result_payload['verification']``."""
        return {
            "status": self.status.value,
            "checked_steps": int(self.checked_steps),
            "verified_steps": int(self.verified_steps),
            "unverified_steps": int(self.unverified_steps),
            "failed_steps": int(self.failed_steps),
            "evidence_ids": [str(eid) for eid in self.evidence_ids],
            "disclosure_note": self.disclosure_note,
        }


class TaskStatePort(Protocol):
    """Minimal port decoupling MOD-08 Gateway from full MOD-03 Task Manager."""

    def get_task_snapshot(
        self,
        task_id: UUID,
        *,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> TaskExecutionSnapshot | None:
        """Fetch current task execution snapshot (within ``conn`` if provided)."""
        ...

    def mark_cancelled_after_external_commit(
        self,
        task_id: UUID,
        *,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> None:
        """Transition task to ``CANCELLED_AFTER_EXTERNAL_COMMIT`` on post-dispatch race."""
        ...


class InMemoryTaskStateStore:
    """Thread-safe test/harness implementation of ``TaskStatePort``."""

    def __init__(self) -> None:
        self._tasks: dict[UUID, TaskExecutionSnapshot] = {}

    def put(self, snapshot: TaskExecutionSnapshot) -> None:
        """Insert or replace a task snapshot."""
        self._tasks[snapshot.task_id] = snapshot

    def get_task_snapshot(
        self,
        task_id: UUID,
        *,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> TaskExecutionSnapshot | None:
        """Return stored task snapshot or ``None`` if absent."""
        return self._tasks.get(task_id)

    def request_cancellation(self, task_id: UUID) -> TaskExecutionSnapshot:
        """Mark ``cancellation_requested=True`` in-place while preserving task identity."""
        snap = self._require(task_id)
        updated = replace(snap, cancellation_requested=True)
        self._tasks[task_id] = updated
        return updated

    def set_status(self, task_id: UUID, status: TaskStatus) -> TaskExecutionSnapshot:
        """Update task lifecycle status and increment ``task_version``."""
        snap = self._require(task_id)
        updated = replace(snap, status=status, task_version=snap.task_version + 1)
        self._tasks[task_id] = updated
        return updated

    def advance_claim(
        self,
        task_id: UUID,
        *,
        worker_id: str,
        claim_epoch: int,
        lease_expires_at: datetime | None,
        resume_token_id: UUID | None = None,
    ) -> TaskExecutionSnapshot:
        """Simulate lease handover / epoch advancement between workers."""
        snap = self._require(task_id)
        updated = replace(
            snap,
            status=TaskStatus.RUNNING,
            claimed_by_worker_id=worker_id,
            claim_epoch=claim_epoch,
            lease_expires_at=lease_expires_at,
            resume_token_id=(
                snap.resume_token_id if resume_token_id is None else resume_token_id
            ),
        )
        self._tasks[task_id] = updated
        return updated

    def mark_cancelled_after_external_commit(
        self,
        task_id: UUID,
        *,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> None:
        """Mark task ``CANCELLED_AFTER_EXTERNAL_COMMIT``, clear lease/resume token, bump version."""
        snap = self._require(task_id)
        self._tasks[task_id] = replace(
            snap,
            status=TaskStatus.CANCELLED_AFTER_EXTERNAL_COMMIT,
            task_version=snap.task_version + 1,
            resume_token_id=None,
            claimed_by_worker_id=None,
            lease_expires_at=None,
        )

    def _require(self, task_id: UUID) -> TaskExecutionSnapshot:
        snap = self._tasks.get(task_id)
        if snap is None:
            raise KeyError(f"Unknown task_id: {task_id}")
        return snap
