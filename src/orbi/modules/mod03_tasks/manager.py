"""MOD-03: PostgreSQL-backed Task Manager, durable claims, outbox, and ADR-004 lifecycle."""

from __future__ import annotations

import logging
import math
import re
import time
from collections.abc import Mapping, Sequence
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod03_tasks.contracts import (
    TERMINAL_TASK_STATUSES,
    ApprovalDecision,
    ApprovalRecord,
    ApprovalSpec,
    ApprovalStatus,
    ClaimedTaskWork,
    InteractionPageResult,
    InteractionRecord,
    InteractionStatus,
    InteractionSubmissionResult,
    InteractionType,
    OutboxEventRecord,
    OutboxEventType,
    OutboxStatus,
    PresentationKind,
    ReconcileSummary,
    StandaloneInteractionResult,
    SuspensionPreparation,
    TaskRecord,
    TaskStatus,
    VerificationRecord,
    VerificationScope,
    VerificationStatus,
    VerificationSummary,
    WaitingReason,
)
from orbi.modules.mod03_tasks.conversations import (
    ConversationMessageInput,
    ConversationStore,
)
from orbi.modules.mod03_tasks.errors import (
    InvalidTaskStateTransitionError,
    InteractionAuthorizationError,
    InteractionNotFoundError,
    OptimisticLockError,
    StaleWorkerClaimError,
    TaskNotFoundError,
)
from orbi.modules.mod03_tasks.verification import (
    sanitize_verification_mismatch_reason,
    sanitize_verification_summary,
)
from orbi.modules.mod07_tool_registry import VerificationMethod
from orbi.modules.mod09_authz import AuthorizationService, TupleKey, format_ref
from orbi.modules.mod15_audit import AuditOutcome, AuditService, VerificationAuditEventType
from orbi.security.canonical import (
    compute_approval_binding_digest,
    compute_approval_hmac,
    compute_canonical_arguments_hash,
    validate_json_value,
    verify_approval_hmac,
)

_LOGGER = logging.getLogger("orbi.mod03_tasks")

_TASK_COLUMNS = """
    task_id,
    tenant_id,
    owner_user_id,
    owner_principal,
    execution_id,
    trace_id,
    parent_trace_id,
    conversation_id,
    thread_id,
    agent_id,
    title,
    input_payload,
    automation_generation,
    status,
    task_version,
    claim_epoch,
    claimed_by_worker_id,
    lease_expires_at,
    cancellation_requested,
    waiting_reason,
    active_interaction_id,
    resume_token_id,
    current_checkpoint_id,
    result_payload,
    error_code,
    error_message,
    expires_at,
    created_at,
    updated_at
"""

_INTERACTION_COLUMNS = """
    interaction_id,
    tenant_id,
    task_id,
    execution_id,
    logical_interaction_key,
    interaction_type,
    status,
    interaction_version,
    prompt_payload,
    response_payload,
    responded_by_user_id,
    responded_at,
    resume_token_id,
    expires_at,
    created_at,
    updated_at
"""

_APPROVAL_COLUMNS = """
    approval_id,
    tenant_id,
    task_id,
    execution_id,
    interaction_id,
    user_id,
    automation_generation,
    tool_id,
    tool_version,
    canonical_arguments_hash,
    target_resource,
    policy_version,
    binding_digest,
    signature_hmac,
    status,
    decided_by_user_id,
    decided_at,
    consumed_at,
    consumed_receipt_id,
    invalidation_reason,
    expires_at,
    created_at,
    updated_at
"""

_OUTBOX_COLUMNS = """
    event_id,
    tenant_id,
    task_id,
    execution_id,
    interaction_id,
    event_type,
    payload,
    status,
    claimed_by_worker_id,
    lease_expires_at,
    attempts,
    last_error,
    processed_at,
    created_at,
    updated_at
"""

_ALLOWED_MANUAL_TRANSITIONS: dict[TaskStatus, frozenset[TaskStatus]] = {
    TaskStatus.CREATED: frozenset({TaskStatus.QUEUED, TaskStatus.CANCELLED, TaskStatus.EXPIRED}),
    TaskStatus.QUEUED: frozenset({TaskStatus.CANCELLED, TaskStatus.EXPIRED}),
    TaskStatus.RUNNING: frozenset(
        {
            TaskStatus.COMPLETED,
            TaskStatus.FAILED,
            TaskStatus.CANCELLED,
            TaskStatus.CANCELLED_AFTER_EXTERNAL_COMMIT,
            TaskStatus.EXPIRED,
        }
    ),
    TaskStatus.SUSPENDING_FOR_USER: frozenset(
        {TaskStatus.WAITING_FOR_USER, TaskStatus.CANCELLED, TaskStatus.EXPIRED}
    ),
    TaskStatus.WAITING_FOR_USER: frozenset({TaskStatus.CANCELLED, TaskStatus.EXPIRED}),
}


def _row_to_task(row: Mapping[str, Any]) -> TaskRecord:
    return TaskRecord(
        task_id=row["task_id"],
        tenant_id=row["tenant_id"],
        owner_user_id=row["owner_user_id"],
        owner_principal=row["owner_principal"],
        execution_id=row["execution_id"],
        thread_id=row["thread_id"],
        agent_id=row["agent_id"],
        title=row["title"],
        input_payload=dict(row["input_payload"] or {}),
        automation_generation=row["automation_generation"],
        status=TaskStatus(row["status"]),
        task_version=int(row["task_version"]),
        claim_epoch=int(row["claim_epoch"]),
        claimed_by_worker_id=row["claimed_by_worker_id"],
        lease_expires_at=row["lease_expires_at"],
        cancellation_requested=bool(row["cancellation_requested"]),
        waiting_reason=(
            WaitingReason(row["waiting_reason"]) if row["waiting_reason"] is not None else None
        ),
        active_interaction_id=row["active_interaction_id"],
        resume_token_id=row["resume_token_id"],
        current_checkpoint_id=row["current_checkpoint_id"],
        result_payload=(
            dict(row["result_payload"]) if row["result_payload"] is not None else None
        ),
        error_code=row["error_code"],
        error_message=row["error_message"],
        expires_at=row["expires_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        trace_id=row["trace_id"],
        parent_trace_id=row["parent_trace_id"],
        conversation_id=row["conversation_id"],
    )


def _row_to_interaction(row: Mapping[str, Any]) -> InteractionRecord:
    return InteractionRecord(
        interaction_id=row["interaction_id"],
        tenant_id=row["tenant_id"],
        task_id=row["task_id"],
        execution_id=row["execution_id"],
        logical_interaction_key=row["logical_interaction_key"],
        interaction_type=InteractionType(row["interaction_type"]),
        status=InteractionStatus(row["status"]),
        interaction_version=int(row["interaction_version"]),
        prompt_payload=dict(row["prompt_payload"] or {}),
        response_payload=(
            dict(row["response_payload"]) if row["response_payload"] is not None else None
        ),
        responded_by_user_id=row["responded_by_user_id"],
        responded_at=row["responded_at"],
        resume_token_id=row["resume_token_id"],
        expires_at=row["expires_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _row_to_approval(row: Mapping[str, Any]) -> ApprovalRecord:
    return ApprovalRecord(
        approval_id=row["approval_id"],
        tenant_id=row["tenant_id"],
        task_id=row["task_id"],
        execution_id=row["execution_id"],
        interaction_id=row["interaction_id"],
        user_id=row["user_id"],
        automation_generation=row["automation_generation"],
        tool_id=row["tool_id"],
        tool_version=row["tool_version"],
        canonical_arguments_hash=row["canonical_arguments_hash"],
        target_resource=row["target_resource"],
        policy_version=int(row["policy_version"]),
        binding_digest=row["binding_digest"],
        signature_hmac=row["signature_hmac"],
        status=ApprovalStatus(row["status"]),
        decided_by_user_id=row["decided_by_user_id"],
        decided_at=row["decided_at"],
        consumed_at=row["consumed_at"],
        consumed_receipt_id=row["consumed_receipt_id"],
        invalidation_reason=row["invalidation_reason"],
        expires_at=row["expires_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _row_to_outbox(row: Mapping[str, Any]) -> OutboxEventRecord:
    return OutboxEventRecord(
        event_id=row["event_id"],
        tenant_id=row["tenant_id"],
        task_id=row["task_id"],
        execution_id=row["execution_id"],
        interaction_id=row["interaction_id"],
        event_type=OutboxEventType(row["event_type"]),
        payload=dict(row["payload"] or {}),
        status=OutboxStatus(row["status"]),
        claimed_by_worker_id=row["claimed_by_worker_id"],
        lease_expires_at=row["lease_expires_at"],
        attempts=int(row["attempts"]),
        last_error=row["last_error"],
        processed_at=row["processed_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _coerce_secret(secret: bytes | str | None) -> bytes | None:
    if secret is None:
        return None
    raw = secret.encode("utf-8") if isinstance(secret, str) else bytes(secret)
    return raw if raw else None


_OPTION_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,16}$")
_DEFAULT_PAGE_SIZE = 5
_MAX_PAGE_SIZE = 20


def _normalize_prompt_payload(
    prompt_payload: Mapping[str, Any],
    *,
    interaction_type: InteractionType,
    standalone: bool | None = None,
) -> dict[str, Any]:
    """Normalize structured options, presentation_kind, and pagination bounds owned by MOD-03."""
    payload = dict(prompt_payload)
    if standalone is not None:
        payload["standalone"] = bool(standalone)

    raw_kind = payload.get("presentation_kind")
    if raw_kind is not None:
        payload["presentation_kind"] = PresentationKind(str(raw_kind)).value
    elif interaction_type == InteractionType.APPROVAL:
        payload["presentation_kind"] = PresentationKind.APPROVAL.value

    if "page_size" in payload and payload["page_size"] is not None:
        raw_ps = payload["page_size"]
        if isinstance(raw_ps, bool) or not isinstance(raw_ps, int) or not (1 <= raw_ps <= _MAX_PAGE_SIZE):
            raise ValueError(f"page_size must be an integer between 1 and {_MAX_PAGE_SIZE}")

    raw_options = payload.get("options")
    if raw_options is None and interaction_type == InteractionType.APPROVAL:
        raw_options = [
            {
                "option_id": "approve",
                "label": "Approve",
                "decision": ApprovalDecision.APPROVE.value,
                "style": "primary",
            },
            {
                "option_id": "reject",
                "label": "Reject",
                "decision": ApprovalDecision.REJECT.value,
                "style": "danger",
            },
        ]
    if raw_options is not None:
        if not isinstance(raw_options, list):
            raise ValueError("prompt_payload.options must be a list when provided")
        seen_ids: set[str] = set()
        normalized_options: list[dict[str, Any]] = []
        for idx, item in enumerate(raw_options):
            if isinstance(item, Mapping):
                opt = dict(item)
                opt_id = str(opt.get("option_id") or f"o{idx}").strip()
                label = str(
                    opt.get("label")
                    or opt.get("action")
                    or opt.get("decision")
                    or opt_id
                ).strip()
            else:
                opt_id = f"o{idx}"
                label = str(item).strip()
                opt = {"value": str(item)}
            if not _OPTION_ID_RE.match(opt_id):
                raise ValueError(
                    f"Invalid option_id {opt_id!r}: must match ^[A-Za-z0-9_-]{{1,16}}$"
                )
            if opt_id in seen_ids:
                raise ValueError(f"Duplicate option_id {opt_id!r} in prompt_payload.options")
            seen_ids.add(opt_id)
            opt["option_id"] = opt_id
            opt["label"] = label or opt_id
            normalized_options.append(opt)
        payload["options"] = normalized_options

    return payload


def _resolve_option_by_id(
    prompt_payload: Mapping[str, Any],
    selected_option_id: str,
) -> dict[str, Any] | None:
    """Resolve an untrusted option_id strictly against MOD-03's authoritative prompt_payload."""
    raw_options = prompt_payload.get("options")
    if not isinstance(raw_options, list):
        return None
    for idx, item in enumerate(raw_options):
        if isinstance(item, Mapping):
            opt_id = str(item.get("option_id") or f"o{idx}").strip()
            if opt_id == selected_option_id:
                merged = dict(item)
                merged["option_id"] = opt_id
                return merged
        else:
            opt_id = f"o{idx}"
            if opt_id == selected_option_id:
                return {"option_id": opt_id, "label": str(item), "value": str(item)}
    return None


def _default_waiting_reason(interaction_type: InteractionType) -> WaitingReason:
    if interaction_type == InteractionType.APPROVAL:
        return WaitingReason.APPROVAL_REQUIRED
    if interaction_type == InteractionType.SESSION_HANDOFF:
        return WaitingReason.SESSION_HANDOFF
    return WaitingReason.USER_CLARIFICATION


class TaskManager:
    """PostgreSQL-backed MOD-03 Task Manager implementing EVAL-04 & ADR-004 invariants."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        authz_service: AuthorizationService,
        audit_service: AuditService,
        approval_hmac_secret: bytes | str | None = None,
        lease_ttl_seconds: float = 30.0,
        default_approval_ttl_seconds: int = 900,
        emit_memory_extraction_events: bool = False,
        emit_conversation_summary_events: bool = False,
        conversation_summary_trigger_tokens: int = 1600,
        conversation_summary_trigger_turns: int = 6,
        conversation_summary_keep_recent_turns: int = 2,
    ) -> None:
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")
        if default_approval_ttl_seconds < 1:
            raise ValueError("default_approval_ttl_seconds must be >= 1")
        self._pools = pools
        self._authz_service = authz_service
        self._audit_service = audit_service
        self._approval_hmac_secret = _coerce_secret(approval_hmac_secret)
        self._lease_ttl_seconds = float(lease_ttl_seconds)
        self._default_approval_ttl_seconds = int(default_approval_ttl_seconds)
        self._emit_memory_extraction_events = bool(emit_memory_extraction_events)
        self._emit_conversation_summary_events = bool(emit_conversation_summary_events)
        self._conversation_summary_trigger_tokens = max(64, int(conversation_summary_trigger_tokens))
        self._conversation_summary_trigger_turns = max(2, int(conversation_summary_trigger_turns))
        self._conversation_summary_keep_recent_turns = max(
            1, int(conversation_summary_keep_recent_turns)
        )
        self._conversation_store = ConversationStore(pools)

    @property
    def conversations(self) -> ConversationStore:
        """Expose MOD-03's authoritative channel-independent ``ConversationStore``."""
        return self._conversation_store

    def create_task(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        agent_id: str,
        title: str = "",
        input_payload: Mapping[str, Any] | None = None,
        task_id: UUID | None = None,
        execution_id: UUID | None = None,
        trace_id: UUID | None = None,
        parent_trace_id: UUID | None = None,
        conversation_id: UUID | None = None,
        thread_id: str | None = None,
        automation_generation: int | None = None,
        expires_at: datetime | None = None,
        enqueue: bool = True,
        correlation_id: UUID | None = None,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> TaskRecord:
        """Persist a new task in ``CREATED`` or ``QUEUED`` state."""
        if not agent_id or not agent_id.strip():
            raise ValueError("agent_id must be a non-empty string")
        payload_dict = dict(input_payload or {})
        validate_json_value(payload_dict, allow_floats=True)
        if expires_at is not None and (expires_at.tzinfo is None or expires_at.utcoffset() is None):
            raise ValueError("expires_at must be timezone-aware")

        tid = task_id or uuid4()
        ex_id = execution_id or uuid4()
        resolved_trace_id = trace_id or uuid4()
        resolved_thread = thread_id or str(tid)
        owner_principal = format_ref("user", str(owner_user_id))
        initial_status = TaskStatus.QUEUED if enqueue else TaskStatus.CREATED
        corr_id = correlation_id or uuid4()

        conn_cm = nullcontext(conn) if conn is not None else self._pools.app_connection()
        with conn_cm as active_conn:
            if conversation_id is not None:
                # Fail-closed validation: task can only bind to an ACTIVE conversation owned by the caller.
                self._conversation_store.get_conversation(
                    conversation_id=conversation_id,
                    tenant_id=tenant_id,
                    owner_user_id=owner_user_id,
                    agent_id=agent_id,
                    require_active=True,
                    conn=active_conn,
                )
            row = active_conn.execute(
                f"""
                INSERT INTO orbi_app.tasks (
                    task_id,
                    tenant_id,
                    owner_user_id,
                    owner_principal,
                    execution_id,
                    trace_id,
                    parent_trace_id,
                    conversation_id,
                    thread_id,
                    agent_id,
                    title,
                    input_payload,
                    automation_generation,
                    status,
                    expires_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING {_TASK_COLUMNS}
                """,
                (
                    tid,
                    tenant_id,
                    owner_user_id,
                    owner_principal,
                    ex_id,
                    resolved_trace_id,
                    parent_trace_id,
                    conversation_id,
                    resolved_thread,
                    agent_id,
                    title,
                    Jsonb(payload_dict),
                    automation_generation,
                    initial_status.value,
                    expires_at,
                ),
            ).fetchone()
            assert row is not None
            task = _row_to_task(row)
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=tenant_id,
                task_id=tid,
                event_type="task.created",
                actor=owner_principal,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "agent_id": agent_id,
                    "execution_id": str(ex_id),
                    "status": task.status.value,
                },
                conn=active_conn,
            )
            created_meta: dict[str, Any] = {
                "execution_id": str(ex_id),
                "agent_id": agent_id,
                "status": task.status.value,
            }
            if task.parent_trace_id is not None:
                created_meta["parent_trace_id"] = str(task.parent_trace_id)
            log_event(
                _LOGGER,
                logging.INFO,
                "task.created",
                "Created task in MOD-03",
                module="MOD-03",
                task_id=task.task_id,
                trace_id=task.trace_id,
                correlation_id=corr_id,
                metadata=created_meta,
            )
            return task

    def get_task(self, task_id: UUID) -> TaskRecord | None:
        """Fetch task row by ``task_id`` or return ``None``."""
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"SELECT {_TASK_COLUMNS} FROM orbi_app.tasks WHERE task_id = %s",
                (task_id,),
            ).fetchone()
            return _row_to_task(row) if row is not None else None

    def require_task(self, task_id: UUID) -> TaskRecord:
        """Fetch task row by ``task_id`` or raise ``TaskNotFoundError``."""
        task = self.get_task(task_id)
        if task is None:
            raise TaskNotFoundError(f"Task {task_id} not found")
        return task

    def get_interaction(self, interaction_id: UUID) -> InteractionRecord | None:
        """Fetch an interaction row by ``interaction_id``."""
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_INTERACTION_COLUMNS}
                FROM orbi_app.interaction_requests
                WHERE interaction_id = %s
                """,
                (interaction_id,),
            ).fetchone()
            return _row_to_interaction(row) if row is not None else None

    def get_approval(self, approval_id: UUID) -> ApprovalRecord | None:
        """Fetch an ADR-004 approval request row by ``approval_id``."""
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_APPROVAL_COLUMNS}
                FROM orbi_app.approval_requests
                WHERE approval_id = %s
                """,
                (approval_id,),
            ).fetchone()
            return _row_to_approval(row) if row is not None else None

    def list_outbox_events(self, task_id: UUID) -> list[OutboxEventRecord]:
        """List all lifecycle outbox events for ``task_id`` in creation order."""
        with self._pools.app_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {_OUTBOX_COLUMNS}
                FROM orbi_app.task_lifecycle_outbox
                WHERE task_id = %s
                ORDER BY created_at ASC
                """,
                (task_id,),
            ).fetchall()
            return [_row_to_outbox(row) for row in rows]

    def transition_task_status(
        self,
        task_id: UUID,
        *,
        expected_version: int,
        to_status: TaskStatus,
        result_payload: Mapping[str, Any] | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
        actor: str = "system:task_manager",
        correlation_id: UUID | None = None,
    ) -> TaskRecord:
        """Perform an optimistic CAS transition guarded by ``expected_version``."""
        if result_payload is not None:
            validate_json_value(dict(result_payload), allow_floats=True)
        corr_id = correlation_id or uuid4()

        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"SELECT {_TASK_COLUMNS} FROM orbi_app.tasks WHERE task_id = %s FOR UPDATE",
                (task_id,),
            ).fetchone()
            if row is None:
                raise TaskNotFoundError(f"Task {task_id} not found")
            current = _row_to_task(row)
            if current.task_version != expected_version:
                raise OptimisticLockError(
                    f"Task {task_id} version conflict: expected={expected_version}, "
                    f"actual={current.task_version}"
                )
            allowed = _ALLOWED_MANUAL_TRANSITIONS.get(current.status, frozenset())
            if to_status not in allowed:
                raise InvalidTaskStateTransitionError(
                    f"Cannot transition task {task_id} from {current.status} to {to_status}"
                )

            clear_lease = to_status in TERMINAL_TASK_STATUSES or to_status in (
                TaskStatus.QUEUED,
                TaskStatus.WAITING_FOR_USER,
            )
            updated_row = conn.execute(
                f"""
                UPDATE orbi_app.tasks
                SET status = %s,
                    task_version = task_version + 1,
                    claimed_by_worker_id = CASE WHEN %s THEN NULL ELSE claimed_by_worker_id END,
                    lease_expires_at = CASE WHEN %s THEN NULL ELSE lease_expires_at END,
                    active_interaction_id = CASE WHEN %s THEN NULL ELSE active_interaction_id END,
                    resume_token_id = CASE WHEN %s THEN NULL ELSE resume_token_id END,
                    result_payload = COALESCE(%s, result_payload),
                    error_code = COALESCE(%s, error_code),
                    error_message = COALESCE(%s, error_message),
                    updated_at = now()
                WHERE task_id = %s AND task_version = %s
                RETURNING {_TASK_COLUMNS}
                """,
                (
                    to_status.value,
                    clear_lease,
                    clear_lease,
                    to_status in TERMINAL_TASK_STATUSES,
                    to_status in TERMINAL_TASK_STATUSES,
                    Jsonb(dict(result_payload)) if result_payload is not None else None,
                    error_code,
                    error_message,
                    task_id,
                    expected_version,
                ),
            ).fetchone()
            assert updated_row is not None
            updated = _row_to_task(updated_row)

            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=updated.tenant_id,
                task_id=task_id,
                event_type=f"task.status.{to_status.value.lower()}",
                actor=actor,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "from_status": current.status.value,
                    "to_status": to_status.value,
                    "task_version": updated.task_version,
                },
                conn=conn,
            )
            return updated

    def request_cancellation(
        self,
        task_id: UUID,
        *,
        actor: str = "system:api",
        correlation_id: UUID | None = None,
    ) -> TaskRecord:
        """Request task cancellation, immediately cancelling non-RUNNING tasks."""
        corr_id = correlation_id or uuid4()
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"SELECT {_TASK_COLUMNS} FROM orbi_app.tasks WHERE task_id = %s FOR UPDATE",
                (task_id,),
            ).fetchone()
            if row is None:
                raise TaskNotFoundError(f"Task {task_id} not found")
            current = _row_to_task(row)
            if current.status in TERMINAL_TASK_STATUSES:
                return current

            if current.status == TaskStatus.RUNNING:
                updated_row = conn.execute(
                    f"""
                    UPDATE orbi_app.tasks
                    SET cancellation_requested = TRUE,
                        task_version = task_version + 1,
                        updated_at = now()
                    WHERE task_id = %s
                    RETURNING {_TASK_COLUMNS}
                    """,
                    (task_id,),
                ).fetchone()
                assert updated_row is not None
                updated = _row_to_task(updated_row)
                self._audit_service.record_event(
                    correlation_id=corr_id,
                    tenant_id=updated.tenant_id,
                    task_id=task_id,
                    event_type="task.cancellation_requested",
                    actor=actor,
                    outcome=AuditOutcome.INFO,
                    details={"status": updated.status.value, "task_version": updated.task_version},
                    conn=conn,
                )
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "task.cancellation_requested",
                    "Requested cancellation of running task",
                    module="MOD-03",
                    task_id=task_id,
                    trace_id=updated.trace_id,
                    correlation_id=corr_id,
                    metadata={"status": updated.status.value, "task_version": updated.task_version},
                )
                return updated

            updated_row = conn.execute(
                f"""
                UPDATE orbi_app.tasks
                SET status = 'CANCELLED',
                    cancellation_requested = TRUE,
                    task_version = task_version + 1,
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    active_interaction_id = NULL,
                    resume_token_id = NULL,
                    updated_at = now()
                WHERE task_id = %s
                RETURNING {_TASK_COLUMNS}
                """,
                (task_id,),
            ).fetchone()
            assert updated_row is not None
            updated = _row_to_task(updated_row)

            self._cancel_open_children(
                conn,
                task_id=task_id,
                invalidation_reason="TASK_CANCELLED",
                approval_terminal=ApprovalStatus.INVALIDATED,
                interaction_terminal=InteractionStatus.CANCELLED,
            )
            self._insert_outbox_event(
                conn,
                tenant_id=updated.tenant_id,
                task_id=task_id,
                execution_id=updated.execution_id,
                interaction_id=None,
                event_type=OutboxEventType.TASK_CANCELLED,
                payload={"task_version": updated.task_version, "actor": actor},
            )
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=updated.tenant_id,
                task_id=task_id,
                event_type="task.cancelled",
                actor=actor,
                outcome=AuditOutcome.SUCCESS,
                details={"task_version": updated.task_version},
                conn=conn,
            )
            return updated

    def claim_next_task(
        self,
        *,
        worker_id: str,
        lease_ttl_seconds: float | None = None,
        correlation_id: UUID | None = None,
    ) -> ClaimedTaskWork | None:
        """Claim the next available resume or runnable task via ``FOR UPDATE SKIP LOCKED``."""
        if not worker_id or not worker_id.strip():
            raise ValueError("worker_id must be non-empty")
        ttl = self._lease_ttl_seconds if lease_ttl_seconds is None else float(lease_ttl_seconds)
        if ttl <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")
        corr_id = correlation_id or uuid4()

        with self._pools.app_connection() as conn:
            resume_row = conn.execute(
                """
                SELECT
                    o.event_id,
                    o.task_id,
                    o.execution_id,
                    o.interaction_id,
                    o.status AS outbox_status
                FROM orbi_app.task_lifecycle_outbox o
                JOIN orbi_app.tasks t ON t.task_id = o.task_id
                WHERE o.event_type = 'RESUME_TASK'
                  AND (
                      o.status = 'PENDING'
                      OR (
                          o.status = 'PROCESSING'
                          AND o.lease_expires_at IS NOT NULL
                          AND o.lease_expires_at <= now()
                      )
                  )
                  AND t.status = 'WAITING_FOR_USER'
                  AND t.cancellation_requested = FALSE
                  AND (t.expires_at IS NULL OR t.expires_at > now())
                  AND o.interaction_id = t.active_interaction_id
                ORDER BY o.created_at ASC
                LIMIT 1
                FOR UPDATE OF o, t SKIP LOCKED
                """
            ).fetchone()

            if resume_row is not None:
                is_recovery = resume_row["outbox_status"] == OutboxStatus.PROCESSING.value
                outbox_event_id = resume_row["event_id"]
                interaction_id = resume_row["interaction_id"]
                conn.execute(
                    """
                    UPDATE orbi_app.task_lifecycle_outbox
                    SET status = 'PROCESSING',
                        claimed_by_worker_id = %s,
                        lease_expires_at = now() + (%s::double precision * interval '1 second'),
                        attempts = attempts + 1,
                        updated_at = now()
                    WHERE event_id = %s
                    """,
                    (worker_id, ttl, outbox_event_id),
                )
                task_row = conn.execute(
                    f"""
                    UPDATE orbi_app.tasks
                    SET status = 'RUNNING',
                        claimed_by_worker_id = %s,
                        claim_epoch = claim_epoch + 1,
                        lease_expires_at = now() + (%s::double precision * interval '1 second'),
                        task_version = task_version + 1,
                        updated_at = now()
                    WHERE task_id = %s
                    RETURNING {_TASK_COLUMNS}
                    """,
                    (worker_id, ttl, resume_row["task_id"]),
                ).fetchone()
                assert task_row is not None
                task = _row_to_task(task_row)
                claimed = self._hydrate_resume_claim(
                    conn,
                    task=task,
                    worker_id=worker_id,
                    outbox_event_id=outbox_event_id,
                    interaction_id=interaction_id,
                    is_recovery=is_recovery,
                )
                self._audit_claim(conn, corr_id, claimed)
                self._log_claim(corr_id, claimed, ttl)
                return claimed

            candidate = conn.execute(
                """
                SELECT task_id, status
                FROM orbi_app.tasks
                WHERE cancellation_requested = FALSE
                  AND (expires_at IS NULL OR expires_at > now())
                  AND (
                      status IN ('CREATED', 'QUEUED')
                      OR (
                          status IN ('RUNNING', 'SUSPENDING_FOR_USER')
                          AND (lease_expires_at IS NULL OR lease_expires_at <= now())
                      )
                  )
                ORDER BY
                    CASE WHEN status IN ('RUNNING', 'SUSPENDING_FOR_USER') THEN 0 ELSE 1 END,
                    created_at ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """
            ).fetchone()
            if candidate is None:
                return None

            is_recovery = candidate["status"] in (
                TaskStatus.RUNNING.value,
                TaskStatus.SUSPENDING_FOR_USER.value,
            )
            task_row = conn.execute(
                f"""
                UPDATE orbi_app.tasks
                SET status = 'RUNNING',
                    claimed_by_worker_id = %s,
                    claim_epoch = claim_epoch + 1,
                    lease_expires_at = now() + (%s::double precision * interval '1 second'),
                    task_version = task_version + 1,
                    updated_at = now()
                WHERE task_id = %s
                RETURNING {_TASK_COLUMNS}
                """,
                (worker_id, ttl, candidate["task_id"]),
            ).fetchone()
            assert task_row is not None
            task = _row_to_task(task_row)

            if task.active_interaction_id is not None:
                in_flight = conn.execute(
                    """
                    SELECT event_id
                    FROM orbi_app.task_lifecycle_outbox
                    WHERE task_id = %s
                      AND execution_id = %s
                      AND interaction_id = %s
                      AND event_type = 'RESUME_TASK'
                      AND status IN ('PENDING', 'PROCESSING')
                    LIMIT 1
                    FOR UPDATE
                    """,
                    (task.task_id, task.execution_id, task.active_interaction_id),
                ).fetchone()
                if in_flight is not None:
                    conn.execute(
                        """
                        UPDATE orbi_app.task_lifecycle_outbox
                        SET status = 'PROCESSING',
                            claimed_by_worker_id = %s,
                            lease_expires_at = now() + (%s::double precision * interval '1 second'),
                            attempts = attempts + 1,
                            updated_at = now()
                        WHERE event_id = %s
                        """,
                        (worker_id, ttl, in_flight["event_id"]),
                    )
                    claimed = self._hydrate_resume_claim(
                        conn,
                        task=task,
                        worker_id=worker_id,
                        outbox_event_id=in_flight["event_id"],
                        interaction_id=task.active_interaction_id,
                        is_recovery=True,
                    )
                    self._audit_claim(conn, corr_id, claimed)
                    self._log_claim(corr_id, claimed, ttl)
                    return claimed

            assert task.lease_expires_at is not None
            claimed = ClaimedTaskWork(
                task=task,
                claim_epoch=task.claim_epoch,
                worker_id=worker_id,
                lease_expires_at=task.lease_expires_at,
                is_resume=False,
                is_recovery=is_recovery,
            )
            self._audit_claim(conn, corr_id, claimed)
            self._log_claim(corr_id, claimed, ttl)
            return claimed

    def _log_claim(
        self,
        corr_id: UUID,
        claimed: ClaimedTaskWork,
        lease_ttl_seconds: float,
    ) -> None:
        event_name = "task.recovered" if claimed.is_recovery else "task.claimed"
        log_event(
            _LOGGER,
            logging.WARNING if claimed.is_recovery else logging.INFO,
            event_name,
            "Recovered stale task lease" if claimed.is_recovery else "Claimed task for execution",
            module="MOD-03",
            task_id=claimed.task.task_id,
            trace_id=claimed.task.trace_id,
            correlation_id=corr_id,
            metadata={
                "worker_id": claimed.worker_id,
                "claim_epoch": claimed.claim_epoch,
                "is_recovery": claimed.is_recovery,
                "is_resume": claimed.is_resume,
                "lease_ttl_seconds": lease_ttl_seconds,
            },
        )

    def heartbeat_lease(
        self,
        task_id: UUID,
        *,
        worker_id: str,
        claim_epoch: int,
        lease_ttl_seconds: float | None = None,
    ) -> TaskRecord:
        """Renew worker lease without altering ``claim_epoch`` or ``task_version``."""
        ttl = self._lease_ttl_seconds if lease_ttl_seconds is None else float(lease_ttl_seconds)
        if ttl <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")

        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                UPDATE orbi_app.tasks
                SET lease_expires_at = now() + (%s::double precision * interval '1 second'),
                    updated_at = now()
                WHERE task_id = %s
                  AND status IN ('RUNNING', 'SUSPENDING_FOR_USER')
                  AND claimed_by_worker_id = %s
                  AND claim_epoch = %s
                  AND lease_expires_at IS NOT NULL
                  AND lease_expires_at > now()
                RETURNING {_TASK_COLUMNS}
                """,
                (ttl, task_id, worker_id, claim_epoch),
            ).fetchone()
            if row is None:
                exists = conn.execute(
                    "SELECT status, claimed_by_worker_id, claim_epoch FROM orbi_app.tasks WHERE task_id = %s",
                    (task_id,),
                ).fetchone()
                if exists is None:
                    raise TaskNotFoundError(f"Task {task_id} not found")
                raise StaleWorkerClaimError(
                    f"Worker {worker_id!r} (epoch={claim_epoch}) cannot heartbeat task {task_id}: "
                    f"current status={exists['status']}, worker={exists['claimed_by_worker_id']!r}, "
                    f"epoch={exists['claim_epoch']}"
                )

            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET lease_expires_at = now() + (%s::double precision * interval '1 second'),
                    updated_at = now()
                WHERE task_id = %s
                  AND event_type = 'RESUME_TASK'
                  AND status = 'PROCESSING'
                  AND claimed_by_worker_id = %s
                """,
                (ttl, task_id, worker_id),
            )
            return _row_to_task(row)

    def prepare_suspension(
        self,
        *,
        task_id: UUID,
        worker_id: str,
        claim_epoch: int,
        logical_interaction_key: str,
        interaction_type: InteractionType,
        prompt_payload: Mapping[str, Any],
        waiting_reason: WaitingReason | None = None,
        approval_spec: ApprovalSpec | None = None,
        expires_at: datetime | None = None,
        correlation_id: UUID | None = None,
    ) -> SuspensionPreparation:
        """Phase 1 of human-in-the-loop suspension (``RUNNING -> SUSPENDING_FOR_USER``)."""
        if not logical_interaction_key or not logical_interaction_key.strip():
            raise ValueError("logical_interaction_key must be non-empty")
        prompt_dict = _normalize_prompt_payload(
            prompt_payload,
            interaction_type=interaction_type,
        )
        validate_json_value(prompt_dict, allow_floats=True)
        if expires_at is not None and (expires_at.tzinfo is None or expires_at.utcoffset() is None):
            raise ValueError("expires_at must be timezone-aware")

        if interaction_type == InteractionType.APPROVAL:
            if approval_spec is None:
                raise ValueError("approval_spec is required when interaction_type=APPROVAL")
            if self._approval_hmac_secret is None:
                raise ValueError("approval_hmac_secret must be configured to issue approvals")

        resolved_reason = waiting_reason or _default_waiting_reason(interaction_type)
        corr_id = correlation_id or uuid4()

        with self._pools.app_connection() as conn:
            task_row = conn.execute(
                f"SELECT {_TASK_COLUMNS} FROM orbi_app.tasks WHERE task_id = %s FOR UPDATE",
                (task_id,),
            ).fetchone()
            if task_row is None:
                raise TaskNotFoundError(f"Task {task_id} not found")
            task = _row_to_task(task_row)

            pg_now = self._pg_now(conn)
            self._require_active_claim(
                task,
                worker_id=worker_id,
                claim_epoch=claim_epoch,
                pg_now=pg_now,
                allowed_statuses=(TaskStatus.RUNNING, TaskStatus.SUSPENDING_FOR_USER),
            )
            if task.cancellation_requested:
                raise InvalidTaskStateTransitionError(
                    f"Task {task_id} has cancellation_requested=True and cannot suspend"
                )

            existing_inter_row = conn.execute(
                f"""
                SELECT {_INTERACTION_COLUMNS}
                FROM orbi_app.interaction_requests
                WHERE task_id = %s
                  AND execution_id = %s
                  AND logical_interaction_key = %s
                FOR UPDATE
                """,
                (task_id, task.execution_id, logical_interaction_key),
            ).fetchone()

            if existing_inter_row is not None:
                interaction = _row_to_interaction(existing_inter_row)
                approval_row = conn.execute(
                    f"""
                    SELECT {_APPROVAL_COLUMNS}
                    FROM orbi_app.approval_requests
                    WHERE interaction_id = %s
                    """,
                    (interaction.interaction_id,),
                ).fetchone()
                approval = _row_to_approval(approval_row) if approval_row is not None else None
                if interaction.status == InteractionStatus.RESPONDED:
                    return SuspensionPreparation(
                        task=task,
                        interaction=interaction,
                        approval=approval,
                        deduplicated=True,
                    )
                if (
                    task.status != TaskStatus.SUSPENDING_FOR_USER
                    or task.active_interaction_id != interaction.interaction_id
                ):
                    task_row = conn.execute(
                        f"""
                        UPDATE orbi_app.tasks
                        SET status = 'SUSPENDING_FOR_USER',
                            waiting_reason = %s,
                            active_interaction_id = %s,
                            task_version = task_version + 1,
                            updated_at = now()
                        WHERE task_id = %s
                        RETURNING {_TASK_COLUMNS}
                        """,
                        (resolved_reason.value, interaction.interaction_id, task_id),
                    ).fetchone()
                    assert task_row is not None
                    task = _row_to_task(task_row)
                return SuspensionPreparation(
                    task=task,
                    interaction=interaction,
                    approval=approval,
                    deduplicated=True,
                )

            # Close any prior active RESUME_TASK outbox event before creating a follow-up interrupt.
            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'PROCESSED',
                    processed_at = now(),
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = now()
                WHERE task_id = %s
                  AND event_type = 'RESUME_TASK'
                  AND status IN ('PENDING', 'PROCESSING')
                """,
                (task_id,),
            )

            interaction_id = uuid4()
            inter_expires_at = expires_at
            approval_expires_at: datetime | None = None
            if approval_spec is not None:
                ttl_secs = (
                    approval_spec.ttl_seconds
                    if approval_spec.ttl_seconds is not None
                    else self._default_approval_ttl_seconds
                )
                if ttl_secs < 1:
                    raise ValueError("approval ttl_seconds must be >= 1")
                approval_expires_at = pg_now + timedelta(seconds=ttl_secs)
                if inter_expires_at is not None and inter_expires_at < approval_expires_at:
                    approval_expires_at = inter_expires_at
                if task.expires_at is not None and task.expires_at < approval_expires_at:
                    approval_expires_at = task.expires_at
                if inter_expires_at is None or approval_expires_at < inter_expires_at:
                    inter_expires_at = approval_expires_at
            if task.expires_at is not None and (
                inter_expires_at is None or task.expires_at < inter_expires_at
            ):
                inter_expires_at = task.expires_at

            inter_row = conn.execute(
                f"""
                INSERT INTO orbi_app.interaction_requests (
                    interaction_id,
                    tenant_id,
                    task_id,
                    execution_id,
                    logical_interaction_key,
                    interaction_type,
                    status,
                    prompt_payload,
                    expires_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, 'PENDING', %s, %s)
                RETURNING {_INTERACTION_COLUMNS}
                """,
                (
                    interaction_id,
                    task.tenant_id,
                    task_id,
                    task.execution_id,
                    logical_interaction_key,
                    interaction_type.value,
                    Jsonb(prompt_dict),
                    inter_expires_at,
                ),
            ).fetchone()
            assert inter_row is not None
            interaction = _row_to_interaction(inter_row)

            tuples_to_register = [
                TupleKey(
                    user=task.owner_principal,
                    relation="owner_principal",
                    object=format_ref("interaction_request", str(interaction_id)),
                ),
                TupleKey(
                    user=format_ref("tenant", str(task.tenant_id)),
                    relation="tenant",
                    object=format_ref("interaction_request", str(interaction_id)),
                ),
            ]

            approval: ApprovalRecord | None = None
            if approval_spec is not None:
                assert self._approval_hmac_secret is not None
                policy_state = self._authz_service.get_policy_state()
                if policy_state is None:
                    raise RuntimeError("OpenFGA authorization store is not bootstrapped")

                canonical_args_hash = self._resolve_canonical_arguments_hash(
                    conn,
                    approval_spec=approval_spec,
                )
                assert approval_expires_at is not None

                approval_id = uuid4()
                binding_digest = compute_approval_binding_digest(
                    approval_id=approval_id,
                    user_id=approval_spec.user_id,
                    task_id=task_id,
                    execution_id=task.execution_id,
                    automation_generation=approval_spec.automation_generation,
                    tool_id=approval_spec.tool_id,
                    tool_version=approval_spec.tool_version,
                    canonical_arguments_hash=canonical_args_hash,
                    target_resource=approval_spec.target_resource,
                    policy_version=policy_state.policy_version,
                    expires_at=approval_expires_at,
                )
                signature_hmac = compute_approval_hmac(
                    binding_digest=binding_digest,
                    secret=self._approval_hmac_secret,
                )
                approval_row = conn.execute(
                    f"""
                    INSERT INTO orbi_app.approval_requests (
                        approval_id,
                        tenant_id,
                        task_id,
                        execution_id,
                        interaction_id,
                        user_id,
                        automation_generation,
                        tool_id,
                        tool_version,
                        canonical_arguments_hash,
                        target_resource,
                        policy_version,
                        binding_digest,
                        signature_hmac,
                        status,
                        expires_at
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'PENDING', %s
                    )
                    RETURNING {_APPROVAL_COLUMNS}
                    """,
                    (
                        approval_id,
                        task.tenant_id,
                        task_id,
                        task.execution_id,
                        interaction_id,
                        approval_spec.user_id,
                        approval_spec.automation_generation,
                        approval_spec.tool_id,
                        approval_spec.tool_version,
                        canonical_args_hash,
                        approval_spec.target_resource,
                        policy_state.policy_version,
                        binding_digest,
                        signature_hmac,
                        approval_expires_at,
                    ),
                ).fetchone()
                assert approval_row is not None
                approval = _row_to_approval(approval_row)

                tuples_to_register.extend(
                    [
                        TupleKey(
                            user=task.owner_principal,
                            relation="owner",
                            object=format_ref("approval_request", str(approval_id)),
                        ),
                        TupleKey(
                            user=format_ref("tenant", str(task.tenant_id)),
                            relation="tenant",
                            object=format_ref("approval_request", str(approval_id)),
                        ),
                    ]
                )
                if approval_spec.user_id != task.owner_principal:
                    tuples_to_register.extend(
                        [
                            TupleKey(
                                user=approval_spec.user_id,
                                relation="approver",
                                object=format_ref("interaction_request", str(interaction_id)),
                            ),
                            TupleKey(
                                user=approval_spec.user_id,
                                relation="approver",
                                object=format_ref("approval_request", str(approval_id)),
                            ),
                        ]
                    )

            updated_task_row = conn.execute(
                f"""
                UPDATE orbi_app.tasks
                SET status = 'SUSPENDING_FOR_USER',
                    waiting_reason = %s,
                    active_interaction_id = %s,
                    task_version = task_version + 1,
                    updated_at = now()
                WHERE task_id = %s
                RETURNING {_TASK_COLUMNS}
                """,
                (resolved_reason.value, interaction_id, task_id),
            ).fetchone()
            assert updated_task_row is not None
            updated_task = _row_to_task(updated_task_row)

            # Fail-closed OpenFGA entity tuple registration WITHOUT bumping policy_version.
            self._authz_service.register_entity_tuples(
                writes=tuples_to_register,
                actor=worker_id,
                correlation_id=corr_id,
            )

            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=task.tenant_id,
                task_id=task_id,
                interaction_id=interaction_id,
                event_type="task.suspension_prepared",
                actor=worker_id,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "interaction_type": interaction_type.value,
                    "logical_interaction_key": logical_interaction_key,
                    "approval_id": str(approval.approval_id) if approval else None,
                    "task_version": updated_task.task_version,
                },
                conn=conn,
            )
            return SuspensionPreparation(
                task=updated_task,
                interaction=interaction,
                approval=approval,
                deduplicated=False,
            )

    def commit_suspension_waiting(
        self,
        *,
        task_id: UUID,
        interaction_id: UUID,
        worker_id: str,
        claim_epoch: int,
        checkpoint_id: str,
        correlation_id: UUID | None = None,
    ) -> TaskRecord:
        """Phase 2 of suspension: finalize ``SUSPENDING_FOR_USER -> WAITING_FOR_USER`` after checkpoint."""
        if not checkpoint_id or not checkpoint_id.strip():
            raise ValueError("checkpoint_id must be non-empty before entering WAITING_FOR_USER")
        corr_id = correlation_id or uuid4()

        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"SELECT {_TASK_COLUMNS} FROM orbi_app.tasks WHERE task_id = %s FOR UPDATE",
                (task_id,),
            ).fetchone()
            if row is None:
                raise TaskNotFoundError(f"Task {task_id} not found")
            task = _row_to_task(row)
            pg_now = self._pg_now(conn)
            self._require_active_claim(
                task,
                worker_id=worker_id,
                claim_epoch=claim_epoch,
                pg_now=pg_now,
                allowed_statuses=(TaskStatus.SUSPENDING_FOR_USER,),
            )
            if task.active_interaction_id != interaction_id:
                raise InvalidTaskStateTransitionError(
                    f"Task {task_id} active_interaction_id={task.active_interaction_id} "
                    f"does not match {interaction_id}"
                )

            updated_row = conn.execute(
                f"""
                UPDATE orbi_app.tasks
                SET status = 'WAITING_FOR_USER',
                    current_checkpoint_id = %s,
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    resume_token_id = NULL,
                    task_version = task_version + 1,
                    updated_at = now()
                WHERE task_id = %s
                RETURNING {_TASK_COLUMNS}
                """,
                (checkpoint_id, task_id),
            ).fetchone()
            assert updated_row is not None
            updated = _row_to_task(updated_row)

            self._insert_outbox_event(
                conn,
                tenant_id=updated.tenant_id,
                task_id=task_id,
                execution_id=updated.execution_id,
                interaction_id=interaction_id,
                event_type=OutboxEventType.SUSPENDED_WAITING_FOR_USER,
                payload={
                    "checkpoint_id": checkpoint_id,
                    "waiting_reason": (
                        updated.waiting_reason.value if updated.waiting_reason else None
                    ),
                },
            )
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=updated.tenant_id,
                task_id=task_id,
                interaction_id=interaction_id,
                event_type="task.waiting_for_user",
                actor=worker_id,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "checkpoint_id": checkpoint_id,
                    "task_version": updated.task_version,
                },
                conn=conn,
            )
            return updated

    def create_standalone_interaction(
        self,
        *,
        task_id: UUID,
        logical_interaction_key: str,
        interaction_type: InteractionType,
        prompt_payload: Mapping[str, Any],
        expires_at: datetime | None = None,
        extra_responder_principals: Sequence[str] = (),
        actor: str = "system:mod03_standalone_interaction",
        correlation_id: UUID | None = None,
    ) -> StandaloneInteractionResult:
        """Create a non-suspending standalone interaction (e.g., async post-turn prompt).

        Does NOT modify ``orbi_app.tasks.status``, ``active_interaction_id``, or
        ``resume_token_id``, and never resumes completed tasks. Enqueues an idempotent
        ``DELIVER_INTERACTION_PROMPT`` outbox event for MOD-18 delivery.
        """
        if not logical_interaction_key or not logical_interaction_key.strip():
            raise ValueError("logical_interaction_key must be non-empty")
        if interaction_type == InteractionType.APPROVAL:
            raise ValueError(
                "Standalone interactions cannot issue APPROVAL requests; "
                "use prepare_suspension() for action-bound approvals"
            )
        if expires_at is not None and (expires_at.tzinfo is None or expires_at.utcoffset() is None):
            raise ValueError("expires_at must be timezone-aware")

        prompt_dict = _normalize_prompt_payload(
            prompt_payload,
            interaction_type=interaction_type,
            standalone=True,
        )
        validate_json_value(prompt_dict, allow_floats=True)
        corr_id = correlation_id or uuid4()

        with self._pools.app_connection() as conn:
            task_row = conn.execute(
                f"SELECT {_TASK_COLUMNS} FROM orbi_app.tasks WHERE task_id = %s",
                (task_id,),
            ).fetchone()
            if task_row is None:
                raise TaskNotFoundError(f"Task {task_id} not found")
            task = _row_to_task(task_row)

            existing_inter_row = conn.execute(
                f"""
                SELECT {_INTERACTION_COLUMNS}
                FROM orbi_app.interaction_requests
                WHERE task_id = %s
                  AND execution_id = %s
                  AND logical_interaction_key = %s
                FOR UPDATE
                """,
                (task_id, task.execution_id, logical_interaction_key),
            ).fetchone()
            if existing_inter_row is not None:
                existing_inter = _row_to_interaction(existing_inter_row)
                outbox = self._insert_deliver_interaction_outbox_once(
                    conn,
                    tenant_id=task.tenant_id,
                    task_id=task.task_id,
                    execution_id=task.execution_id,
                    interaction_id=existing_inter.interaction_id,
                    payload={
                        "interaction_id": str(existing_inter.interaction_id),
                        "interaction_type": existing_inter.interaction_type.value,
                        "standalone": True,
                    },
                )
                return StandaloneInteractionResult(
                    task=task,
                    interaction=existing_inter,
                    delivery_event_id=outbox.event_id,
                    deduplicated=True,
                )

            interaction_id = uuid4()
            inter_row = conn.execute(
                f"""
                INSERT INTO orbi_app.interaction_requests (
                    interaction_id,
                    tenant_id,
                    task_id,
                    execution_id,
                    logical_interaction_key,
                    interaction_type,
                    status,
                    interaction_version,
                    prompt_payload,
                    expires_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, 'PENDING', 1, %s, %s)
                RETURNING {_INTERACTION_COLUMNS}
                """,
                (
                    interaction_id,
                    task.tenant_id,
                    task.task_id,
                    task.execution_id,
                    logical_interaction_key,
                    interaction_type.value,
                    Jsonb(prompt_dict),
                    expires_at,
                ),
            ).fetchone()
            assert inter_row is not None
            interaction = _row_to_interaction(inter_row)

            tuples_to_register: list[TupleKey] = [
                TupleKey(
                    user=task.owner_principal,
                    relation="owner_principal",
                    object=format_ref("interaction_request", str(interaction_id)),
                ),
                TupleKey(
                    user=format_ref("tenant", str(task.tenant_id)),
                    relation="tenant",
                    object=format_ref("interaction_request", str(interaction_id)),
                ),
            ]
            for extra in extra_responder_principals:
                cleaned = str(extra).strip()
                if cleaned and cleaned != task.owner_principal:
                    tuples_to_register.append(
                        TupleKey(
                            user=cleaned,
                            relation="responder",
                            object=format_ref("interaction_request", str(interaction_id)),
                        )
                    )

            self._authz_service.register_entity_tuples(
                writes=tuples_to_register,
                actor=actor,
                correlation_id=corr_id,
            )

            outbox = self._insert_deliver_interaction_outbox_once(
                conn,
                tenant_id=task.tenant_id,
                task_id=task.task_id,
                execution_id=task.execution_id,
                interaction_id=interaction_id,
                payload={
                    "interaction_id": str(interaction_id),
                    "interaction_type": interaction_type.value,
                    "standalone": True,
                },
            )
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=task.tenant_id,
                task_id=task.task_id,
                interaction_id=interaction_id,
                event_type="interaction.standalone_created",
                actor=actor,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "interaction_type": interaction_type.value,
                    "logical_interaction_key": logical_interaction_key,
                    "delivery_event_id": str(outbox.event_id),
                    "presentation_kind": prompt_dict.get("presentation_kind"),
                },
                conn=conn,
            )
            return StandaloneInteractionResult(
                task=task,
                interaction=interaction,
                delivery_event_id=outbox.event_id,
                deduplicated=False,
            )

    def get_interaction_by_logical_key(
        self,
        *,
        task_id: UUID,
        logical_interaction_key: str,
    ) -> InteractionRecord | None:
        """Fetch the latest interaction for ``(task_id, logical_interaction_key)``."""
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_INTERACTION_COLUMNS}
                FROM orbi_app.interaction_requests
                WHERE task_id = %s
                  AND logical_interaction_key = %s
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (task_id, logical_interaction_key),
            ).fetchone()
            return _row_to_interaction(row) if row is not None else None

    def count_open_standalone_memory_interactions(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
    ) -> int:
        """Count currently open (unexpired PENDING) standalone memory clarification prompts for a user."""
        with self._pools.app_connection() as conn:
            row = conn.execute(
                """
                SELECT count(*) AS cnt
                FROM orbi_app.interaction_requests i
                JOIN orbi_app.tasks t ON t.task_id = i.task_id
                WHERE i.tenant_id = %s
                  AND t.owner_user_id = %s
                  AND i.status = 'PENDING'
                  AND (i.expires_at IS NULL OR i.expires_at > now())
                  AND i.prompt_payload ->> 'clarification_kind' = 'MEMORY_CLARIFICATION'
                  AND COALESCE((i.prompt_payload ->> 'standalone')::boolean, false) = true
                """,
                (tenant_id, owner_user_id),
            ).fetchone()
            return int(row["cnt"]) if row is not None else 0

    def cancel_standalone_interaction(
        self,
        *,
        interaction_id: UUID,
        reason: str,
        actor: str = "system:memory_reconciler",
        correlation_id: UUID | None = None,
    ) -> bool:
        """Idempotently cancel an open standalone interaction and supersede pending prompt delivery."""
        corr_id = correlation_id or uuid4()
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                UPDATE orbi_app.interaction_requests
                SET status = 'CANCELLED',
                    interaction_version = interaction_version + 1,
                    updated_at = now()
                WHERE interaction_id = %s
                  AND status = 'PENDING'
                  AND COALESCE((prompt_payload ->> 'standalone')::boolean, false) = true
                RETURNING {_INTERACTION_COLUMNS}
                """,
                (interaction_id,),
            ).fetchone()
            if row is None:
                return False
            inter = _row_to_interaction(row)
            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'SUPERSEDED',
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = now()
                WHERE interaction_id = %s
                  AND event_type = 'DELIVER_INTERACTION_PROMPT'
                  AND status IN ('PENDING', 'PROCESSING')
                """,
                (interaction_id,),
            )
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=inter.tenant_id,
                task_id=inter.task_id,
                interaction_id=interaction_id,
                event_type="interaction.standalone_cancelled",
                actor=actor,
                outcome=AuditOutcome.INFO,
                details={"reason": reason},
                conn=conn,
            )
            return True

    def enqueue_async_user_notice(
        self,
        *,
        task_id: UUID,
        notice_text: str,
        dedupe_key: str,
        notice_kind: str = "MEMORY_RECONCILIATION_NOTICE",
        source_interaction_id: UUID | None = None,
        actor: str = "system:memory_reconciler",
        correlation_id: UUID | None = None,
    ) -> OutboxEventRecord:
        """Idempotently enqueue a concise plain-text async notice for MOD-18 delivery."""
        cleaned_text = notice_text.strip()
        cleaned_key = dedupe_key.strip()
        if not cleaned_text:
            raise ValueError("notice_text must not be empty")
        if not cleaned_key:
            raise ValueError("dedupe_key must not be empty")
        corr_id = correlation_id or uuid4()

        with self._pools.app_connection() as conn:
            task_row = conn.execute(
                f"SELECT {_TASK_COLUMNS} FROM orbi_app.tasks WHERE task_id = %s FOR UPDATE",
                (task_id,),
            ).fetchone()
            if task_row is None:
                raise TaskNotFoundError(f"Task {task_id} not found")
            task = _row_to_task(task_row)

            existing = conn.execute(
                f"""
                SELECT {_OUTBOX_COLUMNS}
                FROM orbi_app.task_lifecycle_outbox
                WHERE task_id = %s
                  AND event_type = 'DELIVER_INTERACTION_PROMPT'
                  AND interaction_id IS NULL
                  AND payload ->> 'delivery_kind' = 'ASYNC_NOTICE'
                  AND payload ->> 'dedupe_key' = %s
                ORDER BY created_at ASC
                LIMIT 1
                """,
                (task_id, cleaned_key),
            ).fetchone()
            if existing is not None:
                return _row_to_outbox(existing)

            payload: dict[str, Any] = {
                "delivery_kind": "ASYNC_NOTICE",
                "notice_kind": notice_kind.strip() or "ASYNC_NOTICE",
                "dedupe_key": cleaned_key,
                "notice_text": cleaned_text,
            }
            if source_interaction_id is not None:
                payload["source_interaction_id"] = str(source_interaction_id)
            validate_json_value(payload, allow_floats=True)

            outbox = self._insert_outbox_event(
                conn,
                tenant_id=task.tenant_id,
                task_id=task.task_id,
                execution_id=task.execution_id,
                interaction_id=None,
                event_type=OutboxEventType.DELIVER_INTERACTION_PROMPT,
                payload=payload,
            )
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=task.tenant_id,
                task_id=task.task_id,
                interaction_id=source_interaction_id,
                event_type="task.async_notice_enqueued",
                actor=actor,
                outcome=AuditOutcome.INFO,
                details={
                    "outbox_event_id": str(outbox.event_id),
                    "notice_kind": payload["notice_kind"],
                    "dedupe_key": cleaned_key,
                },
                conn=conn,
            )
            return outbox

    def get_interaction_page(
        self,
        *,
        interaction_id: UUID,
        actor_user_id: UUID,
        expected_tenant_id: UUID,
        page: int,
        expected_interaction_version: int | None = None,
        correlation_id: UUID | None = None,
    ) -> InteractionPageResult:
        """Authorize actor via MOD-09 and return a bounded option page without mutating state."""
        if isinstance(page, bool) or not isinstance(page, int) or page < 0:
            raise ValueError("page must be a non-negative integer")
        corr_id = correlation_id or uuid4()
        actor_principal = format_ref("user", str(actor_user_id))

        with self._pools.app_connection() as conn:
            inter_row = conn.execute(
                f"""
                SELECT {_INTERACTION_COLUMNS}
                FROM orbi_app.interaction_requests
                WHERE interaction_id = %s
                """,
                (interaction_id,),
            ).fetchone()
            pg_now = self._pg_now(conn)
        if inter_row is None:
            raise InteractionNotFoundError(f"Interaction {interaction_id} not found")
        interaction = _row_to_interaction(inter_row)

        required_relation = (
            "approver" if interaction.interaction_type == InteractionType.APPROVAL else "responder"
        )
        check_res = self._authz_service.check(
            user=actor_principal,
            relation=required_relation,
            obj=format_ref("interaction_request", str(interaction_id)),
            correlation_id=corr_id,
        )
        if check_res.failed_closed or not check_res.allowed:
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=interaction.tenant_id,
                task_id=interaction.task_id,
                interaction_id=interaction_id,
                event_type="authz.interaction.denied",
                actor=actor_principal,
                outcome=AuditOutcome.DENIED,
                details={
                    "required_relation": required_relation,
                    "failed_closed": check_res.failed_closed,
                    "reason": check_res.reason,
                    "operation": "pagination",
                },
            )
            raise InteractionAuthorizationError(
                f"Principal {actor_principal!r} is not authorized ({required_relation}) "
                f"for interaction {interaction_id}: {check_res.reason}"
            )
        if interaction.tenant_id != expected_tenant_id:
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=interaction.tenant_id,
                task_id=interaction.task_id,
                interaction_id=interaction_id,
                event_type="authz.interaction.denied",
                actor=actor_principal,
                outcome=AuditOutcome.DENIED,
                details={
                    "reason": "tenant_mismatch",
                    "operation": "pagination",
                },
            )
            raise InteractionAuthorizationError(
                f"Tenant mismatch for interaction {interaction_id}"
            )
        if interaction.status != InteractionStatus.PENDING:
            raise InvalidTaskStateTransitionError(
                f"Interaction {interaction_id} is {interaction.status.value}, cannot paginate"
            )
        if (
            expected_interaction_version is not None
            and interaction.interaction_version != expected_interaction_version
        ):
            raise OptimisticLockError(
                f"Stale interaction_version for {interaction_id}: "
                f"expected {expected_interaction_version}, actual {interaction.interaction_version}"
            )
        if interaction.expires_at is not None and interaction.expires_at <= pg_now:
            raise InvalidTaskStateTransitionError(f"Interaction {interaction_id} has expired")

        raw_options = interaction.prompt_payload.get("options")
        options_list = list(raw_options) if isinstance(raw_options, list) else []
        raw_ps = interaction.prompt_payload.get("page_size")
        page_size = (
            int(raw_ps)
            if isinstance(raw_ps, int) and not isinstance(raw_ps, bool) and 1 <= raw_ps <= _MAX_PAGE_SIZE
            else _DEFAULT_PAGE_SIZE
        )
        total_options = len(options_list)
        total_pages = max(1, math.ceil(total_options / page_size))
        if page >= total_pages:
            raise ValueError(f"Requested page {page} out of bounds (total_pages={total_pages})")
        start = page * page_size
        sliced = tuple(
            dict(opt) if isinstance(opt, Mapping) else {"option_id": f"o{start + i}", "label": str(opt)}
            for i, opt in enumerate(options_list[start : start + page_size])
        )
        return InteractionPageResult(
            interaction=interaction,
            page=page,
            page_size=page_size,
            total_options=total_options,
            total_pages=total_pages,
            options=sliced,
        )

    def submit_interaction_response(
        self,
        *,
        interaction_id: UUID,
        responder_user_id: UUID,
        decision: ApprovalDecision | None = None,
        response_payload: Mapping[str, Any] | None = None,
        expected_tenant_id: UUID | None = None,
        expected_interaction_version: int | None = None,
        selected_option_id: str | None = None,
        correlation_id: UUID | None = None,
    ) -> InteractionSubmissionResult:
        """Authorize actor via MOD-09 (non-invalidating on deny), apply CAS, and enqueue outbox."""
        payload_dict = dict(response_payload or {})
        validate_json_value(payload_dict, allow_floats=True)
        corr_id = correlation_id or uuid4()
        responder_principal = format_ref("user", str(responder_user_id))

        with self._pools.app_connection() as conn:
            preview = conn.execute(
                f"""
                SELECT {_INTERACTION_COLUMNS}
                FROM orbi_app.interaction_requests
                WHERE interaction_id = %s
                """,
                (interaction_id,),
            ).fetchone()
        if preview is None:
            raise InteractionNotFoundError(f"Interaction {interaction_id} not found")
        inter_type = InteractionType(preview["interaction_type"])
        required_relation = "approver" if inter_type == InteractionType.APPROVAL else "responder"

        # ADR-004 Step 0: fail-closed OpenFGA check BEFORE any DB state mutation.
        check_res = self._authz_service.check(
            user=responder_principal,
            relation=required_relation,
            obj=format_ref("interaction_request", str(interaction_id)),
            correlation_id=corr_id,
        )
        if check_res.failed_closed or not check_res.allowed:
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=preview["tenant_id"],
                task_id=preview["task_id"],
                interaction_id=interaction_id,
                event_type="authz.interaction.denied",
                actor=responder_principal,
                outcome=AuditOutcome.DENIED,
                details={
                    "required_relation": required_relation,
                    "failed_closed": check_res.failed_closed,
                    "reason": check_res.reason,
                },
            )
            raise InteractionAuthorizationError(
                f"Principal {responder_principal!r} is not authorized ({required_relation}) "
                f"for interaction {interaction_id}: {check_res.reason}"
            )
        if expected_tenant_id is not None and preview["tenant_id"] != expected_tenant_id:
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=preview["tenant_id"],
                task_id=preview["task_id"],
                interaction_id=interaction_id,
                event_type="authz.interaction.denied",
                actor=responder_principal,
                outcome=AuditOutcome.DENIED,
                details={"reason": "tenant_mismatch"},
            )
            raise InteractionAuthorizationError(
                f"Tenant mismatch for interaction {interaction_id}"
            )

        failure_exc: Exception | None = None
        audit_after_commit: tuple[str, AuditOutcome, dict[str, Any], UUID, UUID] | None = None
        result: InteractionSubmissionResult | None = None

        with self._pools.app_connection() as conn:
            # Canonical lock order: tasks -> interaction_requests -> approval_requests
            # (prevents deadlocks under concurrent callback + reconciler execution).
            task_row = conn.execute(
                f"SELECT {_TASK_COLUMNS} FROM orbi_app.tasks WHERE task_id = %s FOR UPDATE",
                (preview["task_id"],),
            ).fetchone()
            if task_row is None:
                raise TaskNotFoundError(f"Task {preview['task_id']} not found")
            task = _row_to_task(task_row)

            inter_row = conn.execute(
                f"""
                SELECT {_INTERACTION_COLUMNS}
                FROM orbi_app.interaction_requests
                WHERE interaction_id = %s
                FOR UPDATE
                """,
                (interaction_id,),
            ).fetchone()
            if inter_row is None:
                raise InteractionNotFoundError(f"Interaction {interaction_id} not found")
            interaction = _row_to_interaction(inter_row)

            approval_row = conn.execute(
                f"""
                SELECT {_APPROVAL_COLUMNS}
                FROM orbi_app.approval_requests
                WHERE interaction_id = %s
                FOR UPDATE
                """,
                (interaction_id,),
            ).fetchone()
            approval = _row_to_approval(approval_row) if approval_row is not None else None

            if interaction.status == InteractionStatus.RESPONDED:
                stored_payload = interaction.response_payload or {}
                effective_replay_decision = decision
                if (
                    interaction.interaction_type == InteractionType.APPROVAL
                    and effective_replay_decision is None
                    and selected_option_id is not None
                ):
                    matched_replay_opt = _resolve_option_by_id(
                        interaction.prompt_payload, selected_option_id
                    )
                    if matched_replay_opt is not None and matched_replay_opt.get("decision") is not None:
                        effective_replay_decision = ApprovalDecision(
                            str(matched_replay_opt["decision"])
                        )
                if (
                    expected_interaction_version is not None
                    and expected_interaction_version != interaction.interaction_version - 1
                ):
                    raise OptimisticLockError(
                        f"Stale interaction_version for responded interaction {interaction_id}: "
                        f"expected {expected_interaction_version}, current {interaction.interaction_version}"
                    )
                if (
                    interaction.responded_by_user_id is not None
                    and interaction.responded_by_user_id != responder_user_id
                ):
                    raise InvalidTaskStateTransitionError(
                        f"Interaction {interaction_id} was already responded to by another user"
                    )
                if (
                    selected_option_id is not None
                    and stored_payload.get("selected_option_id") is not None
                    and stored_payload.get("selected_option_id") != selected_option_id
                ):
                    raise InvalidTaskStateTransitionError(
                        f"Interaction {interaction_id} was already responded to with a different option"
                    )
                if (
                    effective_replay_decision is not None
                    and stored_payload.get("decision") is not None
                    and stored_payload.get("decision") != effective_replay_decision.value
                ):
                    raise InvalidTaskStateTransitionError(
                        f"Interaction {interaction_id} was already responded to with a different decision"
                    )
                outbox_row = conn.execute(
                    """
                    SELECT event_id
                    FROM orbi_app.task_lifecycle_outbox
                    WHERE task_id = %s
                      AND execution_id = %s
                      AND interaction_id = %s
                      AND event_type = 'RESUME_TASK'
                    LIMIT 1
                    """,
                    (task.task_id, task.execution_id, interaction_id),
                ).fetchone()
                mem_outbox_row = conn.execute(
                    """
                    SELECT event_id
                    FROM orbi_app.task_lifecycle_outbox
                    WHERE task_id = %s
                      AND execution_id = %s
                      AND interaction_id = %s
                      AND event_type = 'MEMORY_CLARIFICATION_DECIDED'
                    LIMIT 1
                    """,
                    (task.task_id, task.execution_id, interaction_id),
                ).fetchone()
                return InteractionSubmissionResult(
                    task=task,
                    interaction=interaction,
                    approval=approval,
                    resume_event_id=outbox_row["event_id"] if outbox_row else None,
                    idempotent_replay=True,
                    memory_clarification_event_id=(
                        mem_outbox_row["event_id"] if mem_outbox_row else None
                    ),
                )

            if interaction.status != InteractionStatus.PENDING:
                raise InvalidTaskStateTransitionError(
                    f"Interaction {interaction_id} is {interaction.status.value}, cannot respond"
                )
            if (
                expected_interaction_version is not None
                and interaction.interaction_version != expected_interaction_version
            ):
                raise OptimisticLockError(
                    f"Stale interaction_version for {interaction_id}: "
                    f"expected {expected_interaction_version}, actual {interaction.interaction_version}"
                )

            if selected_option_id is not None:
                matched_opt = _resolve_option_by_id(interaction.prompt_payload, selected_option_id)
                if matched_opt is None:
                    raise ValueError(
                        f"Unknown option_id {selected_option_id!r} for interaction {interaction_id}"
                    )
                matched_label = str(matched_opt.get("label") or "").strip()
                option_payload = {
                    k: v
                    for k, v in matched_opt.items()
                    if k not in ("label", "style")
                }
                nested_payload = option_payload.pop("payload", None)
                if isinstance(nested_payload, Mapping):
                    option_payload = {**dict(nested_payload), **option_payload}
                payload_dict = {
                    **option_payload,
                    **payload_dict,
                    "selected_option_id": selected_option_id,
                }
                if matched_label:
                    payload_dict["selected_label"] = matched_label
                if (
                    interaction.interaction_type == InteractionType.APPROVAL
                    and decision is None
                    and matched_opt.get("decision") is not None
                ):
                    decision = ApprovalDecision(str(matched_opt["decision"]))

            is_standalone = bool(interaction.prompt_payload.get("standalone"))
            pg_now = self._pg_now(conn)
            task_expired = (
                (not is_standalone)
                and task.expires_at is not None
                and task.expires_at <= pg_now
            )
            inter_expired = (
                interaction.expires_at is not None and interaction.expires_at <= pg_now
            )
            approval_expired = approval is not None and approval.expires_at <= pg_now

            if task_expired or inter_expired or approval_expired:
                if task_expired and task.status not in TERMINAL_TASK_STATUSES:
                    _, _, expired_now = self._expire_task_cascade(
                        conn,
                        task_id=task.task_id,
                        invalidation_reason="PARENT_TASK_EXPIRED",
                    )
                    if expired_now:
                        self._audit_service.record_event(
                            correlation_id=corr_id,
                            tenant_id=task.tenant_id,
                            task_id=task.task_id,
                            interaction_id=interaction_id,
                            event_type="task.expired",
                            actor=responder_principal,
                            outcome=AuditOutcome.INFO,
                            details={"reason": "parent_task_ttl_expired"},
                            conn=conn,
                        )
                elif (
                    (not is_standalone)
                    and task.status == TaskStatus.WAITING_FOR_USER
                    and task.active_interaction_id == interaction_id
                ):
                    _, _, expired_now = self._expire_task_cascade(
                        conn,
                        task_id=task.task_id,
                        invalidation_reason="INTERACTION_TTL_EXPIRED",
                        outbox_reason="INTERACTION_EXPIRED",
                        expired_interaction_id=interaction_id,
                    )
                    if expired_now:
                        self._audit_service.record_event(
                            correlation_id=corr_id,
                            tenant_id=task.tenant_id,
                            task_id=task.task_id,
                            interaction_id=interaction_id,
                            event_type="task.expired",
                            actor=responder_principal,
                            outcome=AuditOutcome.INFO,
                            details={
                                "reason": "INTERACTION_EXPIRED",
                                "expired_interaction_id": str(interaction_id),
                            },
                            conn=conn,
                        )
                else:
                    conn.execute(
                        """
                        UPDATE orbi_app.interaction_requests
                        SET status = 'EXPIRED',
                            interaction_version = interaction_version + 1,
                            updated_at = now()
                        WHERE interaction_id = %s
                          AND status = 'PENDING'
                        """,
                        (interaction_id,),
                    )
                    if approval is not None and approval.status in (
                        ApprovalStatus.PENDING,
                        ApprovalStatus.APPROVED,
                    ):
                        conn.execute(
                            """
                            UPDATE orbi_app.approval_requests
                            SET status = 'EXPIRED',
                                invalidation_reason = 'APPROVAL_TTL_EXPIRED',
                                updated_at = now()
                            WHERE approval_id = %s
                            """,
                            (approval.approval_id,),
                        )
                failure_exc = InvalidTaskStateTransitionError(
                    f"Interaction {interaction_id} has expired"
                )
                audit_after_commit = (
                    "interaction.expired",
                    AuditOutcome.DENIED,
                    {"reason": "ttl_expired"},
                    task.tenant_id,
                    task.task_id,
                )
            elif (not is_standalone) and (
                task.status != TaskStatus.WAITING_FOR_USER
                or task.active_interaction_id != interaction_id
                or task.cancellation_requested
            ):
                raise InvalidTaskStateTransitionError(
                    f"Task {task.task_id} is not waiting on interaction {interaction_id} "
                    f"(status={task.status.value}, active={task.active_interaction_id}, "
                    f"cancelled={task.cancellation_requested})"
                )
            else:
                updated_approval = approval
                if interaction.interaction_type == InteractionType.APPROVAL:
                    if decision is None:
                        raise ValueError("decision (APPROVE or REJECT) is required for APPROVAL")
                    if approval is None or approval.status != ApprovalStatus.PENDING:
                        raise InvalidTaskStateTransitionError(
                            f"Approval for interaction {interaction_id} is not PENDING"
                        )
                    payload_dict = {**payload_dict, "decision": decision.value}

                    if decision == ApprovalDecision.APPROVE:
                        if self._approval_hmac_secret is None:
                            raise ValueError("approval_hmac_secret is not configured")
                        expected_digest = compute_approval_binding_digest(
                            approval_id=approval.approval_id,
                            user_id=approval.user_id,
                            task_id=approval.task_id,
                            execution_id=approval.execution_id,
                            automation_generation=approval.automation_generation,
                            tool_id=approval.tool_id,
                            tool_version=approval.tool_version,
                            canonical_arguments_hash=approval.canonical_arguments_hash,
                            target_resource=approval.target_resource,
                            policy_version=approval.policy_version,
                            expires_at=approval.expires_at,
                        )
                        hmac_ok = (
                            expected_digest == approval.binding_digest
                            and verify_approval_hmac(
                                binding_digest=approval.binding_digest,
                                signature_hmac=approval.signature_hmac,
                                secret=self._approval_hmac_secret,
                            )
                        )
                        policy_state = self._authz_service.get_policy_state()
                        if not hmac_ok:
                            conn.execute(
                                """
                                UPDATE orbi_app.approval_requests
                                SET status = 'INVALIDATED',
                                    invalidation_reason = 'BINDING_OR_HMAC_MISMATCH',
                                    updated_at = now()
                                WHERE approval_id = %s
                                """,
                                (approval.approval_id,),
                            )
                            failure_exc = InvalidTaskStateTransitionError(
                                f"Approval {approval.approval_id} binding/HMAC verification failed"
                            )
                            audit_after_commit = (
                                "approval.invalidated",
                                AuditOutcome.DENIED,
                                {"reason": "BINDING_OR_HMAC_MISMATCH"},
                                task.tenant_id,
                                task.task_id,
                            )
                        elif (
                            policy_state is None
                            or policy_state.policy_version != approval.policy_version
                        ):
                            conn.execute(
                                """
                                UPDATE orbi_app.approval_requests
                                SET status = 'INVALIDATED',
                                    invalidation_reason = 'POLICY_VERSION_DRIFT',
                                    updated_at = now()
                                WHERE approval_id = %s
                                """,
                                (approval.approval_id,),
                            )
                            failure_exc = InvalidTaskStateTransitionError(
                                f"Approval {approval.approval_id} invalidated by policy_version drift"
                            )
                            audit_after_commit = (
                                "approval.invalidated",
                                AuditOutcome.DENIED,
                                {
                                    "reason": "POLICY_VERSION_DRIFT",
                                    "bound_policy_version": approval.policy_version,
                                    "current_policy_version": (
                                        policy_state.policy_version if policy_state else None
                                    ),
                                },
                                task.tenant_id,
                                task.task_id,
                            )

                if failure_exc is None:
                    new_resume_token_id = None if is_standalone else uuid4()
                    expected_iv = interaction.interaction_version
                    updated_inter_row = conn.execute(
                        f"""
                        UPDATE orbi_app.interaction_requests
                        SET status = 'RESPONDED',
                            interaction_version = interaction_version + 1,
                            response_payload = %s,
                            responded_by_user_id = %s,
                            responded_at = now(),
                            resume_token_id = %s,
                            updated_at = now()
                        WHERE interaction_id = %s
                          AND interaction_version = %s
                          AND status = 'PENDING'
                        RETURNING {_INTERACTION_COLUMNS}
                        """,
                        (
                            Jsonb(payload_dict),
                            responder_user_id,
                            new_resume_token_id,
                            interaction_id,
                            expected_iv,
                        ),
                    ).fetchone()
                    if updated_inter_row is None:
                        raise OptimisticLockError(
                            f"Concurrent update on interaction {interaction_id}"
                        )
                    updated_interaction = _row_to_interaction(updated_inter_row)

                    if interaction.interaction_type == InteractionType.APPROVAL and approval is not None:
                        target_approval_status = (
                            ApprovalStatus.APPROVED
                            if decision == ApprovalDecision.APPROVE
                            else ApprovalStatus.REJECTED
                        )
                        updated_app_row = conn.execute(
                            f"""
                            UPDATE orbi_app.approval_requests
                            SET status = %s,
                                decided_by_user_id = %s,
                                decided_at = now(),
                                updated_at = now()
                            WHERE approval_id = %s
                              AND status = 'PENDING'
                            RETURNING {_APPROVAL_COLUMNS}
                            """,
                            (
                                target_approval_status.value,
                                responder_user_id,
                                approval.approval_id,
                            ),
                        ).fetchone()
                        assert updated_app_row is not None
                        updated_approval = _row_to_approval(updated_app_row)

                    resume_event_id: UUID | None = None
                    if is_standalone:
                        # Standalone asynchronous interactions NEVER resume completed tasks.
                        updated_task = task
                    else:
                        updated_task_row = conn.execute(
                            f"""
                            UPDATE orbi_app.tasks
                            SET resume_token_id = %s,
                                task_version = task_version + 1,
                                updated_at = now()
                            WHERE task_id = %s
                            RETURNING {_TASK_COLUMNS}
                            """,
                            (new_resume_token_id, task.task_id),
                        ).fetchone()
                        assert updated_task_row is not None
                        updated_task = _row_to_task(updated_task_row)

                        resume_event = self._insert_resume_outbox_once(
                            conn,
                            tenant_id=updated_task.tenant_id,
                            task_id=updated_task.task_id,
                            execution_id=updated_task.execution_id,
                            interaction_id=interaction_id,
                            payload={
                                "interaction_id": str(interaction_id),
                                "resume_token_id": str(new_resume_token_id),
                                "approval_id": (
                                    str(updated_approval.approval_id)
                                    if updated_approval is not None
                                    else None
                                ),
                                "decision": decision.value if decision is not None else None,
                            },
                        )
                        resume_event_id = resume_event.event_id
                    memory_clarification_event_id: UUID | None = None
                    if (
                        interaction.interaction_type == InteractionType.CLARIFICATION
                        and interaction.prompt_payload.get("clarification_kind")
                        == "MEMORY_CLARIFICATION"
                    ):
                        mem_event = self._insert_memory_clarification_outbox_once(
                            conn,
                            tenant_id=updated_task.tenant_id,
                            task_id=updated_task.task_id,
                            execution_id=updated_task.execution_id,
                            interaction_id=interaction_id,
                            payload={
                                "interaction_id": str(interaction_id),
                                "task_id": str(updated_task.task_id),
                                "tenant_id": str(updated_task.tenant_id),
                                "candidate_id": interaction.prompt_payload.get("candidate_id"),
                                "expected_operation": interaction.prompt_payload.get(
                                    "proposed_operation"
                                ),
                                "responder_user_id": str(responder_user_id),
                                "response_payload": payload_dict,
                            },
                        )
                        memory_clarification_event_id = mem_event.event_id

                    self._audit_service.record_event(
                        correlation_id=corr_id,
                        tenant_id=updated_task.tenant_id,
                        task_id=updated_task.task_id,
                        interaction_id=interaction_id,
                        event_type="interaction.responded",
                        actor=responder_principal,
                        outcome=AuditOutcome.SUCCESS,
                        details={
                            "interaction_type": interaction.interaction_type.value,
                            "standalone": is_standalone,
                            "selected_option_id": selected_option_id,
                            "decision": decision.value if decision else None,
                            "approval_id": (
                                str(updated_approval.approval_id)
                                if updated_approval is not None
                                else None
                            ),
                            "resume_event_id": (
                                str(resume_event_id) if resume_event_id is not None else None
                            ),
                            "memory_clarification_event_id": (
                                str(memory_clarification_event_id)
                                if memory_clarification_event_id is not None
                                else None
                            ),
                        },
                        conn=conn,
                    )
                    result = InteractionSubmissionResult(
                        task=updated_task,
                        interaction=updated_interaction,
                        approval=updated_approval,
                        resume_event_id=resume_event_id,
                        idempotent_replay=False,
                        memory_clarification_event_id=memory_clarification_event_id,
                    )

        if failure_exc is not None:
            if audit_after_commit is not None:
                ev_type, ev_outcome, ev_details, t_id, tk_id = audit_after_commit
                self._audit_service.record_event(
                    correlation_id=corr_id,
                    tenant_id=t_id,
                    task_id=tk_id,
                    interaction_id=interaction_id,
                    event_type=ev_type,
                    actor=responder_principal,
                    outcome=ev_outcome,
                    details=ev_details,
                )
            raise failure_exc

        assert result is not None
        return result

    def complete_task_turn(
        self,
        *,
        task_id: UUID,
        worker_id: str,
        claim_epoch: int,
        result_payload: Mapping[str, Any] | None = None,
        completed_turn_messages: Sequence[ConversationMessageInput] | None = None,
        correlation_id: UUID | None = None,
    ) -> TaskRecord:
        """Finalize an active claimed task as ``COMPLETED`` (or ``CANCELLED`` if requested)."""
        payload_dict = dict(result_payload or {})
        validate_json_value(payload_dict, allow_floats=True)
        corr_id = correlation_id or uuid4()

        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"SELECT {_TASK_COLUMNS} FROM orbi_app.tasks WHERE task_id = %s FOR UPDATE",
                (task_id,),
            ).fetchone()
            if row is None:
                raise TaskNotFoundError(f"Task {task_id} not found")
            task = _row_to_task(row)
            pg_now = self._pg_now(conn)
            self._require_active_claim(
                task,
                worker_id=worker_id,
                claim_epoch=claim_epoch,
                pg_now=pg_now,
                allowed_statuses=(TaskStatus.RUNNING,),
            )

            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'PROCESSED',
                    processed_at = now(),
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = now()
                WHERE task_id = %s
                  AND event_type = 'RESUME_TASK'
                  AND status IN ('PENDING', 'PROCESSING')
                """,
                (task_id,),
            )

            if task.cancellation_requested:
                updated_row = conn.execute(
                    f"""
                    UPDATE orbi_app.tasks
                    SET status = 'CANCELLED',
                        claimed_by_worker_id = NULL,
                        lease_expires_at = NULL,
                        active_interaction_id = NULL,
                        resume_token_id = NULL,
                        task_version = task_version + 1,
                        updated_at = now()
                    WHERE task_id = %s
                    RETURNING {_TASK_COLUMNS}
                    """,
                    (task_id,),
                ).fetchone()
                assert updated_row is not None
                updated = _row_to_task(updated_row)
                self._cancel_open_children(
                    conn,
                    task_id=task_id,
                    invalidation_reason="TASK_CANCELLED",
                    approval_terminal=ApprovalStatus.INVALIDATED,
                    interaction_terminal=InteractionStatus.CANCELLED,
                )
                self._insert_outbox_event(
                    conn,
                    tenant_id=updated.tenant_id,
                    task_id=task_id,
                    execution_id=updated.execution_id,
                    interaction_id=None,
                    event_type=OutboxEventType.TASK_CANCELLED,
                    payload={"task_version": updated.task_version},
                )
                self._audit_service.record_event(
                    correlation_id=corr_id,
                    tenant_id=updated.tenant_id,
                    task_id=task_id,
                    event_type="task.cancelled",
                    actor=worker_id,
                    outcome=AuditOutcome.SUCCESS,
                    details={"task_version": updated.task_version},
                    conn=conn,
                )
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "task.cancelled",
                    "Task finalized as CANCELLED",
                    module="MOD-03",
                    task_id=task_id,
                    trace_id=updated.trace_id,
                    correlation_id=corr_id,
                    metadata={
                        "worker_id": worker_id,
                        "claim_epoch": claim_epoch,
                        "task_version": updated.task_version,
                    },
                )
                return updated

            updated_row = conn.execute(
                f"""
                UPDATE orbi_app.tasks
                SET status = 'COMPLETED',
                    result_payload = %s,
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    active_interaction_id = NULL,
                    resume_token_id = NULL,
                    task_version = task_version + 1,
                    updated_at = now()
                WHERE task_id = %s
                RETURNING {_TASK_COLUMNS}
                """,
                (Jsonb(payload_dict), task_id),
            ).fetchone()
            assert updated_row is not None
            updated = _row_to_task(updated_row)
            if updated.conversation_id is not None and completed_turn_messages:
                raw_source_channel = (
                    updated.input_payload.get("source_channel")
                    or updated.input_payload.get("reply_channel")
                    or updated.input_payload.get("channel")
                )
                self._conversation_store.append_completed_turn(
                    conversation_id=updated.conversation_id,
                    tenant_id=updated.tenant_id,
                    owner_user_id=updated.owner_user_id,
                    task_id=task_id,
                    messages=completed_turn_messages,
                    source_channel=(
                        str(raw_source_channel) if raw_source_channel is not None else None
                    ),
                    conn=conn,
                )
                if self._emit_conversation_summary_events:
                    summary_stats = self._conversation_store.compute_unsummarized_stats(
                        conversation_id=updated.conversation_id,
                        tenant_id=updated.tenant_id,
                        owner_user_id=updated.owner_user_id,
                        keep_recent_turns=self._conversation_summary_keep_recent_turns,
                        conn=conn,
                    )
                    if summary_stats.target_through_msg_seq is not None and (
                        summary_stats.unsummarized_turns >= self._conversation_summary_trigger_turns
                        or summary_stats.unsummarized_tokens
                        >= self._conversation_summary_trigger_tokens
                    ):
                        self._insert_conversation_summary_outbox_once(
                            conn,
                            tenant_id=updated.tenant_id,
                            task_id=task_id,
                            execution_id=updated.execution_id,
                            payload={
                                "conversation_id": str(updated.conversation_id),
                                "tenant_id": str(updated.tenant_id),
                                "owner_user_id": str(updated.owner_user_id),
                                "target_through_msg_seq": summary_stats.target_through_msg_seq,
                                "target_through_turn_seq": summary_stats.target_through_turn_seq,
                                "base_summary_version": summary_stats.summary_version,
                            },
                        )
            self._insert_outbox_event(
                conn,
                tenant_id=updated.tenant_id,
                task_id=task_id,
                execution_id=updated.execution_id,
                interaction_id=None,
                event_type=OutboxEventType.TASK_COMPLETED,
                payload={"task_version": updated.task_version},
            )
            if self._emit_memory_extraction_events:
                self._insert_outbox_event(
                    conn,
                    tenant_id=updated.tenant_id,
                    task_id=task_id,
                    execution_id=updated.execution_id,
                    interaction_id=None,
                    event_type=OutboxEventType.MEMORY_EXTRACTION_REQUESTED,
                    payload={
                        "tenant_id": str(updated.tenant_id),
                        "owner_user_id": str(updated.owner_user_id),
                        "task_version": updated.task_version,
                    },
                )
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=updated.tenant_id,
                task_id=task_id,
                event_type="task.completed",
                actor=worker_id,
                outcome=AuditOutcome.SUCCESS,
                details={"task_version": updated.task_version},
                conn=conn,
            )
            log_event(
                _LOGGER,
                logging.INFO,
                "task.completed",
                "Task completed in MOD-03",
                module="MOD-03",
                task_id=task_id,
                trace_id=updated.trace_id,
                correlation_id=corr_id,
                metadata={
                    "worker_id": worker_id,
                    "claim_epoch": claim_epoch,
                    "task_version": updated.task_version,
                },
            )
            return updated

    def fail_task_turn(
        self,
        *,
        task_id: UUID,
        worker_id: str,
        claim_epoch: int,
        error_code: str,
        error_message: str,
        correlation_id: UUID | None = None,
    ) -> TaskRecord:
        """Transition a claimed active task to ``FAILED`` cleanly."""
        corr_id = correlation_id or uuid4()
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"SELECT {_TASK_COLUMNS} FROM orbi_app.tasks WHERE task_id = %s FOR UPDATE",
                (task_id,),
            ).fetchone()
            if row is None:
                raise TaskNotFoundError(f"Task {task_id} not found")
            task = _row_to_task(row)
            pg_now = self._pg_now(conn)
            self._require_active_claim(
                task,
                worker_id=worker_id,
                claim_epoch=claim_epoch,
                pg_now=pg_now,
                allowed_statuses=(TaskStatus.RUNNING, TaskStatus.SUSPENDING_FOR_USER),
            )
            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'PROCESSED',
                    processed_at = now(),
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = now()
                WHERE task_id = %s
                  AND event_type = 'RESUME_TASK'
                  AND status IN ('PENDING', 'PROCESSING')
                """,
                (task_id,),
            )
            updated_row = conn.execute(
                f"""
                UPDATE orbi_app.tasks
                SET status = 'FAILED',
                    error_code = %s,
                    error_message = %s,
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    active_interaction_id = NULL,
                    resume_token_id = NULL,
                    task_version = task_version + 1,
                    updated_at = now()
                WHERE task_id = %s
                RETURNING {_TASK_COLUMNS}
                """,
                (error_code, error_message, task_id),
            ).fetchone()
            assert updated_row is not None
            updated = _row_to_task(updated_row)
            self._insert_outbox_event(
                conn,
                tenant_id=updated.tenant_id,
                task_id=task_id,
                execution_id=updated.execution_id,
                interaction_id=None,
                event_type=OutboxEventType.TASK_FAILED,
                payload={"error_code": error_code},
            )
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=updated.tenant_id,
                task_id=task_id,
                event_type="task.failed",
                actor=worker_id,
                outcome=AuditOutcome.FAILURE,
                details={"error_code": error_code, "error_message": error_message},
                conn=conn,
            )
            log_event(
                _LOGGER,
                logging.ERROR,
                "task.failed",
                f"Task failed in MOD-03 ({error_code})",
                module="MOD-03",
                task_id=task_id,
                trace_id=updated.trace_id,
                correlation_id=corr_id,
                metadata={
                    "worker_id": worker_id,
                    "claim_epoch": claim_epoch,
                    "error_code": error_code,
                    "error_message": error_message,
                },
            )
            return updated

    def claim_next_delivery_event(
        self,
        *,
        consumer_name: str,
        worker_id: str,
        event_types: Sequence[OutboxEventType] | None = None,
        lease_ttl_seconds: float | None = None,
    ) -> OutboxEventRecord | None:
        """Claim an unprocessed lifecycle outbox notification event for a delivery consumer."""
        if not consumer_name or not consumer_name.strip():
            raise ValueError("consumer_name must be non-empty")
        ttl = self._lease_ttl_seconds if lease_ttl_seconds is None else float(lease_ttl_seconds)
        if ttl <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")

        allowed_types = (
            [et.value for et in event_types]
            if event_types is not None
            else [
                OutboxEventType.SUSPENDED_WAITING_FOR_USER.value,
                OutboxEventType.TASK_COMPLETED.value,
                OutboxEventType.TASK_FAILED.value,
                OutboxEventType.TASK_CANCELLED.value,
                OutboxEventType.TASK_EXPIRED.value,
            ]
        )
        if not allowed_types:
            return None

        with self._pools.app_connection() as conn:
            candidate = conn.execute(
                """
                SELECT event_id
                FROM orbi_app.task_lifecycle_outbox o
                WHERE o.event_type = ANY(%s)
                  AND (
                      o.status = 'PENDING'
                      OR (
                          o.status = 'PROCESSING'
                          AND o.lease_expires_at IS NOT NULL
                          AND o.lease_expires_at <= now()
                      )
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM orbi_app.task_lifecycle_processed_events p
                      WHERE p.consumer_name = %s AND p.event_id = o.event_id
                  )
                ORDER BY o.created_at ASC
                LIMIT 1
                FOR UPDATE OF o SKIP LOCKED
                """,
                (allowed_types, consumer_name),
            ).fetchone()
            if candidate is None:
                return None

            row = conn.execute(
                f"""
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'PROCESSING',
                    claimed_by_worker_id = %s,
                    lease_expires_at = now() + (%s::double precision * interval '1 second'),
                    attempts = attempts + 1,
                    updated_at = now()
                WHERE event_id = %s
                RETURNING {_OUTBOX_COLUMNS}
                """,
                (worker_id, ttl, candidate["event_id"]),
            ).fetchone()
            assert row is not None
            return _row_to_outbox(row)

    def ack_delivery_event(
        self,
        *,
        consumer_name: str,
        event_id: UUID,
        worker_id: str,
    ) -> bool:
        """Idempotently record consumer processing and mark the outbox event ``PROCESSED``."""
        with self._pools.app_connection() as conn:
            event_row = conn.execute(
                "SELECT task_id FROM orbi_app.task_lifecycle_outbox WHERE event_id = %s FOR UPDATE",
                (event_id,),
            ).fetchone()
            if event_row is None:
                return False

            inserted = conn.execute(
                """
                INSERT INTO orbi_app.task_lifecycle_processed_events (
                    consumer_name,
                    event_id,
                    task_id
                )
                VALUES (%s, %s, %s)
                ON CONFLICT (consumer_name, event_id) DO NOTHING
                RETURNING event_id
                """,
                (consumer_name, event_id, event_row["task_id"]),
            ).fetchone()

            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'PROCESSED',
                    processed_at = COALESCE(processed_at, now()),
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = now()
                WHERE event_id = %s
                  AND (claimed_by_worker_id = %s OR status = 'PROCESSING' OR status = 'PENDING')
                """,
                (event_id, worker_id),
            )
            return inserted is not None

    def has_processed_event(self, *, consumer_name: str, event_id: UUID) -> bool:
        """Check whether ``consumer_name`` already deduplicated ``event_id``."""
        with self._pools.app_connection() as conn:
            row = conn.execute(
                """
                SELECT 1
                FROM orbi_app.task_lifecycle_processed_events
                WHERE consumer_name = %s AND event_id = %s
                """,
                (consumer_name, event_id),
            ).fetchone()
            return row is not None

    def release_delivery_event_for_retry(
        self,
        *,
        event_id: UUID,
        worker_id: str,
        error_message: str,
    ) -> None:
        """Return a transiently failed ``PROCESSING`` outbox notification to ``PENDING``."""
        with self._pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'PENDING',
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    last_error = %s,
                    updated_at = now()
                WHERE event_id = %s
                  AND (claimed_by_worker_id = %s OR status = 'PROCESSING')
                """,
                (error_message, event_id, worker_id),
            )

    def reconcile_stale_state(self, *, correlation_id: UUID | None = None) -> ReconcileSummary:
        """Run EVAL-04 three-part reconciliation for TTL expiry and crashed leases."""
        started = time.monotonic()
        corr_id = correlation_id or uuid4()
        expired_tasks = 0
        expired_interactions = 0
        expired_approvals = 0
        requeued_outbox = 0
        released_leases = 0

        with self._pools.app_connection() as conn:
            # 1. Parent task TTL expiry cascade (EVAL-04 constraint #4).
            expiring_task_rows = conn.execute(
                """
                SELECT task_id
                FROM orbi_app.tasks
                WHERE expires_at IS NOT NULL
                  AND expires_at <= now()
                  AND status NOT IN (
                      'COMPLETED',
                      'FAILED',
                      'CANCELLED',
                      'CANCELLED_AFTER_EXTERNAL_COMMIT',
                      'EXPIRED'
                  )
                FOR UPDATE SKIP LOCKED
                """
            ).fetchall()
            for trow in expiring_task_rows:
                inter_c, app_c, expired_now = self._expire_task_cascade(
                    conn,
                    task_id=trow["task_id"],
                    invalidation_reason="PARENT_TASK_EXPIRED",
                )
                if expired_now:
                    expired_tasks += 1
                expired_interactions += inter_c
                expired_approvals += app_c

            # 2a. Active task-bound expired interactions -> cascade parent WAITING_FOR_USER task to EXPIRED.
            # Lock order: tasks (FOR UPDATE SKIP LOCKED) -> interaction_requests -> approval_requests.
            active_expiring_inter_rows = conn.execute(
                """
                SELECT t.task_id, t.tenant_id, i.interaction_id
                FROM orbi_app.tasks AS t
                JOIN orbi_app.interaction_requests AS i
                  ON i.interaction_id = t.active_interaction_id
                WHERE t.status = 'WAITING_FOR_USER'
                  AND i.status = 'PENDING'
                  AND i.expires_at IS NOT NULL
                  AND i.expires_at <= now()
                  AND COALESCE((i.prompt_payload->>'standalone')::boolean, FALSE) = FALSE
                FOR UPDATE OF t SKIP LOCKED
                """
            ).fetchall()
            for arow in active_expiring_inter_rows:
                locked_inter = conn.execute(
                    """
                    SELECT status, expires_at
                    FROM orbi_app.interaction_requests
                    WHERE interaction_id = %s
                    FOR UPDATE
                    """,
                    (arow["interaction_id"],),
                ).fetchone()
                if (
                    locked_inter is None
                    or locked_inter["status"] != InteractionStatus.PENDING.value
                    or locked_inter["expires_at"] is None
                ):
                    continue
                inter_c, app_c, expired_now = self._expire_task_cascade(
                    conn,
                    task_id=arow["task_id"],
                    invalidation_reason="INTERACTION_TTL_EXPIRED",
                    outbox_reason="INTERACTION_EXPIRED",
                    expired_interaction_id=arow["interaction_id"],
                )
                if expired_now:
                    expired_tasks += 1
                    self._audit_service.record_event(
                        correlation_id=corr_id,
                        tenant_id=arow["tenant_id"],
                        task_id=arow["task_id"],
                        interaction_id=arow["interaction_id"],
                        event_type="task.expired",
                        actor="system:reconciler",
                        outcome=AuditOutcome.INFO,
                        details={
                            "reason": "INTERACTION_EXPIRED",
                            "expired_interaction_id": str(arow["interaction_id"]),
                        },
                        conn=conn,
                    )
                expired_interactions += inter_c
                expired_approvals += app_c

            # 2b. Standalone / non-active expired approvals and interactions (SKIP LOCKED for concurrency).
            app_rows = conn.execute(
                """
                WITH due_approvals AS (
                    SELECT approval_id
                    FROM orbi_app.approval_requests
                    WHERE status IN ('PENDING', 'APPROVED')
                      AND expires_at <= now()
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE orbi_app.approval_requests AS a
                SET status = 'EXPIRED',
                    invalidation_reason = COALESCE(a.invalidation_reason, 'APPROVAL_TTL_EXPIRED'),
                    updated_at = now()
                FROM due_approvals
                WHERE a.approval_id = due_approvals.approval_id
                RETURNING a.approval_id, a.interaction_id
                """
            ).fetchall()
            expired_approvals += len(app_rows)

            inter_rows = conn.execute(
                """
                WITH due_interactions AS (
                    SELECT interaction_id
                    FROM orbi_app.interaction_requests
                    WHERE status = 'PENDING'
                      AND expires_at IS NOT NULL
                      AND expires_at <= now()
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE orbi_app.interaction_requests AS i
                SET status = 'EXPIRED',
                    interaction_version = i.interaction_version + 1,
                    updated_at = now()
                FROM due_interactions
                WHERE i.interaction_id = due_interactions.interaction_id
                RETURNING i.interaction_id
                """
            ).fetchall()
            expired_interactions += len(inter_rows)

            # 3. Stale outbox leases & stale cancelled/abandoned worker task leases.
            outbox_requeue_rows = conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'PENDING',
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = now()
                WHERE status = 'PROCESSING'
                  AND lease_expires_at IS NOT NULL
                  AND lease_expires_at <= now()
                RETURNING event_id
                """
            ).fetchall()
            requeued_outbox += len(outbox_requeue_rows)

            stale_cancelled_rows = conn.execute(
                """
                UPDATE orbi_app.tasks
                SET status = 'CANCELLED',
                    claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    active_interaction_id = NULL,
                    resume_token_id = NULL,
                    task_version = task_version + 1,
                    updated_at = now()
                WHERE status IN ('RUNNING', 'SUSPENDING_FOR_USER')
                  AND cancellation_requested = TRUE
                  AND lease_expires_at IS NOT NULL
                  AND lease_expires_at <= now()
                RETURNING task_id, tenant_id, execution_id, task_version
                """
            ).fetchall()
            for crow in stale_cancelled_rows:
                released_leases += 1
                self._cancel_open_children(
                    conn,
                    task_id=crow["task_id"],
                    invalidation_reason="TASK_CANCELLED",
                    approval_terminal=ApprovalStatus.INVALIDATED,
                    interaction_terminal=InteractionStatus.CANCELLED,
                )
                self._insert_outbox_event(
                    conn,
                    tenant_id=crow["tenant_id"],
                    task_id=crow["task_id"],
                    execution_id=crow["execution_id"],
                    interaction_id=None,
                    event_type=OutboxEventType.TASK_CANCELLED,
                    payload={"task_version": int(crow["task_version"]), "recovered": True},
                )

            stale_running_rows = conn.execute(
                """
                UPDATE orbi_app.tasks
                SET claimed_by_worker_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = now()
                WHERE status IN ('RUNNING', 'SUSPENDING_FOR_USER')
                  AND cancellation_requested = FALSE
                  AND claimed_by_worker_id IS NOT NULL
                  AND lease_expires_at IS NOT NULL
                  AND lease_expires_at <= now()
                RETURNING task_id
                """
            ).fetchall()
            released_leases += len(stale_running_rows)

            if (
                expired_tasks
                or expired_interactions
                or expired_approvals
                or requeued_outbox
                or released_leases
            ):
                self._audit_service.record_event(
                    correlation_id=corr_id,
                    event_type="task.reconcile_summary",
                    actor="system:reconciler",
                    outcome=AuditOutcome.INFO,
                    details={
                        "expired_tasks": expired_tasks,
                        "expired_interactions": expired_interactions,
                        "expired_approvals": expired_approvals,
                        "requeued_outbox_events": requeued_outbox,
                        "released_stale_task_leases": released_leases,
                    },
                    conn=conn,
                )
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "task.reconciled",
                    "Reconciled stale task/outbox leases or expired deadlines",
                    module="MOD-03",
                    correlation_id=corr_id,
                    duration_ms=(time.monotonic() - started) * 1000.0,
                    metadata={
                        "expired_tasks": expired_tasks,
                        "expired_interactions": expired_interactions,
                        "expired_approvals": expired_approvals,
                        "requeued_outbox_events": requeued_outbox,
                        "released_stale_task_leases": released_leases,
                    },
                )

        return ReconcileSummary(
            expired_tasks=expired_tasks,
            expired_interactions=expired_interactions,
            expired_approvals=expired_approvals,
            requeued_outbox_events=requeued_outbox,
            released_stale_task_leases=released_leases,
        )

    def _pg_now(self, conn: psycopg.Connection[dict[str, Any]]) -> datetime:
        row = conn.execute("SELECT now() AS ts").fetchone()
        assert row is not None
        ts = row["ts"]
        if isinstance(ts, datetime):
            return ts.astimezone(timezone.utc) if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
        return datetime.now(timezone.utc)

    def _require_active_claim(
        self,
        task: TaskRecord,
        *,
        worker_id: str,
        claim_epoch: int,
        pg_now: datetime,
        allowed_statuses: tuple[TaskStatus, ...],
    ) -> None:
        lease_valid = (
            task.lease_expires_at is not None
            and task.lease_expires_at.astimezone(timezone.utc) > pg_now
        )
        if (
            task.status not in allowed_statuses
            or task.claimed_by_worker_id != worker_id
            or task.claim_epoch != claim_epoch
            or not lease_valid
        ):
            raise StaleWorkerClaimError(
                f"Worker {worker_id!r} (epoch={claim_epoch}) lacks valid lease on task "
                f"{task.task_id}: status={task.status.value}, holder={task.claimed_by_worker_id!r}, "
                f"epoch={task.claim_epoch}, lease_valid={lease_valid}"
            )

    def _resolve_canonical_arguments_hash(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        approval_spec: ApprovalSpec,
    ) -> str:
        if approval_spec.canonical_arguments_hash is not None:
            return approval_spec.canonical_arguments_hash
        if approval_spec.arguments is None:
            raise ValueError(
                "ApprovalSpec must supply either arguments or canonical_arguments_hash"
            )
        tool_row = conn.execute(
            """
            SELECT semantic_argument_fields, volatile_argument_fields
            FROM orbi_app.tool_definitions
            WHERE tool_id = %s AND tool_version = %s
            """,
            (approval_spec.tool_id, approval_spec.tool_version),
        ).fetchone()
        semantic_fields = tuple(tool_row["semantic_argument_fields"]) if tool_row else ()
        volatile_fields = tuple(tool_row["volatile_argument_fields"]) if tool_row else ()
        return compute_canonical_arguments_hash(
            approval_spec.arguments,
            semantic_fields=semantic_fields,
            volatile_fields=volatile_fields,
        )

    def _hydrate_resume_claim(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        task: TaskRecord,
        worker_id: str,
        outbox_event_id: UUID,
        interaction_id: UUID,
        is_recovery: bool,
    ) -> ClaimedTaskWork:
        inter_row = conn.execute(
            f"""
            SELECT {_INTERACTION_COLUMNS}
            FROM orbi_app.interaction_requests
            WHERE interaction_id = %s
            """,
            (interaction_id,),
        ).fetchone()
        app_row = conn.execute(
            f"""
            SELECT approval_id, status
            FROM orbi_app.approval_requests
            WHERE interaction_id = %s
            """,
            (interaction_id,),
        ).fetchone()
        approved_approval_id = (
            app_row["approval_id"]
            if app_row is not None
            and app_row["status"]
            in (ApprovalStatus.APPROVED.value, ApprovalStatus.CONSUMED.value)
            else None
        )
        assert task.lease_expires_at is not None
        return ClaimedTaskWork(
            task=task,
            claim_epoch=task.claim_epoch,
            worker_id=worker_id,
            lease_expires_at=task.lease_expires_at,
            is_resume=True,
            is_recovery=is_recovery,
            outbox_event_id=outbox_event_id,
            interaction_id=interaction_id,
            resume_token_id=inter_row["resume_token_id"] if inter_row else task.resume_token_id,
            approved_approval_id=approved_approval_id,
            interaction_response=(
                dict(inter_row["response_payload"])
                if inter_row is not None and inter_row["response_payload"] is not None
                else None
            ),
        )

    def _audit_claim(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        correlation_id: UUID,
        claimed: ClaimedTaskWork,
    ) -> None:
        self._audit_service.record_event(
            correlation_id=correlation_id,
            tenant_id=claimed.task.tenant_id,
            task_id=claimed.task.task_id,
            interaction_id=claimed.interaction_id,
            event_type="task.claimed",
            actor=claimed.worker_id,
            outcome=AuditOutcome.SUCCESS,
            details={
                "claim_epoch": claimed.claim_epoch,
                "is_resume": claimed.is_resume,
                "is_recovery": claimed.is_recovery,
                "task_version": claimed.task.task_version,
            },
            conn=conn,
        )

    def _insert_outbox_event(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        task_id: UUID,
        execution_id: UUID,
        interaction_id: UUID | None,
        event_type: OutboxEventType,
        payload: Mapping[str, Any],
    ) -> OutboxEventRecord:
        row = conn.execute(
            f"""
            INSERT INTO orbi_app.task_lifecycle_outbox (
                event_id,
                tenant_id,
                task_id,
                execution_id,
                interaction_id,
                event_type,
                payload,
                status
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, 'PENDING')
            RETURNING {_OUTBOX_COLUMNS}
            """,
            (
                uuid4(),
                tenant_id,
                task_id,
                execution_id,
                interaction_id,
                event_type.value,
                Jsonb(dict(payload)),
            ),
        ).fetchone()
        assert row is not None
        return _row_to_outbox(row)

    def _insert_conversation_summary_outbox_once(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        task_id: UUID,
        execution_id: UUID,
        payload: Mapping[str, Any],
    ) -> OutboxEventRecord:
        row = conn.execute(
            f"""
            INSERT INTO orbi_app.task_lifecycle_outbox (
                event_id,
                tenant_id,
                task_id,
                execution_id,
                interaction_id,
                event_type,
                payload,
                status
            )
            VALUES (%s, %s, %s, %s, NULL, 'CONVERSATION_SUMMARY_REQUESTED', %s, 'PENDING')
            ON CONFLICT (task_id, execution_id)
            WHERE event_type = 'CONVERSATION_SUMMARY_REQUESTED'
            DO NOTHING
            RETURNING {_OUTBOX_COLUMNS}
            """,
            (uuid4(), tenant_id, task_id, execution_id, Jsonb(dict(payload))),
        ).fetchone()
        if row is None:
            row = conn.execute(
                f"""
                SELECT {_OUTBOX_COLUMNS}
                FROM orbi_app.task_lifecycle_outbox
                WHERE task_id = %s
                  AND execution_id = %s
                  AND event_type = 'CONVERSATION_SUMMARY_REQUESTED'
                """,
                (task_id, execution_id),
            ).fetchone()
        assert row is not None
        return _row_to_outbox(row)

    def _insert_resume_outbox_once(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        task_id: UUID,
        execution_id: UUID,
        interaction_id: UUID,
        payload: Mapping[str, Any],
    ) -> OutboxEventRecord:
        row = conn.execute(
            f"""
            INSERT INTO orbi_app.task_lifecycle_outbox (
                event_id,
                tenant_id,
                task_id,
                execution_id,
                interaction_id,
                event_type,
                payload,
                status
            )
            VALUES (%s, %s, %s, %s, %s, 'RESUME_TASK', %s, 'PENDING')
            ON CONFLICT (task_id, execution_id, interaction_id)
            WHERE event_type = 'RESUME_TASK' AND interaction_id IS NOT NULL
            DO NOTHING
            RETURNING {_OUTBOX_COLUMNS}
            """,
            (uuid4(), tenant_id, task_id, execution_id, interaction_id, Jsonb(dict(payload))),
        ).fetchone()
        if row is None:
            row = conn.execute(
                f"""
                SELECT {_OUTBOX_COLUMNS}
                FROM orbi_app.task_lifecycle_outbox
                WHERE task_id = %s
                  AND execution_id = %s
                  AND interaction_id = %s
                  AND event_type = 'RESUME_TASK'
                """,
                (task_id, execution_id, interaction_id),
            ).fetchone()
        assert row is not None
        return _row_to_outbox(row)

    def _insert_memory_clarification_outbox_once(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        task_id: UUID,
        execution_id: UUID,
        interaction_id: UUID,
        payload: Mapping[str, Any],
    ) -> OutboxEventRecord:
        row = conn.execute(
            f"""
            INSERT INTO orbi_app.task_lifecycle_outbox (
                event_id,
                tenant_id,
                task_id,
                execution_id,
                interaction_id,
                event_type,
                payload,
                status
            )
            VALUES (%s, %s, %s, %s, %s, 'MEMORY_CLARIFICATION_DECIDED', %s, 'PENDING')
            ON CONFLICT (task_id, execution_id, interaction_id)
            WHERE event_type = 'MEMORY_CLARIFICATION_DECIDED' AND interaction_id IS NOT NULL
            DO NOTHING
            RETURNING {_OUTBOX_COLUMNS}
            """,
            (uuid4(), tenant_id, task_id, execution_id, interaction_id, Jsonb(dict(payload))),
        ).fetchone()
        if row is None:
            row = conn.execute(
                f"""
                SELECT {_OUTBOX_COLUMNS}
                FROM orbi_app.task_lifecycle_outbox
                WHERE task_id = %s
                  AND execution_id = %s
                  AND interaction_id = %s
                  AND event_type = 'MEMORY_CLARIFICATION_DECIDED'
                """,
                (task_id, execution_id, interaction_id),
            ).fetchone()
        assert row is not None
        return _row_to_outbox(row)

    def _insert_deliver_interaction_outbox_once(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        task_id: UUID,
        execution_id: UUID,
        interaction_id: UUID,
        payload: Mapping[str, Any],
    ) -> OutboxEventRecord:
        row = conn.execute(
            f"""
            INSERT INTO orbi_app.task_lifecycle_outbox (
                event_id,
                tenant_id,
                task_id,
                execution_id,
                interaction_id,
                event_type,
                payload,
                status
            )
            VALUES (%s, %s, %s, %s, %s, 'DELIVER_INTERACTION_PROMPT', %s, 'PENDING')
            ON CONFLICT (task_id, execution_id, interaction_id)
            WHERE event_type = 'DELIVER_INTERACTION_PROMPT' AND interaction_id IS NOT NULL
            DO NOTHING
            RETURNING {_OUTBOX_COLUMNS}
            """,
            (uuid4(), tenant_id, task_id, execution_id, interaction_id, Jsonb(dict(payload))),
        ).fetchone()
        if row is None:
            row = conn.execute(
                f"""
                SELECT {_OUTBOX_COLUMNS}
                FROM orbi_app.task_lifecycle_outbox
                WHERE task_id = %s
                  AND execution_id = %s
                  AND interaction_id = %s
                  AND event_type = 'DELIVER_INTERACTION_PROMPT'
                """,
                (task_id, execution_id, interaction_id),
            ).fetchone()
        assert row is not None
        return _row_to_outbox(row)

    def _cancel_open_children(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        task_id: UUID,
        invalidation_reason: str,
        approval_terminal: ApprovalStatus,
        interaction_terminal: InteractionStatus,
    ) -> tuple[int, int]:
        inter_rows = conn.execute(
            """
            UPDATE orbi_app.interaction_requests
            SET status = %s,
                interaction_version = interaction_version + 1,
                updated_at = now()
            WHERE task_id = %s
              AND status = 'PENDING'
            RETURNING interaction_id
            """,
            (interaction_terminal.value, task_id),
        ).fetchall()
        app_rows = conn.execute(
            """
            UPDATE orbi_app.approval_requests
            SET status = %s,
                invalidation_reason = %s,
                updated_at = now()
            WHERE task_id = %s
              AND status IN ('PENDING', 'APPROVED')
            RETURNING approval_id
            """,
            (approval_terminal.value, invalidation_reason, task_id),
        ).fetchall()
        conn.execute(
            """
            UPDATE orbi_app.task_lifecycle_outbox
            SET status = 'SUPERSEDED',
                claimed_by_worker_id = NULL,
                lease_expires_at = NULL,
                updated_at = now()
            WHERE task_id = %s
              AND event_type IN (
                  'RESUME_TASK',
                  'SUSPENDED_WAITING_FOR_USER',
                  'DELIVER_INTERACTION_PROMPT'
              )
              AND status IN ('PENDING', 'PROCESSING')
            """,
            (task_id,),
        )
        return len(inter_rows), len(app_rows)

    def _expire_task_cascade(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        task_id: UUID,
        invalidation_reason: str = "PARENT_TASK_EXPIRED",
        outbox_reason: str | None = None,
        expired_interaction_id: UUID | None = None,
    ) -> tuple[int, int, bool]:
        row = conn.execute(
            """
            UPDATE orbi_app.tasks
            SET status = 'EXPIRED',
                claimed_by_worker_id = NULL,
                lease_expires_at = NULL,
                active_interaction_id = NULL,
                resume_token_id = NULL,
                task_version = task_version + 1,
                updated_at = now()
            WHERE task_id = %s
              AND status NOT IN (
                  'COMPLETED',
                  'FAILED',
                  'CANCELLED',
                  'CANCELLED_AFTER_EXTERNAL_COMMIT',
                  'EXPIRED'
              )
            RETURNING tenant_id, execution_id, task_version
            """,
            (task_id,),
        ).fetchone()
        if row is None:
            return 0, 0, False
        inter_c, app_c = self._cancel_open_children(
            conn,
            task_id=task_id,
            invalidation_reason=invalidation_reason,
            approval_terminal=ApprovalStatus.EXPIRED,
            interaction_terminal=InteractionStatus.EXPIRED,
        )
        outbox_payload: dict[str, Any] = {"task_version": int(row["task_version"])}
        if outbox_reason is not None:
            outbox_payload["reason"] = outbox_reason
        if expired_interaction_id is not None:
            outbox_payload["expired_interaction_id"] = str(expired_interaction_id)
        self._insert_outbox_event(
            conn,
            tenant_id=row["tenant_id"],
            task_id=task_id,
            execution_id=row["execution_id"],
            interaction_id=expired_interaction_id,
            event_type=OutboxEventType.TASK_EXPIRED,
            payload=outbox_payload,
        )
        return inter_c, app_c, True

    # ------------------------------------------------------------------
    # Verification Loop V1.1: Append-only verification evidence store
    # ------------------------------------------------------------------

    _VERIFICATION_RECORD_COLUMNS = """
        verification_id,
        tenant_id,
        task_id,
        execution_id,
        scope,
        action_receipt_id,
        probe_receipt_id,
        tool_id,
        verification_method,
        status,
        expected_summary,
        observed_summary,
        mismatch_reason,
        recoverable,
        created_at
    """

    @staticmethod
    def _row_to_verification_record(row: Mapping[str, Any]) -> VerificationRecord:
        return VerificationRecord(
            verification_id=row["verification_id"],
            tenant_id=row["tenant_id"],
            task_id=row["task_id"],
            execution_id=row["execution_id"],
            scope=VerificationScope(row["scope"]),
            action_receipt_id=row["action_receipt_id"],
            probe_receipt_id=row["probe_receipt_id"],
            tool_id=row["tool_id"],
            verification_method=VerificationMethod(row["verification_method"]),
            status=VerificationStatus(row["status"]),
            expected_summary=dict(row["expected_summary"] or {}),
            observed_summary=dict(row["observed_summary"] or {}),
            mismatch_reason=row["mismatch_reason"],
            recoverable=bool(row["recoverable"]),
            created_at=row["created_at"],
        )

    def record_verification_evidence(
        self,
        *,
        tenant_id: UUID,
        task_id: UUID,
        execution_id: UUID,
        scope: VerificationScope | str,
        verification_method: VerificationMethod | str,
        status: VerificationStatus | str,
        action_receipt_id: UUID | None = None,
        probe_receipt_id: UUID | None = None,
        tool_id: str | None = None,
        expected_summary: Mapping[str, Any] | None = None,
        observed_summary: Mapping[str, Any] | None = None,
        mismatch_reason: str | None = None,
        recoverable: bool = False,
        actor: str = "system:verifier",
        correlation_id: UUID | None = None,
    ) -> VerificationRecord:
        """Persist bounded, sanitized append-only verification evidence linked to task/receipts."""
        norm_scope = VerificationScope(scope)
        norm_method = VerificationMethod(verification_method)
        norm_status = VerificationStatus(status)
        cleaned_tool_id = tool_id.strip() if isinstance(tool_id, str) and tool_id.strip() else None

        if norm_scope == VerificationScope.STEP:
            if action_receipt_id is None:
                raise ValueError("STEP verification evidence requires action_receipt_id")
            if cleaned_tool_id is None:
                raise ValueError("STEP verification evidence requires a non-empty tool_id")
        if (
            action_receipt_id is not None
            and probe_receipt_id is not None
            and action_receipt_id == probe_receipt_id
        ):
            raise ValueError("probe_receipt_id must differ from action_receipt_id")

        sanitized_expected = sanitize_verification_summary(expected_summary)
        sanitized_observed = sanitize_verification_summary(observed_summary)
        sanitized_reason = sanitize_verification_mismatch_reason(mismatch_reason)
        verification_id = uuid4()
        corr_id = correlation_id or uuid4()

        with self._pools.app_connection() as conn:
            task_row = conn.execute(
                """
                SELECT task_id, tenant_id
                FROM orbi_app.tasks
                WHERE task_id = %s
                """,
                (task_id,),
            ).fetchone()
            if task_row is None:
                raise TaskNotFoundError(f"Unknown task_id: {task_id}")
            if task_row["tenant_id"] != tenant_id:
                raise ValueError(
                    f"Task {task_id} does not belong to tenant {tenant_id}"
                )

            if action_receipt_id is not None:
                action_row = conn.execute(
                    """
                    SELECT receipt_id, tenant_id, task_id, receipt_kind
                    FROM orbi_app.step_execution_receipts
                    WHERE receipt_id = %s
                    """,
                    (action_receipt_id,),
                ).fetchone()
                if action_row is None:
                    raise ValueError(f"Unknown action_receipt_id: {action_receipt_id}")
                if action_row["tenant_id"] != tenant_id or action_row["task_id"] != task_id:
                    raise ValueError(
                        "action_receipt_id does not belong to the specified tenant_id and task_id"
                    )
                if action_row["receipt_kind"] != "ACTION":
                    raise ValueError(
                        f"action_receipt_id {action_receipt_id} must reference an ACTION receipt"
                    )

            if probe_receipt_id is not None:
                probe_row = conn.execute(
                    """
                    SELECT receipt_id, tenant_id, task_id, receipt_kind, parent_action_receipt_id
                    FROM orbi_app.step_execution_receipts
                    WHERE receipt_id = %s
                    """,
                    (probe_receipt_id,),
                ).fetchone()
                if probe_row is None:
                    raise ValueError(f"Unknown probe_receipt_id: {probe_receipt_id}")
                if probe_row["tenant_id"] != tenant_id or probe_row["task_id"] != task_id:
                    raise ValueError(
                        "probe_receipt_id does not belong to the specified tenant_id and task_id"
                    )
                if probe_row["receipt_kind"] != "VERIFICATION_PROBE":
                    raise ValueError(
                        f"probe_receipt_id {probe_receipt_id} must reference a VERIFICATION_PROBE receipt"
                    )
                if (
                    action_receipt_id is not None
                    and probe_row["parent_action_receipt_id"] != action_receipt_id
                ):
                    raise ValueError(
                        "probe_receipt_id parent_action_receipt_id does not match action_receipt_id"
                    )

            inserted = conn.execute(
                f"""
                INSERT INTO orbi_app.verification_records (
                    verification_id,
                    tenant_id,
                    task_id,
                    execution_id,
                    scope,
                    action_receipt_id,
                    probe_receipt_id,
                    tool_id,
                    verification_method,
                    status,
                    expected_summary,
                    observed_summary,
                    mismatch_reason,
                    recoverable
                )
                VALUES (
                    %(verification_id)s,
                    %(tenant_id)s,
                    %(task_id)s,
                    %(execution_id)s,
                    %(scope)s,
                    %(action_receipt_id)s,
                    %(probe_receipt_id)s,
                    %(tool_id)s,
                    %(verification_method)s,
                    %(status)s,
                    %(expected_summary)s,
                    %(observed_summary)s,
                    %(mismatch_reason)s,
                    %(recoverable)s
                )
                RETURNING {self._VERIFICATION_RECORD_COLUMNS}
                """,
                {
                    "verification_id": verification_id,
                    "tenant_id": tenant_id,
                    "task_id": task_id,
                    "execution_id": execution_id,
                    "scope": norm_scope.value,
                    "action_receipt_id": action_receipt_id,
                    "probe_receipt_id": probe_receipt_id,
                    "tool_id": cleaned_tool_id,
                    "verification_method": norm_method.value,
                    "status": norm_status.value,
                    "expected_summary": Jsonb(sanitized_expected),
                    "observed_summary": Jsonb(sanitized_observed),
                    "mismatch_reason": sanitized_reason,
                    "recoverable": bool(recoverable),
                },
            ).fetchone()
            assert inserted is not None

            audit_event_map = {
                VerificationStatus.VERIFIED: VerificationAuditEventType.VERIFICATION_PASSED,
                VerificationStatus.FAILED: VerificationAuditEventType.VERIFICATION_FAILED,
                VerificationStatus.UNVERIFIED: VerificationAuditEventType.VERIFICATION_UNVERIFIED,
            }
            audit_event_type = audit_event_map.get(norm_status)
            if audit_event_type is not None:
                self._audit_service.record_verification_event(
                    event_type=audit_event_type,
                    correlation_id=corr_id,
                    tenant_id=tenant_id,
                    task_id=task_id,
                    actor=actor,
                    execution_id=execution_id,
                    verification_id=verification_id,
                    action_receipt_id=action_receipt_id,
                    probe_receipt_id=probe_receipt_id,
                    scope=norm_scope.value,
                    tool_id=cleaned_tool_id,
                    verification_method=norm_method.value,
                    status=norm_status.value,
                    recoverable=bool(recoverable),
                    mismatch_reason=sanitized_reason,
                    conn=conn,
                )

        return self._row_to_verification_record(inserted)

    def get_verification_record(
        self,
        verification_id: UUID,
        *,
        tenant_id: UUID | None = None,
    ) -> VerificationRecord | None:
        """Fetch a single verification evidence record by primary key (optionally tenant-scoped)."""
        with self._pools.app_connection() as conn:
            if tenant_id is not None:
                row = conn.execute(
                    f"""
                    SELECT {self._VERIFICATION_RECORD_COLUMNS}
                    FROM orbi_app.verification_records
                    WHERE verification_id = %s AND tenant_id = %s
                    """,
                    (verification_id, tenant_id),
                ).fetchone()
            else:
                row = conn.execute(
                    f"""
                    SELECT {self._VERIFICATION_RECORD_COLUMNS}
                    FROM orbi_app.verification_records
                    WHERE verification_id = %s
                    """,
                    (verification_id,),
                ).fetchone()
        return self._row_to_verification_record(row) if row is not None else None

    def list_verification_records_for_task(
        self,
        task_id: UUID,
        *,
        tenant_id: UUID | None = None,
        scope: VerificationScope | str | None = None,
    ) -> list[VerificationRecord]:
        """List append-only verification evidence records for a task in chronological order."""
        clauses = ["task_id = %(task_id)s"]
        params: dict[str, Any] = {"task_id": task_id}
        if tenant_id is not None:
            clauses.append("tenant_id = %(tenant_id)s")
            params["tenant_id"] = tenant_id
        if scope is not None:
            clauses.append("scope = %(scope)s")
            params["scope"] = VerificationScope(scope).value
        where_sql = " AND ".join(clauses)
        with self._pools.app_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {self._VERIFICATION_RECORD_COLUMNS}
                FROM orbi_app.verification_records
                WHERE {where_sql}
                ORDER BY created_at ASC, verification_id ASC
                """,
                params,
            ).fetchall()
        return [self._row_to_verification_record(row) for row in rows]

    def list_verification_records_for_receipt(
        self,
        action_receipt_id: UUID,
        *,
        tenant_id: UUID | None = None,
    ) -> list[VerificationRecord]:
        """List verification evidence records linked to a specific action receipt."""
        clauses = ["action_receipt_id = %(action_receipt_id)s"]
        params: dict[str, Any] = {"action_receipt_id": action_receipt_id}
        if tenant_id is not None:
            clauses.append("tenant_id = %(tenant_id)s")
            params["tenant_id"] = tenant_id
        where_sql = " AND ".join(clauses)
        with self._pools.app_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {self._VERIFICATION_RECORD_COLUMNS}
                FROM orbi_app.verification_records
                WHERE {where_sql}
                ORDER BY created_at ASC, verification_id ASC
                """,
                params,
            ).fetchall()
        return [self._row_to_verification_record(row) for row in rows]

    def summarize_task_verification(
        self,
        task_id: UUID,
        *,
        tenant_id: UUID | None = None,
    ) -> VerificationSummary:
        """Compute the authoritative Option-A ``VerificationSummary`` from persisted records."""
        records = self.list_verification_records_for_task(task_id, tenant_id=tenant_id)
        if not records:
            return VerificationSummary(
                status=VerificationStatus.NOT_REQUIRED,
                checked_steps=0,
                verified_steps=0,
                unverified_steps=0,
                failed_steps=0,
                evidence_ids=(),
                disclosure_note=None,
            )

        # Latest verdict per action_receipt_id governs STEP-level summary counts.
        latest_by_receipt: dict[UUID, VerificationRecord] = {}
        goal_records: list[VerificationRecord] = []
        for rec in records:
            if rec.scope == VerificationScope.STEP and rec.action_receipt_id is not None:
                latest_by_receipt[rec.action_receipt_id] = rec
            else:
                goal_records.append(rec)

        receipt_ids = list(latest_by_receipt.keys())
        receipt_meta: dict[UUID, dict[str, Any]] = {}
        if receipt_ids:
            with self._pools.app_connection() as conn:
                meta_rows = conn.execute(
                    """
                    SELECT
                        r.receipt_id,
                        r.tool_id,
                        r.tool_version,
                        r.target_resource,
                        r.canonical_arguments_hash,
                        td.verification_spec->>'policy' AS verification_policy
                    FROM orbi_app.step_execution_receipts r
                    LEFT JOIN orbi_app.tool_definitions td
                      ON td.tool_id = r.tool_id AND td.tool_version = r.tool_version
                    WHERE r.receipt_id = ANY(%s)
                    """,
                    (receipt_ids,),
                ).fetchall()
            for row in meta_rows:
                receipt_meta[row["receipt_id"]] = dict(row)

        def _operation_key_for(rec: VerificationRecord) -> tuple[str, str, str, str] | None:
            if rec.action_receipt_id is None:
                return None
            meta = receipt_meta.get(rec.action_receipt_id)
            if meta is None or not meta.get("canonical_arguments_hash"):
                return None
            return (
                str(meta["tool_id"]),
                str(meta["tool_version"]),
                str(meta["target_resource"]),
                str(meta["canonical_arguments_hash"]),
            )

        def _policy_for(rec: VerificationRecord) -> str | None:
            if rec.action_receipt_id is None:
                return None
            meta = receipt_meta.get(rec.action_receipt_id)
            if meta is None:
                return None
            raw_policy = meta.get("verification_policy")
            return str(raw_policy) if raw_policy is not None else None

        raw_step_verdicts = list(latest_by_receipt.values())
        # A recoverable STEP failure is superseded ONLY if a LATER VERIFIED step matches the exact
        # persisted semantic operation identity: (tool_id, tool_version, target_resource, canonical_arguments_hash).
        step_verdicts: list[VerificationRecord] = []
        for idx, rec in enumerate(raw_step_verdicts):
            rec_op_key = _operation_key_for(rec)
            if (
                rec.status == VerificationStatus.FAILED
                and rec.recoverable
                and rec_op_key is not None
                and any(
                    _operation_key_for(later) == rec_op_key
                    and later.status == VerificationStatus.VERIFIED
                    for later in raw_step_verdicts[idx + 1 :]
                )
            ):
                continue
            step_verdicts.append(rec)

        verified_steps = sum(1 for r in step_verdicts if r.status == VerificationStatus.VERIFIED)
        unverified_steps = sum(
            1 for r in step_verdicts if r.status == VerificationStatus.UNVERIFIED
        )
        failed_steps = sum(1 for r in step_verdicts if r.status == VerificationStatus.FAILED)

        has_unresolved_required = any(
            _policy_for(r) == "REQUIRED" and r.status != VerificationStatus.VERIFIED
            for r in step_verdicts
        )
        has_unresolved_non_best_effort_failure = any(
            r.status == VerificationStatus.FAILED and _policy_for(r) != "BEST_EFFORT"
            for r in step_verdicts
        )
        has_unresolved_best_effort = any(
            _policy_for(r) == "BEST_EFFORT" and r.status != VerificationStatus.VERIFIED
            for r in step_verdicts
        )
        latest_goal = goal_records[-1] if goal_records else None

        if (
            has_unresolved_required
            or has_unresolved_non_best_effort_failure
            or (latest_goal is not None and latest_goal.status == VerificationStatus.FAILED)
        ):
            overall = VerificationStatus.FAILED
        elif latest_goal is None:
            if failed_steps > 0:
                overall = VerificationStatus.FAILED
            elif unverified_steps > 0:
                overall = VerificationStatus.UNVERIFIED
            elif verified_steps > 0:
                overall = VerificationStatus.VERIFIED
            else:
                overall = VerificationStatus.NOT_REQUIRED
        else:
            if (
                latest_goal.status == VerificationStatus.UNVERIFIED
                or has_unresolved_best_effort
                or unverified_steps > 0
                or failed_steps > 0
            ):
                overall = VerificationStatus.UNVERIFIED
            elif latest_goal.status == VerificationStatus.VERIFIED or verified_steps > 0:
                overall = VerificationStatus.VERIFIED
            else:
                overall = VerificationStatus.NOT_REQUIRED

        all_effective = step_verdicts + (goal_records[-1:] if goal_records else [])
        disclosure_note: str | None = None
        if overall == VerificationStatus.UNVERIFIED:
            reasons = [
                r.mismatch_reason
                for r in all_effective
                if r.status in (VerificationStatus.UNVERIFIED, VerificationStatus.FAILED)
                and r.mismatch_reason
            ]
            disclosure_note = (
                reasons[-1]
                if reasons
                else "Action completed, but its final outcome could not be independently verified."
            )

        return VerificationSummary(
            status=overall,
            checked_steps=len(step_verdicts),
            verified_steps=verified_steps,
            unverified_steps=unverified_steps,
            failed_steps=failed_steps,
            evidence_ids=tuple(r.verification_id for r in records),
            disclosure_note=disclosure_note,
        )
