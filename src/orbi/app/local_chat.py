"""Owner-scoped local chat and interaction service backed exclusively by MOD-03/09/15/18."""

from __future__ import annotations

import logging
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_context, log_event
from orbi.modules.mod01_telegram import OwnerBootstrapResult
from orbi.modules.mod03_tasks import (
    ApprovalDecision,
    ApprovalRecord,
    InteractionRecord,
    InteractionStatus,
    InteractionType,
    TaskManager,
    TaskRecord,
    TaskStatus,
)
from orbi.modules.mod09_authz import AuthorizationService
from orbi.modules.mod13_browser import ALL_BROWSER_TOOL_IDS, default_browser_resource_for_user
from orbi.modules.mod14_windows import (
    ALL_DESKTOP_TOOL_IDS,
    ALL_FS_TOOL_IDS,
    ALL_PROCESS_TOOL_IDS,
    ALL_SCREEN_TOOL_IDS,
    default_desktop_resource_for_user,
    default_fs_resource_for_user,
    default_process_resource_for_user,
    default_screen_resource_for_user,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService
from orbi.modules.mod18_delivery import DeliveryReceipt, DeliveryService
from orbi.tools import (
    MEMORY_FORGET_ID,
    MEMORY_REMEMBER_ID,
    MEMORY_SEARCH_ID,
    NOTES_ADD_NOTE_ID,
    NOTES_LIST_NOTES_ID,
    UTILITY_GET_CURRENT_TIME_ID,
    default_memory_resource_for_user,
)

_LOGGER = logging.getLogger("orbi.app.local_chat")

_MAX_SESSION_ID_CHARS = 128
_MAX_MESSAGE_CHARS = 32_000


class LocalChatError(Exception):
    """Base error for owner-scoped local chat operations."""


class LocalChatValidationError(LocalChatError):
    """Raised when local chat input fails validation."""


class LocalChatUnauthorizedError(LocalChatError):
    """Raised when MOD-09 OpenFGA denies owner ingress or access."""


class LocalChatAuthzUnavailableError(LocalChatError):
    """Raised when MOD-09 OpenFGA is unavailable (fail-closed)."""


class LocalChatNotFoundError(LocalChatError):
    """Raised when a task or interaction does not exist in the owner's scope."""


@dataclass(frozen=True)
class LocalChatSubmission:
    """Result of submitting a local chat message into MOD-03."""

    task: TaskRecord
    session_id: str
    conversation_id: UUID | None
    correlation_id: UUID


def normalize_session_id(raw_session_id: str | None) -> str:
    """Validate and normalize a local chat session identifier."""
    cleaned = (raw_session_id or "default").strip()
    if not cleaned:
        cleaned = "default"
    if len(cleaned) > _MAX_SESSION_ID_CHARS:
        raise LocalChatValidationError(
            f"session_id exceeds maximum length of {_MAX_SESSION_ID_CHARS} characters"
        )
    return cleaned


def serialize_interaction_view(
    interaction: InteractionRecord,
    *,
    delivery_service: DeliveryService,
    approval: ApprovalRecord | None = None,
) -> dict[str, Any]:
    """Serialize an owner-scoped interaction without leaking approval HMAC or internal secrets."""
    payload = interaction.prompt_payload if isinstance(interaction.prompt_payload, Mapping) else {}
    presentation = delivery_service.build_interaction_presentation(interaction, page=0)
    raw_options = payload.get("options")
    options: list[dict[str, Any]] = []
    if isinstance(raw_options, list):
        for idx, opt in enumerate(raw_options):
            if isinstance(opt, Mapping):
                oid = str(opt.get("option_id") or f"o{idx}").strip()
                label = str(opt.get("label") or oid).strip()
                item: dict[str, Any] = {"option_id": oid, "label": label}
                if opt.get("value") is not None:
                    item["value"] = str(opt["value"])
                if opt.get("decision") is not None:
                    item["decision"] = str(opt["decision"])
                options.append(item)
            else:
                options.append({"option_id": f"o{idx}", "label": str(opt)})
    elif interaction.interaction_type == InteractionType.APPROVAL:
        options = [
            {"option_id": "approve", "label": "Approve", "decision": ApprovalDecision.APPROVE.value},
            {"option_id": "reject", "label": "Reject", "decision": ApprovalDecision.REJECT.value},
        ]

    raw_title = payload.get("title")
    title = str(raw_title).strip() if isinstance(raw_title, str) and raw_title.strip() else None

    view: dict[str, Any] = {
        "interaction_id": str(interaction.interaction_id),
        "task_id": str(interaction.task_id),
        "execution_id": str(interaction.execution_id),
        "interaction_type": interaction.interaction_type.value,
        "status": interaction.status.value,
        "interaction_version": interaction.interaction_version,
        "standalone": bool(payload.get("standalone") is True),
        "presentation_kind": presentation.presentation_kind.value,
        "title": title,
        "prompt": str(payload.get("prompt") or payload.get("question") or presentation.body_text),
        "rendered_text": presentation.body_text,
        "options": options,
        "expires_at": interaction.expires_at.isoformat() if interaction.expires_at else None,
        "created_at": interaction.created_at.isoformat(),
    }
    if approval is not None:
        # Expose strictly non-secret action-binding metadata (never signature_hmac or binding_digest).
        view["approval"] = {
            "approval_id": str(approval.approval_id),
            "tool_id": approval.tool_id,
            "tool_version": approval.tool_version,
            "sensitivity_tier": str(payload.get("sensitivity_tier") or ""),
            "target_resource": approval.target_resource,
            "arguments": dict(payload.get("arguments") or {}) if isinstance(payload.get("arguments"), Mapping) else {},
            "policy_version": approval.policy_version,
            "status": approval.status.value,
            "expires_at": approval.expires_at.isoformat(),
        }
    return view


def serialize_delivery_receipt(receipt: DeliveryReceipt) -> dict[str, Any]:
    """Serialize a MOD-18 delivery receipt for owner-scoped local API responses."""
    return {
        "delivery_id": str(receipt.delivery_id),
        "outbox_event_id": str(receipt.outbox_event_id),
        "task_id": str(receipt.task_id),
        "interaction_id": str(receipt.interaction_id) if receipt.interaction_id else None,
        "channel": receipt.channel,
        "session_id": receipt.external_chat_id,
        "status": receipt.status.value,
        "external_message_id": receipt.external_message_id,
        "rendered_text": receipt.rendered_text,
        "sent_at": receipt.sent_at.isoformat() if receipt.sent_at else None,
        "created_at": receipt.created_at.isoformat(),
    }


class LocalChatService:
    """Owner-scoped local chat ingress & query façade over MOD-03, MOD-09, MOD-15, and MOD-18.

    Strictly preserves existing architectural boundaries:
    - OpenFGA (`authorize_agent_ingress`) is checked fail-closed before creating any task.
    - Tasks are created exclusively via `MOD-03 TaskManager.create_task`.
    - Outbound messages are read from `MOD-18` `delivery_receipts` (`channel='local'`).
    - Interaction responses are routed exclusively via `MOD-03.submit_interaction_response`.
    """

    def __init__(
        self,
        pools: DatabasePools,
        *,
        owner: OwnerBootstrapResult,
        authz_service: AuthorizationService,
        task_manager: TaskManager,
        delivery_service: DeliveryService,
        audit_service: AuditService,
        instance_id: str,
        memory_tools_enabled: bool = False,
        memory_curation_enabled: bool = False,
        conversation_memory_enabled: bool = False,
        browser_tools_enabled: bool = False,
        windows_companion_enabled: bool = False,
    ) -> None:
        self._pools = pools
        self._owner = owner
        self._authz_service = authz_service
        self._task_manager = task_manager
        self._delivery_service = delivery_service
        self._audit_service = audit_service
        self._instance_id = instance_id
        self._memory_tools_enabled = bool(memory_tools_enabled)
        self._memory_curation_enabled = bool(memory_tools_enabled and memory_curation_enabled)
        self._conversation_memory_enabled = bool(conversation_memory_enabled)
        self._browser_tools_enabled = bool(browser_tools_enabled)
        self._windows_companion_enabled = bool(windows_companion_enabled)

    @property
    def owner(self) -> OwnerBootstrapResult:
        """Return the bootstrapped local owner identity."""
        return self._owner

    def submit_message(
        self,
        message: str,
        *,
        session_id: str | None = None,
        correlation_id: UUID | None = None,
        trace_id: UUID | None = None,
    ) -> LocalChatSubmission:
        """Authorize owner via OpenFGA and enqueue a local chat turn in MOD-03."""
        started = time.monotonic()
        clean_text = (message or "").strip()
        if not clean_text:
            raise LocalChatValidationError("message must not be empty")
        if len(clean_text) > _MAX_MESSAGE_CHARS:
            raise LocalChatValidationError(
                f"message exceeds maximum length of {_MAX_MESSAGE_CHARS} characters"
            )
        clean_session = normalize_session_id(session_id)
        corr_id = correlation_id or uuid4()
        resolved_trace_id = trace_id or uuid4()

        with log_context(correlation_id=corr_id, trace_id=resolved_trace_id):
            # Fail-closed OpenFGA ingress check identical to TelegramIngressService.
            authz = self._authz_service.authorize_agent_ingress(
                tenant_id=self._owner.tenant_id,
                user_id=self._owner.owner_user_id,
                agent_id=self._owner.agent_id,
                instance_id=self._instance_id,
                correlation_id=corr_id,
            )
            if authz.failed_closed:
                self._audit_service.record_event(
                    correlation_id=corr_id,
                    tenant_id=self._owner.tenant_id,
                    event_type="local.ingress.authz_unavailable",
                    actor=f"user:{self._owner.owner_user_id}",
                    outcome=AuditOutcome.FAILURE,
                    details={"session_id": clean_session, "reason": authz.reason},
                )
                raise LocalChatAuthzUnavailableError(
                    f"Authorization engine unavailable: {authz.reason}"
                )
            if not authz.allowed:
                self._audit_service.record_event(
                    correlation_id=corr_id,
                    tenant_id=self._owner.tenant_id,
                    event_type="local.ingress.denied",
                    actor=f"user:{self._owner.owner_user_id}",
                    outcome=AuditOutcome.DENIED,
                    details={"session_id": clean_session, "reason": authz.reason},
                )
                raise LocalChatUnauthorizedError("OpenFGA denied local agent ingress authorization")

            tool_target_resources: dict[str, str] = {
                UTILITY_GET_CURRENT_TIME_ID: self._owner.clock_resource_id,
                NOTES_LIST_NOTES_ID: self._owner.notes_resource_id,
                NOTES_ADD_NOTE_ID: self._owner.notes_resource_id,
            }
            if self._memory_tools_enabled:
                mem_res = (
                    self._owner.memory_resource_id
                    or default_memory_resource_for_user(self._owner.owner_user_id)
                )
                tool_target_resources[MEMORY_SEARCH_ID] = mem_res
                if self._memory_curation_enabled:
                    tool_target_resources[MEMORY_REMEMBER_ID] = mem_res
                    tool_target_resources[MEMORY_FORGET_ID] = mem_res
            if self._browser_tools_enabled:
                browser_res = (
                    self._owner.browser_resource_id
                    or default_browser_resource_for_user(self._owner.owner_user_id)
                )
                for b_tid in ALL_BROWSER_TOOL_IDS:
                    tool_target_resources[b_tid] = browser_res
            if self._windows_companion_enabled:
                desktop_res = (
                    self._owner.desktop_resource_id
                    or default_desktop_resource_for_user(self._owner.owner_user_id)
                )
                fs_res = default_fs_resource_for_user(self._owner.owner_user_id)
                process_res = default_process_resource_for_user(self._owner.owner_user_id)
                screen_res = default_screen_resource_for_user(self._owner.owner_user_id)
                for d_tid in ALL_DESKTOP_TOOL_IDS:
                    tool_target_resources[d_tid] = desktop_res
                for f_tid in ALL_FS_TOOL_IDS:
                    tool_target_resources[f_tid] = fs_res
                for p_tid in ALL_PROCESS_TOOL_IDS:
                    tool_target_resources[p_tid] = process_res
                for s_tid in ALL_SCREEN_TOOL_IDS:
                    tool_target_resources[s_tid] = screen_res

            with self._pools.app_connection() as conn:
                resolved_conversation_id: UUID | None = None
                if self._conversation_memory_enabled:
                    conv = self._task_manager.conversations.resolve_conversation_for_channel(
                        tenant_id=self._owner.tenant_id,
                        owner_user_id=self._owner.owner_user_id,
                        agent_id=self._owner.agent_id,
                        channel="local",
                        external_session_id=clean_session,
                        conn=conn,
                    )
                    resolved_conversation_id = conv.conversation_id

                task = self._task_manager.create_task(
                    tenant_id=self._owner.tenant_id,
                    owner_user_id=self._owner.owner_user_id,
                    agent_id=self._owner.agent_id,
                    title=f"Local chat ({clean_session})",
                    input_payload={
                        "goal": clean_text,
                        "source_channel": "local",
                        "reply_channel": "local",
                        "reply_chat_id": clean_session,
                        "channel_capabilities": {
                            "supports_interactive_choices": True,
                        },
                        "target_resource": self._owner.notes_resource_id,
                        "tool_target_resources": tool_target_resources,
                    },
                    trace_id=resolved_trace_id,
                    conversation_id=resolved_conversation_id,
                    correlation_id=corr_id,
                    conn=conn,
                )

            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=self._owner.tenant_id,
                task_id=task.task_id,
                event_type="local.ingress.accepted",
                actor=f"user:{self._owner.owner_user_id}",
                outcome=AuditOutcome.SUCCESS,
                details={
                    "session_id": clean_session,
                    "agent_id": self._owner.agent_id,
                    "conversation_id": (
                        str(resolved_conversation_id) if resolved_conversation_id else None
                    ),
                },
            )
            log_event(
                _LOGGER,
                logging.INFO,
                "local.ingress.accepted",
                "Accepted local chat message into MOD-03 task queue",
                module="APP",
                task_id=task.task_id,
                trace_id=task.trace_id,
                correlation_id=corr_id,
                duration_ms=(time.monotonic() - started) * 1000.0,
                metadata={
                    "session_id": clean_session,
                    "agent_id": self._owner.agent_id,
                    "text_length": len(clean_text),
                },
            )
            return LocalChatSubmission(
                task=task,
                session_id=clean_session,
                conversation_id=resolved_conversation_id,
                correlation_id=corr_id,
            )

    def get_task_view(self, task_id: UUID) -> dict[str, Any]:
        """Return owner-scoped task state, MOD-18 delivery receipts, and pending interactions."""
        task = self._task_manager.get_task(task_id)
        if (
            task is None
            or task.tenant_id != self._owner.tenant_id
            or task.owner_user_id != self._owner.owner_user_id
        ):
            raise LocalChatNotFoundError(f"Task {task_id} not found")

        receipts = [
            r
            for r in self._delivery_service.list_receipts_for_task(task.task_id)
            if r.tenant_id == self._owner.tenant_id and r.user_id == self._owner.owner_user_id
        ]
        pending_interactions = self.list_pending_interactions(task_id=task.task_id)
        active_interaction: dict[str, Any] | None = None
        if task.active_interaction_id is not None:
            inter = self._task_manager.get_interaction(task.active_interaction_id)
            if (
                inter is not None
                and inter.tenant_id == self._owner.tenant_id
                and inter.status == InteractionStatus.PENDING
            ):
                active_interaction = serialize_interaction_view(
                    inter,
                    delivery_service=self._delivery_service,
                    approval=self._lookup_approval_for_interaction(inter),
                )

        reply_text: str | None = None
        sent_local_replies = [
            r
            for r in receipts
            if r.channel == "local" and r.status.value == "SENT" and r.interaction_id is None
        ]
        sent_local_any = [
            r for r in receipts if r.channel == "local" and r.status.value == "SENT"
        ]
        if sent_local_replies:
            reply_text = sent_local_replies[-1].rendered_text
        elif (
            task.status == TaskStatus.COMPLETED
            and isinstance(task.result_payload, Mapping)
            and task.result_payload.get("final_answer")
        ):
            reply_text = str(task.result_payload["final_answer"])
        elif sent_local_any:
            reply_text = sent_local_any[-1].rendered_text

        return {
            "task_id": str(task.task_id),
            "execution_id": str(task.execution_id),
            "trace_id": str(task.trace_id),
            "conversation_id": str(task.conversation_id) if task.conversation_id else None,
            "session_id": str(task.input_payload.get("reply_chat_id") or "default"),
            "status": task.status.value,
            "waiting_reason": task.waiting_reason.value if task.waiting_reason else None,
            "reply_text": reply_text,
            "error_code": task.error_code,
            "error_message": task.error_message,
            "active_interaction": active_interaction,
            "pending_interactions": pending_interactions,
            "deliveries": [serialize_delivery_receipt(r) for r in receipts],
            "created_at": task.created_at.isoformat(),
            "updated_at": task.updated_at.isoformat(),
        }

    def list_pending_interactions(
        self,
        *,
        session_id: str | None = None,
        task_id: UUID | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """List unexpired owner-scoped PENDING interactions from MOD-03."""
        bounded_limit = max(1, min(int(limit), 200))
        params: list[Any] = [self._owner.tenant_id, self._owner.owner_user_id]
        clauses = [
            "i.tenant_id = %s",
            "t.owner_user_id = %s",
            "i.status = 'PENDING'",
            "(i.expires_at IS NULL OR i.expires_at > now())",
        ]
        if task_id is not None:
            clauses.append("i.task_id = %s")
            params.append(task_id)
        if session_id is not None and session_id.strip():
            clauses.append("t.input_payload ->> 'reply_chat_id' = %s")
            params.append(session_id.strip())
        params.append(bounded_limit)

        where_sql = " AND ".join(clauses)
        with self._pools.app_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT i.interaction_id
                FROM orbi_app.interaction_requests i
                JOIN orbi_app.tasks t ON t.task_id = i.task_id
                WHERE {where_sql}
                ORDER BY i.created_at ASC
                LIMIT %s
                """,
                tuple(params),
            ).fetchall()

        views: list[dict[str, Any]] = []
        for row in rows:
            inter = self._task_manager.get_interaction(row["interaction_id"])
            if inter is not None and inter.status == InteractionStatus.PENDING:
                views.append(
                    serialize_interaction_view(
                        inter,
                        delivery_service=self._delivery_service,
                        approval=self._lookup_approval_for_interaction(inter),
                    )
                )
        return views

    def _lookup_approval_for_interaction(
        self,
        interaction: InteractionRecord,
    ) -> ApprovalRecord | None:
        if interaction.interaction_type != InteractionType.APPROVAL:
            return None
        with self._pools.app_connection() as conn:
            row = conn.execute(
                """
                SELECT approval_id
                FROM orbi_app.approval_requests
                WHERE interaction_id = %s AND tenant_id = %s
                """,
                (interaction.interaction_id, self._owner.tenant_id),
            ).fetchone()
        if row is None:
            return None
        return self._task_manager.get_approval(row["approval_id"])

    def respond_to_interaction(
        self,
        *,
        interaction_id: UUID,
        decision: str | None = None,
        selected_option_id: str | None = None,
        answer: str | None = None,
        response_payload: Mapping[str, Any] | None = None,
        expected_interaction_version: int | None = None,
        correlation_id: UUID | None = None,
    ) -> dict[str, Any]:
        """Submit an owner-scoped response via MOD-03 (full OpenFGA + ADR-004 + CAS enforcement)."""
        existing = self._task_manager.get_interaction(interaction_id)
        if existing is None or existing.tenant_id != self._owner.tenant_id:
            raise LocalChatNotFoundError(f"Interaction {interaction_id} not found")
        task = self._task_manager.get_task(existing.task_id)
        if (
            task is None
            or task.tenant_id != self._owner.tenant_id
            or task.owner_user_id != self._owner.owner_user_id
        ):
            raise LocalChatNotFoundError(f"Interaction {interaction_id} not found")

        parsed_decision: ApprovalDecision | None = None
        if decision is not None and decision.strip():
            try:
                parsed_decision = ApprovalDecision(decision.strip().upper())
            except ValueError:
                raise LocalChatValidationError(
                    f"Unsupported approval decision {decision!r}; expected APPROVE or REJECT"
                ) from None

        merged_payload: dict[str, Any] = dict(response_payload or {})
        if answer is not None and "answer" not in merged_payload:
            merged_payload["answer"] = answer

        if parsed_decision is None and selected_option_id is None and not merged_payload:
            raise LocalChatValidationError(
                "Must provide decision, selected_option_id, answer, or response_payload"
            )

        submission = self._task_manager.submit_interaction_response(
            interaction_id=interaction_id,
            responder_user_id=self._owner.owner_user_id,
            decision=parsed_decision,
            response_payload=merged_payload,
            expected_tenant_id=self._owner.tenant_id,
            expected_interaction_version=expected_interaction_version,
            selected_option_id=selected_option_id,
            correlation_id=correlation_id or uuid4(),
        )
        return {
            "interaction_id": str(submission.interaction.interaction_id),
            "task_id": str(submission.task.task_id),
            "status": submission.interaction.status.value,
            "approval_id": (
                str(submission.approval.approval_id) if submission.approval is not None else None
            ),
            "approval_status": (
                submission.approval.status.value if submission.approval is not None else None
            ),
            "task_status": submission.task.status.value,
            "interaction_version": submission.interaction.interaction_version,
            "idempotent_replay": submission.idempotent_replay,
            "resume_event_id": (
                str(submission.resume_event_id) if submission.resume_event_id else None
            ),
            "memory_clarification_event_id": (
                str(submission.memory_clarification_event_id)
                if submission.memory_clarification_event_id
                else None
            ),
        }
