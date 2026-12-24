"""MOD-18: Result & Delivery Manager consuming MOD-03 outbox reliably without duplicate sends."""

from __future__ import annotations

import inspect
import logging
import math
import time
from collections.abc import Mapping, Sequence
from dataclasses import replace
from typing import Any
from uuid import UUID, uuid4

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_context, log_event
from orbi.modules.mod03_tasks import (
    InteractionRecord,
    InteractionStatus,
    InteractionType,
    OutboxEventRecord,
    OutboxEventType,
    PresentationKind,
    TaskManager,
    TaskRecord,
    VerificationScope,
    VerificationStatus,
    VerificationSummary,
)
from orbi.modules.mod15_audit import (
    AuditOutcome,
    AuditService,
    sanitize_user_error_message,
    sanitize_user_message,
)
from orbi.modules.mod18_delivery.models import (
    ChannelDeliveryError,
    ChannelSenderPort,
    ContentFormat,
    DeliveryReceipt,
    DeliveryStatus,
    InteractionButton,
    InteractionPresentation,
    PaginationControls,
)

_LOGGER = logging.getLogger("orbi.mod18_delivery")

_DELIVERY_COLUMNS = """
    delivery_id,
    outbox_event_id,
    task_id,
    interaction_id,
    tenant_id,
    user_id,
    channel,
    external_chat_id,
    status,
    attempt_count,
    external_message_id,
    rendered_text,
    last_error,
    dispatched_at,
    sent_at,
    created_at,
    updated_at
"""

_TERMINAL_DELIVERY_EVENTS: tuple[OutboxEventType, ...] = (
    OutboxEventType.SUSPENDED_WAITING_FOR_USER,
    OutboxEventType.DELIVER_INTERACTION_PROMPT,
    OutboxEventType.TASK_COMPLETED,
    OutboxEventType.TASK_FAILED,
    OutboxEventType.TASK_CANCELLED,
    OutboxEventType.TASK_EXPIRED,
)
_INTERACTION_DELIVERY_EVENTS: frozenset[OutboxEventType] = frozenset(
    {
        OutboxEventType.SUSPENDED_WAITING_FOR_USER,
        OutboxEventType.DELIVER_INTERACTION_PROMPT,
    }
)
_DEFAULT_PAGE_SIZE = 5


def _row_to_receipt(row: Mapping[str, Any]) -> DeliveryReceipt:
    return DeliveryReceipt(
        delivery_id=row["delivery_id"],
        outbox_event_id=row["outbox_event_id"],
        task_id=row["task_id"],
        interaction_id=row.get("interaction_id"),
        tenant_id=row["tenant_id"],
        user_id=row["user_id"],
        channel=row["channel"],
        external_chat_id=row["external_chat_id"],
        status=DeliveryStatus(row["status"]),
        attempt_count=int(row["attempt_count"]),
        external_message_id=row["external_message_id"],
        rendered_text=row["rendered_text"],
        last_error=row["last_error"],
        dispatched_at=row.get("dispatched_at"),
        sent_at=row["sent_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _invoke_sender_send_message(
    sender: ChannelSenderPort,
    *,
    chat_id: str,
    text: str,
    reply_to_message_id: int | None,
    presentation: InteractionPresentation | None,
    content_format: ContentFormat,
) -> str:
    """Call ``sender.send_message`` while remaining backward-compatible with 3-arg test doubles."""
    kwargs: dict[str, Any] = {
        "chat_id": chat_id,
        "text": text,
        "reply_to_message_id": reply_to_message_id,
    }
    try:
        sig = inspect.signature(sender.send_message)
        params = sig.parameters
        has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        if has_var_kw or "presentation" in params:
            kwargs["presentation"] = presentation
        if has_var_kw or "content_format" in params:
            kwargs["content_format"] = content_format
    except (TypeError, ValueError):
        pass
    return sender.send_message(**kwargs)


class DeliveryService:
    """Reliable channel delivery orchestrator backed by MOD-03 outbox & ``delivery_receipts``."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        task_manager: TaskManager,
        audit_service: AuditService,
        max_attempts: int = 5,
        extra_secrets: Sequence[str] = (),
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        self._pools = pools
        self._task_manager = task_manager
        self._audit_service = audit_service
        self._max_attempts = int(max_attempts)
        self._extra_secrets = tuple(s for s in extra_secrets if isinstance(s, str) and s.strip())
        self._senders: dict[str, ChannelSenderPort] = {}

    def register_sender(self, sender: ChannelSenderPort) -> None:
        """Bind an outbound channel adapter (e.g., ``telegram``) by ``channel_name``."""
        channel = sender.channel_name.strip().lower()
        if not channel:
            raise ValueError("sender.channel_name must not be empty")
        self._senders[channel] = sender

    def get_receipt_by_outbox_event(
        self,
        outbox_event_id: UUID,
        *,
        channel: str = "telegram",
    ) -> DeliveryReceipt | None:
        """Fetch a persisted delivery receipt by ``(outbox_event_id, channel)``."""
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_DELIVERY_COLUMNS}
                FROM orbi_app.delivery_receipts
                WHERE outbox_event_id = %s AND channel = %s
                """,
                (outbox_event_id, channel),
            ).fetchone()
            return _row_to_receipt(row) if row is not None else None

    def list_receipts_for_task(self, task_id: UUID) -> list[DeliveryReceipt]:
        """List delivery receipts recorded for ``task_id``."""
        with self._pools.app_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {_DELIVERY_COLUMNS}
                FROM orbi_app.delivery_receipts
                WHERE task_id = %s
                ORDER BY created_at ASC
                """,
                (task_id,),
            ).fetchall()
            return [_row_to_receipt(r) for r in rows]

    def get_latest_receipt_for_interaction(
        self,
        interaction_id: UUID,
        *,
        channel: str = "telegram",
    ) -> DeliveryReceipt | None:
        """Fetch the most recent delivery receipt linked to ``interaction_id``."""
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_DELIVERY_COLUMNS}
                FROM orbi_app.delivery_receipts
                WHERE interaction_id = %s AND channel = %s
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (interaction_id, channel),
            ).fetchone()
            return _row_to_receipt(row) if row is not None else None

    def build_interaction_presentation(
        self,
        interaction: InteractionRecord,
        *,
        page: int = 0,
    ) -> InteractionPresentation:
        """Build channel-independent presentation metadata from MOD-03's authoritative interaction."""
        payload = interaction.prompt_payload if isinstance(interaction.prompt_payload, Mapping) else {}
        raw_kind = payload.get("presentation_kind")
        if raw_kind is not None:
            try:
                presentation_kind = PresentationKind(str(raw_kind))
            except ValueError:
                presentation_kind = PresentationKind.CLARIFICATION
        elif interaction.interaction_type == InteractionType.APPROVAL:
            presentation_kind = PresentationKind.APPROVAL
        else:
            presentation_kind = PresentationKind.CLARIFICATION

        raw_options = payload.get("options")
        all_buttons: list[InteractionButton] = []
        if isinstance(raw_options, list):
            for idx, opt in enumerate(raw_options):
                if isinstance(opt, Mapping):
                    opt_id = str(opt.get("option_id") or f"o{idx}").strip()
                    label = str(
                        opt.get("label")
                        or opt.get("action")
                        or opt.get("decision")
                        or opt_id
                    ).strip()
                    style = str(opt.get("style") or "secondary").strip()
                else:
                    opt_id = f"o{idx}"
                    label = str(opt).strip()
                    style = "secondary"
                if opt_id and label:
                    all_buttons.append(
                        InteractionButton(option_id=opt_id, label=label[:64], style=style)
                    )
        elif interaction.interaction_type == InteractionType.APPROVAL:
            all_buttons = [
                InteractionButton(option_id="approve", label="Approve", style="primary"),
                InteractionButton(option_id="reject", label="Reject", style="danger"),
            ]

        raw_ps = payload.get("page_size")
        page_size = (
            int(raw_ps)
            if isinstance(raw_ps, int) and not isinstance(raw_ps, bool) and raw_ps >= 1
            else _DEFAULT_PAGE_SIZE
        )
        total_options = len(all_buttons)
        total_pages = max(1, math.ceil(total_options / page_size)) if total_options else 1
        safe_page = max(0, min(int(page), total_pages - 1))
        start = safe_page * page_size
        page_buttons = tuple(all_buttons[start : start + page_size])

        pagination: PaginationControls | None = None
        if total_pages > 1 or presentation_kind == PresentationKind.PAGINATION:
            pagination = PaginationControls(
                page=safe_page,
                total_pages=total_pages,
                page_size=page_size,
                total_options=total_options,
                has_prev=safe_page > 0,
                has_next=safe_page + 1 < total_pages,
            )

        title = str(payload.get("title") or "").strip()
        prompt_text = str(
            payload.get("prompt")
            or payload.get("question")
            or ""
        ).strip()
        if not prompt_text and interaction.interaction_type == InteractionType.APPROVAL:
            raw_preview = payload.get("action_preview")
            if isinstance(raw_preview, Mapping):
                op_label = str(raw_preview.get("operation_label") or raw_preview.get("operation") or "Action")
                lines = [f"Operation: **{op_label}**"]
                if raw_preview.get("name"):
                    lines.append(f"Name: `{raw_preview['name']}`")
                if raw_preview.get("source_display_path"):
                    lines.append(f"Path: `{raw_preview['source_display_path']}`")
                if raw_preview.get("target_display_path"):
                    lines.append(f"Destination: `{raw_preview['target_display_path']}`")
                if raw_preview.get("size_human"):
                    lines.append(f"Size: {raw_preview['size_human']}")
                raw_warns = raw_preview.get("warnings")
                if isinstance(raw_warns, list) and raw_warns:
                    lines.append("Warnings: " + " ".join(str(w) for w in raw_warns[:4]))
                prompt_text = "\n".join(lines)
            else:
                tool_id = str(payload.get("tool_id") or "").strip()
                tool_version = str(payload.get("tool_version") or "").strip()
                tier = str(payload.get("sensitivity_tier") or "").strip()
                target = str(payload.get("target_resource") or "").strip()
                if tool_id:
                    label = f"{tool_id}@{tool_version}" if tool_version else tool_id
                    detail_parts = [f"Approve executing `{label}`"]
                    if tier:
                        detail_parts.append(f"({tier})")
                    if target:
                        detail_parts.append(f"on `{target}`")
                    prompt_text = " ".join(detail_parts) + "?"
        if not title and interaction.interaction_type == InteractionType.APPROVAL:
            title = "Approval Required"
        sections: list[str] = []
        if title:
            sections.append(f"**{title}**")
        if prompt_text:
            sections.append(prompt_text)
        if interaction.interaction_type == InteractionType.APPROVAL and interaction.expires_at is not None:
            sections.append(f"_Expires at {interaction.expires_at.isoformat()}_")
        if page_buttons and total_pages > 1:
            sections.append(f"_Page {safe_page + 1} of {total_pages}_")
        raw_body = "\n\n".join(sections).strip() or "Input required to continue."
        safe_body = sanitize_user_message(
            raw_body,
            extra_secrets=self._extra_secrets,
            max_length=3800,
        )
        return InteractionPresentation(
            interaction_id=interaction.interaction_id,
            interaction_version=interaction.interaction_version,
            presentation_kind=presentation_kind,
            body_text=safe_body,
            buttons=page_buttons,
            pagination=pagination,
            expires_at=interaction.expires_at,
            content_format=ContentFormat.MARKDOWN,
        )

    def render_terminal_interaction_text(
        self,
        interaction: InteractionRecord,
        *,
        status_note: str | None = None,
    ) -> str:
        """Format sanitized post-resolution/expiry/cancellation text for safe message editing."""
        payload = interaction.prompt_payload if isinstance(interaction.prompt_payload, Mapping) else {}
        title = str(payload.get("title") or "").strip()
        prompt_text = str(payload.get("prompt") or payload.get("question") or "").strip()

        selected_label: str | None = None
        if interaction.status == InteractionStatus.RESPONDED and isinstance(
            interaction.response_payload, Mapping
        ):
            sel_id = interaction.response_payload.get("selected_option_id")
            raw_options = payload.get("options")
            if sel_id is not None and isinstance(raw_options, list):
                for idx, opt in enumerate(raw_options):
                    if isinstance(opt, Mapping):
                        oid = str(opt.get("option_id") or f"o{idx}").strip()
                        if oid == str(sel_id):
                            selected_label = str(opt.get("label") or oid).strip()
                            break
            if selected_label is None and interaction.response_payload.get("decision") is not None:
                selected_label = str(interaction.response_payload["decision"])

        if status_note:
            status_line = status_note.strip()
        elif interaction.status == InteractionStatus.RESPONDED:
            status_line = (
                f"Recorded: {selected_label}" if selected_label else "Response recorded."
            )
        elif interaction.status == InteractionStatus.EXPIRED:
            status_line = "Expired."
        elif interaction.status == InteractionStatus.CANCELLED:
            status_line = "Cancelled."
        else:
            status_line = f"Status: {interaction.status.value}"

        sections: list[str] = []
        if title:
            sections.append(f"**{title}**")
        if prompt_text:
            sections.append(prompt_text)
        sections.append(f"**{status_line}**")
        return sanitize_user_message(
            "\n\n".join(sections).strip(),
            extra_secrets=self._extra_secrets,
            max_length=3800,
        )

    def _resolve_task_verification(
        self,
        task: TaskRecord,
    ) -> tuple[VerificationSummary, tuple[str, ...], str | None]:
        """Resolve authoritative verification summary, attempted tools, and failure reason.

        MOD-03 persisted ``verification_records`` are always authoritative when present.
        When no MOD-03 records exist, falls back to structured ``task.result_payload["verification"]``
        (defaulting to ``NOT_REQUIRED`` when absent, or failing safe to ``UNVERIFIED`` when malformed).
        """
        mod03_summary = self._task_manager.summarize_task_verification(
            task.task_id,
            tenant_id=task.tenant_id,
        )
        fallback_tools: list[str] = []
        if isinstance(task.result_payload, Mapping):
            last_tool = task.result_payload.get("last_tool_result")
            if isinstance(last_tool, Mapping):
                tid = str(last_tool.get("tool_id") or "").strip()
                if tid:
                    fallback_tools.append(tid)

        if mod03_summary.evidence_ids:
            records = self._task_manager.list_verification_records_for_task(
                task.task_id,
                tenant_id=task.tenant_id,
            )
            unmet_tools: list[str] = []
            all_step_tools: list[str] = []
            latest_reason: str | None = mod03_summary.disclosure_note
            for rec in records:
                if rec.scope == VerificationScope.STEP and rec.tool_id:
                    if rec.tool_id not in all_step_tools:
                        all_step_tools.append(rec.tool_id)
                    if rec.status in (VerificationStatus.FAILED, VerificationStatus.UNVERIFIED):
                        if rec.tool_id not in unmet_tools:
                            unmet_tools.append(rec.tool_id)
                if (
                    rec.status in (VerificationStatus.FAILED, VerificationStatus.UNVERIFIED)
                    and rec.mismatch_reason
                ):
                    latest_reason = rec.mismatch_reason
            attempted = tuple(unmet_tools or all_step_tools or fallback_tools)
            return mod03_summary, attempted, latest_reason

        if not isinstance(task.result_payload, Mapping) or "verification" not in task.result_payload:
            return mod03_summary, tuple(fallback_tools), None

        raw_verif = task.result_payload.get("verification")
        if raw_verif is None:
            return mod03_summary, tuple(fallback_tools), None

        if isinstance(raw_verif, Mapping):
            raw_status = raw_verif.get("status")
            if isinstance(raw_status, str) and raw_status.strip():
                try:
                    parsed_status = VerificationStatus(raw_status.strip())
                except ValueError:
                    parsed_status = None
            else:
                parsed_status = None

            if parsed_status is not None:
                raw_note = raw_verif.get("disclosure_note")
                disclosure_note = (
                    raw_note.strip()
                    if isinstance(raw_note, str) and raw_note.strip()
                    else None
                )

                def _safe_nonneg_int(val: Any) -> int:
                    if isinstance(val, int) and not isinstance(val, bool) and val >= 0:
                        return val
                    return 0

                parsed_summary = VerificationSummary(
                    status=parsed_status,
                    checked_steps=_safe_nonneg_int(raw_verif.get("checked_steps")),
                    verified_steps=_safe_nonneg_int(raw_verif.get("verified_steps")),
                    unverified_steps=_safe_nonneg_int(raw_verif.get("unverified_steps")),
                    failed_steps=_safe_nonneg_int(raw_verif.get("failed_steps")),
                    evidence_ids=(),
                    disclosure_note=disclosure_note,
                )
                return parsed_summary, tuple(fallback_tools), disclosure_note

        # Malformed structured verification metadata: fail safe to UNVERIFIED rather than
        # presenting an unconfirmable outcome as definitively successful.
        malformed_note = (
            "Verification metadata was missing or malformed, so the outcome could not be confirmed."
        )
        return (
            VerificationSummary(
                status=VerificationStatus.UNVERIFIED,
                checked_steps=0,
                verified_steps=0,
                unverified_steps=0,
                failed_steps=0,
                evidence_ids=(),
                disclosure_note=malformed_note,
            ),
            tuple(fallback_tools),
            malformed_note,
        )

    def _render_unverified_completion(
        self,
        *,
        raw_answer: str,
        attempted_tools: tuple[str, ...],
        disclosure_note: str | None,
    ) -> str:
        reason = sanitize_user_error_message(
            disclosure_note or "The final outcome could not be independently verified.",
            extra_secrets=self._extra_secrets,
            max_length=320,
        )
        lines: list[str] = [
            "**Completed — Outcome Unverified**",
            "",
            "This request finished, but the final outcome could not be independently verified.",
        ]
        if attempted_tools:
            formatted_tools = ", ".join(f"`{t}`" for t in attempted_tools)
            lines.append(f"- **Attempted**: {formatted_tools}")
        lines.append(f"- **Could not confirm**: {reason}")
        if raw_answer:
            lines.extend(["", "**Response (unverified):**", raw_answer])
        return sanitize_user_message(
            "\n".join(lines).strip(),
            extra_secrets=self._extra_secrets,
            max_length=24000,
        )

    def _render_verification_failure(
        self,
        *,
        attempted_tools: tuple[str, ...],
        reason_text: str | None,
    ) -> str:
        reason = sanitize_user_error_message(
            reason_text
            or "Post-action verification did not confirm that the intended outcome succeeded.",
            extra_secrets=self._extra_secrets,
            max_length=320,
        )
        lines: list[str] = [
            "**Verification Failed**",
            "",
            (
                "The action ran, but Orbi could not verify that the intended outcome succeeded, "
                "so this task was not marked complete."
            ),
        ]
        if attempted_tools:
            formatted_tools = ", ".join(f"`{t}`" for t in attempted_tools)
            lines.append(f"- **Attempted**: {formatted_tools}")
        lines.append(f"- **Reason**: {reason}")
        return sanitize_user_message(
            "\n".join(lines).strip(),
            extra_secrets=self._extra_secrets,
            max_length=24000,
        )

    def render_task_outcome_text(
        self,
        task: TaskRecord,
        event: OutboxEventRecord,
    ) -> str:
        """Format a sanitized, user-safe text summary for task outcomes and user clarifications."""
        if event.event_type in _INTERACTION_DELIVERY_EVENTS:
            if (
                event.event_type == OutboxEventType.DELIVER_INTERACTION_PROMPT
                and event.interaction_id is None
                and isinstance(event.payload, Mapping)
                and event.payload.get("delivery_kind") == "ASYNC_NOTICE"
            ):
                raw_notice = str(event.payload.get("notice_text") or "").strip()
                return sanitize_user_message(
                    raw_notice or "An asynchronous update could not be completed.",
                    extra_secrets=self._extra_secrets,
                    max_length=3800,
                )
            interaction = (
                self._task_manager.get_interaction(event.interaction_id)
                if event.interaction_id is not None
                else None
            )
            if interaction is not None:
                return self.build_interaction_presentation(interaction, page=0).body_text
            return "Input required to continue your request."

        if event.event_type == OutboxEventType.TASK_COMPLETED:
            raw_answer = ""
            if isinstance(task.result_payload, Mapping):
                raw_answer = str(task.result_payload.get("final_answer") or "").strip()

            verif_summary, attempted_tools, verif_reason = self._resolve_task_verification(task)
            if verif_summary.status == VerificationStatus.UNVERIFIED:
                return self._render_unverified_completion(
                    raw_answer=raw_answer,
                    attempted_tools=attempted_tools,
                    disclosure_note=verif_summary.disclosure_note or verif_reason,
                )
            if verif_summary.status == VerificationStatus.FAILED:
                return self._render_verification_failure(
                    attempted_tools=attempted_tools,
                    reason_text=verif_reason or verif_summary.disclosure_note,
                )

            if not raw_answer:
                return "Done."
            return sanitize_user_message(
                raw_answer,
                extra_secrets=self._extra_secrets,
                max_length=24000,
            )

        if event.event_type == OutboxEventType.TASK_FAILED:
            code = (task.error_code or "TASK_FAILED").strip()
            verif_summary, attempted_tools, verif_reason = self._resolve_task_verification(task)
            is_verification_failure = code == "VERIFICATION_FAILED" or (
                code == "TASK_FAILED" and verif_summary.status == VerificationStatus.FAILED
            )
            if is_verification_failure:
                return self._render_verification_failure(
                    attempted_tools=attempted_tools,
                    reason_text=task.error_message or verif_reason or verif_summary.disclosure_note,
                )

            detail = sanitize_user_error_message(
                task.error_message or "Execution did not complete.",
                extra_secrets=self._extra_secrets,
                max_length=320,
            )
            if code.startswith("BUDGET_EXCEEDED_"):
                return f"Stopped due to task budget limit ({code}): {detail}"
            return f"Execution failed — unable to complete your request ({code}): {detail}"

        if event.event_type == OutboxEventType.TASK_CANCELLED:
            return "Task was cancelled."

        if event.event_type == OutboxEventType.TASK_EXPIRED:
            if event.payload.get("reason") == "INTERACTION_EXPIRED":
                return "This choice expired before a selection was made."
            return "Task expired before completion."

        return f"Task status update: {task.status.value}"

    def deliver_next_pending(
        self,
        *,
        worker_id: str = "mod18-delivery-worker",
        consumer_name: str = "mod18-delivery",
        lease_ttl_seconds: float = 30.0,
    ) -> DeliveryReceipt | None:
        """Claim one terminal lifecycle outbox event and deliver it at most once per channel."""
        started = time.monotonic()
        event = self._task_manager.claim_next_delivery_event(
            consumer_name=consumer_name,
            worker_id=worker_id,
            event_types=_TERMINAL_DELIVERY_EVENTS,
            lease_ttl_seconds=lease_ttl_seconds,
        )
        if event is None:
            return None

        task = self._task_manager.require_task(event.task_id)
        corr_id = uuid4()
        with log_context(
            correlation_id=corr_id,
            task_id=event.task_id,
            trace_id=task.trace_id,
        ):
            receipt = self._deliver_claimed_event(
                event=event,
                task=task,
                worker_id=worker_id,
                consumer_name=consumer_name,
                corr_id=corr_id,
                started=started,
            )
            if receipt is not None:
                return replace(receipt, trace_id=task.trace_id, correlation_id=corr_id)
            return None

    def _deliver_claimed_event(
        self,
        *,
        event: OutboxEventRecord,
        task: TaskRecord,
        worker_id: str,
        consumer_name: str,
        corr_id: UUID,
        started: float,
    ) -> DeliveryReceipt | None:
        reply_channel = str(task.input_payload.get("reply_channel") or "").strip().lower()
        reply_chat_id = str(task.input_payload.get("reply_chat_id") or "").strip()

        if not reply_channel or not reply_chat_id:
            self._task_manager.ack_delivery_event(
                consumer_name=consumer_name,
                event_id=event.event_id,
                worker_id=worker_id,
            )
            return None

        presentation: InteractionPresentation | None = None
        if (
            event.event_type == OutboxEventType.DELIVER_INTERACTION_PROMPT
            and event.interaction_id is None
            and isinstance(event.payload, Mapping)
            and event.payload.get("delivery_kind") == "ASYNC_NOTICE"
        ):
            rendered_text = self.render_task_outcome_text(task, event)
        elif event.event_type in _INTERACTION_DELIVERY_EVENTS and event.interaction_id is not None:
            interaction = self._task_manager.get_interaction(event.interaction_id)
            if interaction is None or interaction.status != InteractionStatus.PENDING:
                # Stale/already-resolved/expired/cancelled interaction: ack cleanly without sending.
                self._task_manager.ack_delivery_event(
                    consumer_name=consumer_name,
                    event_id=event.event_id,
                    worker_id=worker_id,
                )
                return None
            presentation = self.build_interaction_presentation(interaction, page=0)
            rendered_text = presentation.body_text
        else:
            rendered_text = self.render_task_outcome_text(task, event)

        receipt = self._get_or_create_receipt(
            outbox_event_id=event.event_id,
            task_id=task.task_id,
            interaction_id=event.interaction_id,
            tenant_id=task.tenant_id,
            user_id=task.owner_user_id,
            channel=reply_channel,
            external_chat_id=reply_chat_id,
            rendered_text=rendered_text,
        )

        # Crash-after-dispatch recovery: if a prior worker committed DISPATCHING and crashed
        # after calling sendMessage (or before persisting SENT/FAILED), Telegram provides no
        # sendMessage idempotency key or reconciliation read probe. Transition to
        # UNKNOWN_OUTCOME and acknowledge the outbox event without automatic re-send.
        if receipt.status == DeliveryStatus.DISPATCHING:
            return self._transition_to_unknown_outcome(
                receipt=receipt,
                event=event,
                task=task,
                worker_id=worker_id,
                consumer_name=consumer_name,
                corr_id=corr_id,
                started=started,
                reason=(
                    "Previous delivery attempt crashed in DISPATCHING before outcome commit; "
                    "automatic re-send suppressed because Telegram sendMessage is non-idempotent"
                ),
            )

        # Deduplication guard: if pre-ack crash already reached a terminal delivery state
        # (SENT, FAILED, or UNKNOWN_OUTCOME), acknowledge the outbox event without re-sending.
        if receipt.status in (
            DeliveryStatus.SENT,
            DeliveryStatus.FAILED,
            DeliveryStatus.UNKNOWN_OUTCOME,
        ):
            self._task_manager.ack_delivery_event(
                consumer_name=consumer_name,
                event_id=event.event_id,
                worker_id=worker_id,
            )
            log_event(
                _LOGGER,
                logging.INFO,
                "delivery.deduplicated",
                f"Skipped duplicate delivery for terminal receipt ({receipt.status.value})",
                module="MOD-18",
                task_id=task.task_id,
                trace_id=task.trace_id,
                correlation_id=corr_id,
                duration_ms=(time.monotonic() - started) * 1000.0,
                metadata={
                    "delivery_id": str(receipt.delivery_id),
                    "outbox_event_id": str(event.event_id),
                    "channel": reply_channel,
                    "status": receipt.status.value,
                },
            )
            return receipt

        sender = self._senders.get(reply_channel)
        if sender is None:
            return self._record_delivery_failure(
                receipt=receipt,
                event=event,
                task=task,
                worker_id=worker_id,
                consumer_name=consumer_name,
                corr_id=corr_id,
                started=started,
                error_msg=f"No channel sender registered for {reply_channel!r}",
                retryable=False,
                increment_attempt=True,
            )

        reply_to_raw = task.input_payload.get("reply_to_message_id")
        reply_to_id = (
            None
            if event.event_type == OutboxEventType.DELIVER_INTERACTION_PROMPT
            else (int(reply_to_raw) if isinstance(reply_to_raw, int) else None)
        )

        # Best-effort idempotent UI reconciliation: if an active interaction expired, clear
        # any previously delivered inline keyboard buttons before sending the expiry notice.
        if event.event_type == OutboxEventType.TASK_EXPIRED:
            expired_iid_raw = event.payload.get("expired_interaction_id") or (
                str(event.interaction_id) if event.interaction_id is not None else None
            )
            if expired_iid_raw:
                self._best_effort_clear_expired_interaction_ui(
                    sender=sender,
                    expired_interaction_id_raw=str(expired_iid_raw),
                    channel=reply_channel,
                    chat_id=reply_chat_id,
                    exclude_delivery_id=receipt.delivery_id,
                )

        # Step 1 (Write-Ahead): Persist DISPATCHING and increment attempt_count BEFORE
        # calling the non-idempotent external channel API.
        receipt = self._mark_dispatching(receipt.delivery_id)

        # Step 2 (External Side Effect): Call channel send_message.
        try:
            external_message_id = _invoke_sender_send_message(
                sender,
                chat_id=reply_chat_id,
                text=receipt.rendered_text,
                reply_to_message_id=reply_to_id,
                presentation=presentation,
                content_format=(
                    presentation.content_format
                    if presentation is not None
                    else ContentFormat.MARKDOWN
                ),
            )
        except ChannelDeliveryError as exc:
            if exc.ambiguous_outcome:
                return self._transition_to_unknown_outcome(
                    receipt=receipt,
                    event=event,
                    task=task,
                    worker_id=worker_id,
                    consumer_name=consumer_name,
                    corr_id=corr_id,
                    started=started,
                    reason=str(exc),
                )
            return self._record_delivery_failure(
                receipt=receipt,
                event=event,
                task=task,
                worker_id=worker_id,
                consumer_name=consumer_name,
                corr_id=corr_id,
                started=started,
                error_msg=str(exc),
                retryable=exc.retryable,
                increment_attempt=False,
            )
        except Exception as exc:
            # Unclassified exception after write-ahead DISPATCHING cannot rule out acceptance.
            return self._transition_to_unknown_outcome(
                receipt=receipt,
                event=event,
                task=task,
                worker_id=worker_id,
                consumer_name=consumer_name,
                corr_id=corr_id,
                started=started,
                reason=f"Unclassified exception during send_message: {exc}",
            )

        # Step 3 (Outcome Commit): Persist SENT and external_message_id.
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                UPDATE orbi_app.delivery_receipts
                SET status = 'SENT',
                    external_message_id = %s,
                    last_error = NULL,
                    sent_at = now(),
                    updated_at = now()
                WHERE delivery_id = %s
                RETURNING {_DELIVERY_COLUMNS}
                """,
                (str(external_message_id), receipt.delivery_id),
            ).fetchone()
            assert row is not None
            sent_receipt = _row_to_receipt(row)

        # Step 4 (Outbox Ack): Mark outbox event processed.
        self._task_manager.ack_delivery_event(
            consumer_name=consumer_name,
            event_id=event.event_id,
            worker_id=worker_id,
        )
        duration_ms = (time.monotonic() - started) * 1000.0
        self._audit_service.record_event(
            correlation_id=corr_id,
            tenant_id=task.tenant_id,
            task_id=task.task_id,
            event_type="delivery.sent",
            actor=worker_id,
            outcome=AuditOutcome.SUCCESS,
            details={
                "delivery_id": str(sent_receipt.delivery_id),
                "outbox_event_id": str(event.event_id),
                "channel": reply_channel,
                "external_chat_id": reply_chat_id,
                "external_message_id": str(external_message_id),
                "attempt_count": sent_receipt.attempt_count,
            },
        )
        log_event(
            _LOGGER,
            logging.INFO,
            "delivery.sent",
            "Delivered task outcome to channel",
            module="MOD-18",
            task_id=task.task_id,
            trace_id=task.trace_id,
            correlation_id=corr_id,
            duration_ms=duration_ms,
            metadata={
                "delivery_id": str(sent_receipt.delivery_id),
                "outbox_event_id": str(event.event_id),
                "channel": reply_channel,
                "external_message_id": str(external_message_id),
                "attempt_count": sent_receipt.attempt_count,
            },
        )
        return sent_receipt

    def _best_effort_clear_expired_interaction_ui(
        self,
        *,
        sender: ChannelSenderPort,
        expired_interaction_id_raw: str,
        channel: str,
        chat_id: str,
        exclude_delivery_id: UUID | None = None,
    ) -> None:
        """Proactively remove stale inline buttons on an expired prompt without blocking delivery."""
        edit_fn = getattr(sender, "edit_message", None)
        if not callable(edit_fn):
            return
        try:
            expired_iid = UUID(expired_interaction_id_raw)
        except ValueError:
            return
        try:
            interaction = self._task_manager.get_interaction(expired_iid)
            if interaction is None:
                return
            with self._pools.app_connection() as conn:
                row = conn.execute(
                    f"""
                    SELECT {_DELIVERY_COLUMNS}
                    FROM orbi_app.delivery_receipts
                    WHERE interaction_id = %s
                      AND channel = %s
                      AND status = 'SENT'
                      AND external_message_id IS NOT NULL
                      AND (%s::uuid IS NULL OR delivery_id <> %s::uuid)
                    ORDER BY sent_at DESC NULLS LAST, created_at DESC
                    LIMIT 1
                    """,
                    (expired_iid, channel, exclude_delivery_id, exclude_delivery_id),
                ).fetchone()
            if row is None:
                return
            prior_receipt = _row_to_receipt(row)
            if not prior_receipt.external_message_id:
                return
            msg_id = int(prior_receipt.external_message_id)
            terminal_text = self.render_terminal_interaction_text(interaction)
            edit_fn(
                chat_id=chat_id,
                message_id=msg_id,
                text=terminal_text,
                presentation=None,
                content_format=ContentFormat.MARKDOWN,
            )
        except Exception:
            _LOGGER.debug(
                "Ignoring best-effort expired interaction UI cleanup error for %s",
                expired_interaction_id_raw,
                exc_info=True,
            )

    def _mark_dispatching(self, delivery_id: UUID) -> DeliveryReceipt:
        """Commit write-ahead ``DISPATCHING`` state before invoking external ``send_message``."""
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                UPDATE orbi_app.delivery_receipts
                SET status = 'DISPATCHING',
                    attempt_count = attempt_count + 1,
                    dispatched_at = now(),
                    updated_at = now()
                WHERE delivery_id = %s
                RETURNING {_DELIVERY_COLUMNS}
                """,
                (delivery_id,),
            ).fetchone()
            assert row is not None
            return _row_to_receipt(row)

    def _transition_to_unknown_outcome(
        self,
        *,
        receipt: DeliveryReceipt,
        event: OutboxEventRecord,
        task: TaskRecord,
        worker_id: str,
        consumer_name: str,
        corr_id: UUID,
        started: float,
        reason: str,
    ) -> DeliveryReceipt:
        """Record ``UNKNOWN_OUTCOME`` and acknowledge outbox event to prevent blind duplicate sends."""
        sanitized_reason = sanitize_user_error_message(
            reason,
            extra_secrets=self._extra_secrets,
            max_length=400,
        )
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                UPDATE orbi_app.delivery_receipts
                SET status = 'UNKNOWN_OUTCOME',
                    last_error = %s,
                    updated_at = now()
                WHERE delivery_id = %s
                RETURNING {_DELIVERY_COLUMNS}
                """,
                (sanitized_reason, receipt.delivery_id),
            ).fetchone()
            assert row is not None
            unknown_receipt = _row_to_receipt(row)

        self._task_manager.ack_delivery_event(
            consumer_name=consumer_name,
            event_id=event.event_id,
            worker_id=worker_id,
        )
        self._audit_service.record_event(
            correlation_id=corr_id,
            tenant_id=task.tenant_id,
            task_id=task.task_id,
            event_type="delivery.unknown_outcome",
            actor=worker_id,
            outcome=AuditOutcome.FAILURE,
            details={
                "delivery_id": str(unknown_receipt.delivery_id),
                "outbox_event_id": str(event.event_id),
                "channel": unknown_receipt.channel,
                "external_chat_id": unknown_receipt.external_chat_id,
                "attempt_count": unknown_receipt.attempt_count,
                "reason": sanitized_reason,
            },
        )
        log_event(
            _LOGGER,
            logging.WARNING,
            "delivery.unknown_outcome",
            "Delivery transitioned to UNKNOWN_OUTCOME (automatic retry suppressed)",
            module="MOD-18",
            task_id=task.task_id,
            trace_id=task.trace_id,
            correlation_id=corr_id,
            duration_ms=(time.monotonic() - started) * 1000.0,
            metadata={
                "delivery_id": str(unknown_receipt.delivery_id),
                "outbox_event_id": str(event.event_id),
                "channel": unknown_receipt.channel,
                "attempt_count": unknown_receipt.attempt_count,
                "reason": sanitized_reason,
            },
        )
        return unknown_receipt

    def _get_or_create_receipt(
        self,
        *,
        outbox_event_id: UUID,
        task_id: UUID,
        interaction_id: UUID | None = None,
        tenant_id: UUID,
        user_id: UUID,
        channel: str,
        external_chat_id: str,
        rendered_text: str,
    ) -> DeliveryReceipt:
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                INSERT INTO orbi_app.delivery_receipts (
                    delivery_id,
                    outbox_event_id,
                    task_id,
                    interaction_id,
                    tenant_id,
                    user_id,
                    channel,
                    external_chat_id,
                    status,
                    attempt_count,
                    rendered_text
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'PENDING', 0, %s)
                ON CONFLICT (outbox_event_id, channel) DO UPDATE
                    SET interaction_id = COALESCE(
                            orbi_app.delivery_receipts.interaction_id,
                            EXCLUDED.interaction_id
                        ),
                        updated_at = now()
                RETURNING {_DELIVERY_COLUMNS}
                """,
                (
                    uuid4(),
                    outbox_event_id,
                    task_id,
                    interaction_id,
                    tenant_id,
                    user_id,
                    channel,
                    external_chat_id,
                    rendered_text,
                ),
            ).fetchone()
            assert row is not None
            return _row_to_receipt(row)

    def _record_delivery_failure(
        self,
        *,
        receipt: DeliveryReceipt,
        event: OutboxEventRecord,
        task: TaskRecord,
        worker_id: str,
        consumer_name: str,
        corr_id: UUID,
        started: float,
        error_msg: str,
        retryable: bool,
        increment_attempt: bool = False,
    ) -> DeliveryReceipt:
        sanitized_err = sanitize_user_error_message(
            error_msg,
            extra_secrets=self._extra_secrets,
            max_length=400,
        )
        effective_attempts = receipt.attempt_count + (1 if increment_attempt else 0)
        terminal = (not retryable) or (effective_attempts >= self._max_attempts)
        new_status = DeliveryStatus.FAILED if terminal else DeliveryStatus.PENDING

        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                UPDATE orbi_app.delivery_receipts
                SET status = %s,
                    attempt_count = %s,
                    last_error = %s,
                    updated_at = now()
                WHERE delivery_id = %s
                RETURNING {_DELIVERY_COLUMNS}
                """,
                (new_status.value, effective_attempts, sanitized_err, receipt.delivery_id),
            ).fetchone()
            assert row is not None
            updated = _row_to_receipt(row)

        duration_ms = (time.monotonic() - started) * 1000.0
        if terminal:
            self._task_manager.ack_delivery_event(
                consumer_name=consumer_name,
                event_id=event.event_id,
                worker_id=worker_id,
            )
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=task.tenant_id,
                task_id=task.task_id,
                event_type="delivery.failed",
                actor=worker_id,
                outcome=AuditOutcome.FAILURE,
                details={
                    "delivery_id": str(updated.delivery_id),
                    "outbox_event_id": str(event.event_id),
                    "channel": updated.channel,
                    "attempt_count": updated.attempt_count,
                    "error": sanitized_err,
                },
            )
            log_event(
                _LOGGER,
                logging.ERROR,
                "delivery.failed",
                "Delivery failed permanently in MOD-18",
                module="MOD-18",
                task_id=task.task_id,
                trace_id=task.trace_id,
                correlation_id=corr_id,
                duration_ms=duration_ms,
                metadata={
                    "delivery_id": str(updated.delivery_id),
                    "outbox_event_id": str(event.event_id),
                    "channel": updated.channel,
                    "attempt_count": updated.attempt_count,
                    "error": sanitized_err,
                },
            )
        else:
            self._task_manager.release_delivery_event_for_retry(
                event_id=event.event_id,
                worker_id=worker_id,
                error_message=sanitized_err,
            )
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=task.tenant_id,
                task_id=task.task_id,
                event_type="delivery.retry_scheduled",
                actor=worker_id,
                outcome=AuditOutcome.INFO,
                details={
                    "delivery_id": str(updated.delivery_id),
                    "outbox_event_id": str(event.event_id),
                    "channel": updated.channel,
                    "attempt_count": updated.attempt_count,
                    "error": sanitized_err,
                },
            )
            log_event(
                _LOGGER,
                logging.WARNING,
                "delivery.retry_scheduled",
                "Delivery failed transiently; retry scheduled",
                module="MOD-18",
                task_id=task.task_id,
                trace_id=task.trace_id,
                correlation_id=corr_id,
                duration_ms=duration_ms,
                metadata={
                    "delivery_id": str(updated.delivery_id),
                    "outbox_event_id": str(event.event_id),
                    "channel": updated.channel,
                    "attempt_count": updated.attempt_count,
                    "max_attempts": self._max_attempts,
                    "error": sanitized_err,
                },
            )
        return updated
