"""MOD-01: Validated Telegram update ingress pipeline routing exclusively to MOD-03."""

from __future__ import annotations

import logging
import time
from collections.abc import Mapping
from typing import Any
from uuid import UUID, uuid4

from aiogram.types import CallbackQuery, Message, Update

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_context, log_event
from orbi.modules.mod01_telegram.bindings import (
    ChannelBindingRepository,
    default_clock_resource_for_tenant,
    default_notes_resource_for_user,
)
from orbi.modules.mod01_telegram.callbacks import CallbackActionKind, decode_callback_data
from orbi.modules.mod01_telegram.models import IngressOutcome, TelegramIngressResult
from orbi.modules.mod03_tasks import (
    InteractionAuthorizationError,
    InteractionNotFoundError,
    InteractionStatus,
    InvalidTaskStateTransitionError,
    OptimisticLockError,
    TaskManager,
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
from orbi.modules.mod18_delivery import ContentFormat, DeliveryService
from orbi.tools import (
    MEMORY_FORGET_ID,
    MEMORY_REMEMBER_ID,
    MEMORY_SEARCH_ID,
    default_memory_resource_for_user,
)

_LOGGER = logging.getLogger("orbi.mod01_telegram")


class TelegramIngressService:
    """Authenticates and authorizes private 1:1 Telegram updates before MOD-03 routing."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        binding_repo: ChannelBindingRepository,
        authz_service: AuthorizationService,
        task_manager: TaskManager,
        audit_service: AuditService,
        default_agent_id: str,
        instance_id: str,
        memory_tools_enabled: bool = False,
        memory_curation_enabled: bool = False,
        conversation_memory_enabled: bool = False,
        browser_tools_enabled: bool = False,
        windows_companion_enabled: bool = False,
        delivery_service: DeliveryService | None = None,
        channel_sender: Any | None = None,
        supports_interactive_choices: bool | None = None,
    ) -> None:
        self._pools = pools
        self._binding_repo = binding_repo
        self._authz_service = authz_service
        self._task_manager = task_manager
        self._audit_service = audit_service
        self._default_agent_id = default_agent_id
        self._instance_id = instance_id
        self._memory_tools_enabled = bool(memory_tools_enabled)
        self._memory_curation_enabled = bool(memory_tools_enabled and memory_curation_enabled)
        self._conversation_memory_enabled = bool(conversation_memory_enabled)
        self._browser_tools_enabled = bool(browser_tools_enabled)
        self._windows_companion_enabled = bool(windows_companion_enabled)
        self._delivery_service = delivery_service
        self._channel_sender = channel_sender
        self._supports_interactive_choices_override = (
            bool(supports_interactive_choices)
            if supports_interactive_choices is not None
            else None
        )

    def _channel_supports_interactive_choices(self) -> bool:
        """Resolve interactive choice capability from explicit override or bound channel sender."""
        if self._supports_interactive_choices_override is not None:
            return self._supports_interactive_choices_override
        return bool(getattr(self._channel_sender, "supports_interactive_choices", False))

    def set_channel_sender(self, channel_sender: Any | None) -> None:
        """Bind or update the outbound Telegram sender used for callback acks and message edits."""
        self._channel_sender = channel_sender

    def handle_update(
        self,
        raw_update: Update | Mapping[str, Any],
        *,
        correlation_id: UUID | None = None,
        trace_id: UUID | None = None,
    ) -> TelegramIngressResult:
        """Validate update scope, identity binding, and OpenFGA policy before queuing in MOD-03."""
        started = time.monotonic()
        corr_id = correlation_id or uuid4()
        resolved_trace_id = trace_id or uuid4()
        with log_context(correlation_id=corr_id, trace_id=resolved_trace_id):
            return self._handle_update_with_context(
                raw_update=raw_update,
                corr_id=corr_id,
                trace_id=resolved_trace_id,
                started=started,
            )

    def _handle_update_with_context(
        self,
        *,
        raw_update: Update | Mapping[str, Any],
        corr_id: UUID,
        trace_id: UUID,
        started: float,
    ) -> TelegramIngressResult:
        tg_update = (
            raw_update
            if isinstance(raw_update, Update)
            else Update.model_validate(dict(raw_update))
        )
        update_id_str = str(tg_update.update_id)

        # 0. Handle inline-keyboard callback_query updates via dedicated authenticated path.
        if tg_update.callback_query is not None:
            return self._handle_callback_query(
                update_id=tg_update.update_id,
                update_id_str=update_id_str,
                cb=tg_update.callback_query,
                corr_id=corr_id,
                trace_id=trace_id,
                started=started,
            )

        # 1. Reject channel posts cleanly before examining private message payload.
        if tg_update.channel_post is not None or tg_update.edited_channel_post is not None:
            post = tg_update.channel_post or tg_update.edited_channel_post
            chat_id_str = str(post.chat.id) if post else None
            chat_type = str(post.chat.type) if post else "channel"
            return self._record_non_accepted(
                update_id=tg_update.update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_CHAT_SCOPE,
                external_user_id=None,
                external_chat_id=chat_id_str,
                chat_type=chat_type,
                reason="Channel posts are unsupported in v0.1",
                correlation_id=corr_id,
                trace_id=trace_id,
            )

        msg: Message | None = tg_update.message
        if msg is None:
            fallback_msg = tg_update.edited_message
            if fallback_msg is not None and fallback_msg.chat.type != "private":
                return self._record_non_accepted(
                    update_id=tg_update.update_id,
                    update_id_str=update_id_str,
                    outcome=IngressOutcome.REJECTED_CHAT_SCOPE,
                    external_user_id=(
                        str(fallback_msg.from_user.id) if fallback_msg.from_user else None
                    ),
                    external_chat_id=str(fallback_msg.chat.id),
                    chat_type=str(fallback_msg.chat.type),
                    reason="Non-private chat updates are unsupported in v0.1",
                    correlation_id=corr_id,
                    trace_id=trace_id,
                )
            return self._record_non_accepted(
                update_id=tg_update.update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_INVALID_PAYLOAD,
                external_user_id=None,
                external_chat_id=None,
                chat_type=None,
                reason="Unsupported or empty Telegram update type",
                correlation_id=corr_id,
                trace_id=trace_id,
            )

        chat_type = str(msg.chat.type)
        ext_chat_id = str(msg.chat.id)
        ext_user_id = str(msg.from_user.id) if msg.from_user is not None else None

        # 1. Enforce private 1:1 chat scope ONLY (reject groups, supergroups, forum topics).
        if (
            chat_type != "private"
            or bool(msg.is_topic_message)
            or msg.message_thread_id is not None
        ):
            reason = (
                "Forum topic threads are unsupported in v0.1"
                if (msg.is_topic_message or msg.message_thread_id is not None)
                else f"Chat type {chat_type!r} is rejected; only private 1:1 chats are enabled"
            )
            return self._record_non_accepted(
                update_id=tg_update.update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_CHAT_SCOPE,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                reason=reason,
                correlation_id=corr_id,
                trace_id=trace_id,
            )

        # 2. Require numeric sender ID (never bot accounts or usernames) and non-empty message text.
        if msg.from_user is None or msg.from_user.is_bot or ext_user_id is None:
            return self._record_non_accepted(
                update_id=tg_update.update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_INVALID_PAYLOAD,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                reason="Missing or bot sender on Telegram message",
                correlation_id=corr_id,
                trace_id=trace_id,
            )

        text = (msg.text or msg.caption or "").strip()
        if not text:
            return self._record_non_accepted(
                update_id=tg_update.update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_INVALID_PAYLOAD,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                reason="Empty Telegram message text",
                correlation_id=corr_id,
                trace_id=trace_id,
            )

        # 3. Fast duplicate update check before invoking OpenFGA.
        existing = self._get_existing_ingress(update_id_str)
        if existing is not None:
            dup_trace_id = existing["task_trace_id"] or trace_id
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=existing["tenant_id"],
                task_id=existing["task_id"],
                event_type="telegram.ingress.duplicate_ignored",
                actor=f"telegram_user:{ext_user_id}",
                outcome=AuditOutcome.INFO,
                details={
                    "update_id": tg_update.update_id,
                    "previous_outcome": existing["outcome"],
                },
            )
            res = TelegramIngressResult(
                outcome=IngressOutcome.DUPLICATE_IGNORED,
                update_id=tg_update.update_id,
                correlation_id=corr_id,
                trace_id=dup_trace_id,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                task_id=existing["task_id"],
                tenant_id=existing["tenant_id"],
                user_id=existing["user_id"],
                duplicate_update=True,
                reason=f"Duplicate update_id {tg_update.update_id} ignored",
            )
            log_event(
                _LOGGER,
                logging.INFO,
                "telegram.ingress.duplicate_ignored",
                "Ignored duplicate Telegram update",
                module="MOD-01",
                task_id=res.task_id,
                trace_id=dup_trace_id,
                correlation_id=corr_id,
                duration_ms=(time.monotonic() - started) * 1000.0,
                metadata={
                    "update_id": tg_update.update_id,
                    "previous_outcome": existing["outcome"],
                },
            )
            return res

        # 4. Resolve numeric Telegram User ID -> Orbi User ID -> Tenant (reject unbound BEFORE task creation).
        binding = self._binding_repo.get_active_binding(
            channel="telegram",
            external_user_id=ext_user_id,
        )
        if binding is None:
            return self._record_non_accepted(
                update_id=tg_update.update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_UNBOUND,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                reason="Telegram sender is not bound to an active Orbi account",
                correlation_id=corr_id,
                trace_id=trace_id,
            )

        # 5. Enforce OpenFGA policy via MOD-09 before creating any MOD-03 task (fail closed).
        authz = self._authz_service.authorize_agent_ingress(
            tenant_id=binding.tenant_id,
            user_id=binding.user_id,
            agent_id=self._default_agent_id,
            instance_id=self._instance_id,
            correlation_id=corr_id,
        )
        if authz.failed_closed:
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=binding.tenant_id,
                event_type="telegram.ingress.authz_unavailable",
                actor=f"user:{binding.user_id}",
                outcome=AuditOutcome.FAILURE,
                details={
                    "update_id": tg_update.update_id,
                    "external_user_id": ext_user_id,
                    "reason": authz.reason,
                },
            )
            log_event(
                _LOGGER,
                logging.WARNING,
                "telegram.ingress.authz_unavailable",
                "Rejected Telegram update fail-closed because OpenFGA is unavailable",
                module="MOD-01",
                trace_id=trace_id,
                correlation_id=corr_id,
                duration_ms=(time.monotonic() - started) * 1000.0,
                metadata={
                    "update_id": tg_update.update_id,
                    "reason": authz.reason,
                },
            )
            return TelegramIngressResult(
                outcome=IngressOutcome.AUTHZ_UNAVAILABLE,
                update_id=tg_update.update_id,
                correlation_id=corr_id,
                trace_id=trace_id,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                tenant_id=binding.tenant_id,
                user_id=binding.user_id,
                reason=authz.reason,
            )

        if not authz.allowed:
            return self._record_non_accepted(
                update_id=tg_update.update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_UNAUTHORIZED,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                reason="OpenFGA denied agent ingress authorization",
                tenant_id=binding.tenant_id,
                user_id=binding.user_id,
                correlation_id=corr_id,
                trace_id=trace_id,
            )

        # 6. Atomically deduplicate update_id + create MOD-03 queued task in one transaction.
        notes_res = default_notes_resource_for_user(binding.user_id)
        clock_res = default_clock_resource_for_tenant(binding.tenant_id)
        with self._pools.app_connection() as conn:
            inserted_ingress = conn.execute(
                """
                INSERT INTO orbi_app.channel_ingress_events (
                    ingress_event_id,
                    channel,
                    external_update_id,
                    external_user_id,
                    external_chat_id,
                    chat_type,
                    outcome,
                    tenant_id,
                    user_id,
                    correlation_id
                )
                VALUES (%s, 'telegram', %s, %s, %s, %s, 'ACCEPTED', %s, %s, %s)
                ON CONFLICT (channel, external_update_id) DO NOTHING
                RETURNING ingress_event_id
                """,
                (
                    uuid4(),
                    update_id_str,
                    ext_user_id,
                    ext_chat_id,
                    chat_type,
                    binding.tenant_id,
                    binding.user_id,
                    corr_id,
                ),
            ).fetchone()
            if inserted_ingress is None:
                prev = conn.execute(
                    """
                    SELECT e.outcome, e.task_id, e.tenant_id, e.user_id, t.trace_id AS task_trace_id
                    FROM orbi_app.channel_ingress_events e
                    LEFT JOIN orbi_app.tasks t ON t.task_id = e.task_id
                    WHERE e.channel = 'telegram' AND e.external_update_id = %s
                    """,
                    (update_id_str,),
                ).fetchone()
                return TelegramIngressResult(
                    outcome=IngressOutcome.DUPLICATE_IGNORED,
                    update_id=tg_update.update_id,
                    correlation_id=corr_id,
                    trace_id=(prev["task_trace_id"] if prev and prev["task_trace_id"] else trace_id),
                    external_user_id=ext_user_id,
                    external_chat_id=ext_chat_id,
                    chat_type=chat_type,
                    task_id=prev["task_id"] if prev else None,
                    tenant_id=prev["tenant_id"] if prev else binding.tenant_id,
                    user_id=prev["user_id"] if prev else binding.user_id,
                    duplicate_update=True,
                    reason=f"Concurrent duplicate update_id {tg_update.update_id} ignored",
                )

            tool_target_resources: dict[str, str] = {
                "utility.get_current_time": clock_res,
                "notes.list_notes": notes_res,
                "notes.add_note": notes_res,
            }
            if self._memory_tools_enabled:
                # Derive memory resource strictly from authenticated binding.user_id (never untrusted input).
                mem_res = default_memory_resource_for_user(binding.user_id)
                tool_target_resources[MEMORY_SEARCH_ID] = mem_res
                if self._memory_curation_enabled:
                    tool_target_resources[MEMORY_REMEMBER_ID] = mem_res
                    tool_target_resources[MEMORY_FORGET_ID] = mem_res
            if self._browser_tools_enabled:
                browser_res = default_browser_resource_for_user(binding.user_id)
                for b_tid in ALL_BROWSER_TOOL_IDS:
                    tool_target_resources[b_tid] = browser_res
            if self._windows_companion_enabled:
                desktop_res = default_desktop_resource_for_user(binding.user_id)
                fs_res = default_fs_resource_for_user(binding.user_id)
                process_res = default_process_resource_for_user(binding.user_id)
                screen_res = default_screen_resource_for_user(binding.user_id)
                for d_tid in ALL_DESKTOP_TOOL_IDS:
                    tool_target_resources[d_tid] = desktop_res
                for f_tid in ALL_FS_TOOL_IDS:
                    tool_target_resources[f_tid] = fs_res
                for p_tid in ALL_PROCESS_TOOL_IDS:
                    tool_target_resources[p_tid] = process_res
                for s_tid in ALL_SCREEN_TOOL_IDS:
                    tool_target_resources[s_tid] = screen_res

            resolved_conversation_id: UUID | None = None
            if self._conversation_memory_enabled:
                conv = self._task_manager.conversations.resolve_conversation_for_channel(
                    tenant_id=binding.tenant_id,
                    owner_user_id=binding.user_id,
                    agent_id=self._default_agent_id,
                    channel="telegram",
                    external_session_id=ext_chat_id,
                    conn=conn,
                )
                resolved_conversation_id = conv.conversation_id

            task = self._task_manager.create_task(
                tenant_id=binding.tenant_id,
                owner_user_id=binding.user_id,
                agent_id=self._default_agent_id,
                title=f"Telegram request ({ext_chat_id})",
                input_payload={
                    "goal": text,
                    "source_channel": "telegram",
                    "reply_channel": "telegram",
                    "reply_chat_id": ext_chat_id,
                    "reply_to_message_id": int(msg.message_id),
                    "external_user_id": ext_user_id,
                    "channel_capabilities": {
                        "supports_interactive_choices": self._channel_supports_interactive_choices(),
                    },
                    "target_resource": notes_res,
                    "tool_target_resources": tool_target_resources,
                },
                trace_id=trace_id,
                conversation_id=resolved_conversation_id,
                correlation_id=corr_id,
                conn=conn,
            )
            conn.execute(
                """
                UPDATE orbi_app.channel_ingress_events
                SET task_id = %s
                WHERE ingress_event_id = %s
                """,
                (task.task_id, inserted_ingress["ingress_event_id"]),
            )

        self._audit_service.record_event(
            correlation_id=corr_id,
            tenant_id=binding.tenant_id,
            task_id=task.task_id,
            event_type="telegram.ingress.accepted",
            actor=f"user:{binding.user_id}",
            outcome=AuditOutcome.SUCCESS,
            details={
                "update_id": tg_update.update_id,
                "external_user_id": ext_user_id,
                "external_chat_id": ext_chat_id,
                "agent_id": self._default_agent_id,
            },
        )
        log_event(
            _LOGGER,
            logging.INFO,
            "telegram.ingress.accepted",
            "Accepted Telegram message into MOD-03 task queue",
            module="MOD-01",
            task_id=task.task_id,
            trace_id=task.trace_id,
            correlation_id=corr_id,
            duration_ms=(time.monotonic() - started) * 1000.0,
            metadata={
                "update_id": tg_update.update_id,
                "chat_type": chat_type,
                "agent_id": self._default_agent_id,
                "text_length": len(text),
            },
        )
        return TelegramIngressResult(
            outcome=IngressOutcome.ACCEPTED,
            update_id=tg_update.update_id,
            correlation_id=corr_id,
            trace_id=task.trace_id,
            external_user_id=ext_user_id,
            external_chat_id=ext_chat_id,
            chat_type=chat_type,
            task_id=task.task_id,
            tenant_id=binding.tenant_id,
            user_id=binding.user_id,
            duplicate_update=False,
        )

    def _safe_answer_callback(
        self,
        *,
        callback_query_id: str,
        text: str | None = None,
        show_alert: bool = False,
    ) -> None:
        sender = self._channel_sender
        if sender is None:
            return
        fn = getattr(sender, "answer_callback", None)
        if not callable(fn):
            return
        try:
            fn(callback_query_id=callback_query_id, text=text, show_alert=show_alert)
        except Exception:
            _LOGGER.debug("Ignoring answer_callback failure", exc_info=True)

    def _safe_edit_callback_message(
        self,
        *,
        chat_id: str | None,
        message_id: int | None,
        text: str,
        presentation: Any = None,
    ) -> None:
        sender = self._channel_sender
        if sender is None or not chat_id or message_id is None:
            return
        fn = getattr(sender, "edit_message", None)
        if not callable(fn):
            return
        try:
            fn(
                chat_id=chat_id,
                message_id=int(message_id),
                text=text,
                presentation=presentation,
                content_format=ContentFormat.MARKDOWN,
            )
        except Exception:
            _LOGGER.debug("Ignoring safe edit_message failure", exc_info=True)

    def _handle_callback_query(
        self,
        *,
        update_id: int,
        update_id_str: str,
        cb: CallbackQuery,
        corr_id: UUID,
        trace_id: UUID,
        started: float,
    ) -> TelegramIngressResult:
        """Authenticate and route an untrusted Telegram ``callback_query`` strictly to MOD-03."""
        cb_id = str(cb.id)
        cb_msg = cb.message if isinstance(cb.message, Message) else None
        chat_type = str(cb_msg.chat.type) if cb_msg is not None else None
        ext_chat_id = str(cb_msg.chat.id) if cb_msg is not None else None
        msg_id = int(cb_msg.message_id) if cb_msg is not None else None
        ext_user_id = str(cb.from_user.id) if cb.from_user is not None else None

        # 1. Enforce private 1:1 chat scope and non-bot sender.
        if cb_msg is None or chat_type != "private":
            self._safe_answer_callback(
                callback_query_id=cb_id,
                text="Only private 1:1 chats are supported.",
            )
            return self._record_non_accepted(
                update_id=update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_CHAT_SCOPE,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                reason="Callback queries are only permitted in private 1:1 chats",
                correlation_id=corr_id,
                trace_id=trace_id,
                callback_query_id=cb_id,
            )

        if cb.from_user is None or cb.from_user.is_bot or ext_user_id is None:
            self._safe_answer_callback(callback_query_id=cb_id, text="Invalid sender.")
            return self._record_non_accepted(
                update_id=update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_INVALID_PAYLOAD,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                reason="Missing or bot sender on Telegram callback_query",
                correlation_id=corr_id,
                trace_id=trace_id,
                callback_query_id=cb_id,
            )

        # 2. Fast duplicate update_id check before hitting MOD-03 / OpenFGA.
        existing = self._get_existing_ingress(update_id_str)
        if existing is not None:
            self._safe_answer_callback(callback_query_id=cb_id, text="Already processed.")
            dup_trace_id = existing["task_trace_id"] or trace_id
            return TelegramIngressResult(
                outcome=IngressOutcome.DUPLICATE_IGNORED,
                update_id=update_id,
                correlation_id=corr_id,
                trace_id=dup_trace_id,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                task_id=existing["task_id"],
                interaction_id=existing.get("interaction_id"),
                callback_query_id=cb_id,
                tenant_id=existing["tenant_id"],
                user_id=existing["user_id"],
                duplicate_update=True,
                reason=f"Duplicate callback update_id {update_id} ignored",
            )

        # 3. Authenticate sender via active channel_bindings (callback_data is NEVER trusted for auth).
        binding = self._binding_repo.get_active_binding(
            channel="telegram",
            external_user_id=ext_user_id,
        )
        if binding is None:
            self._safe_answer_callback(callback_query_id=cb_id, text="Account not linked.")
            return self._record_non_accepted(
                update_id=update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_UNBOUND,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                reason="Telegram callback sender is not bound to an active Orbi account",
                correlation_id=corr_id,
                trace_id=trace_id,
                callback_query_id=cb_id,
            )

        # 4. Parse opaque callback_data strictly within Telegram's 64-byte UTF-8 limit.
        parsed = decode_callback_data(cb.data)
        if parsed is None:
            self._safe_answer_callback(callback_query_id=cb_id, text="Invalid or expired action.")
            return self._record_non_accepted(
                update_id=update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_INVALID_PAYLOAD,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                reason="Malformed or oversized Telegram callback_data",
                tenant_id=binding.tenant_id,
                user_id=binding.user_id,
                correlation_id=corr_id,
                trace_id=trace_id,
                callback_query_id=cb_id,
            )

        # 5. Route strictly to MOD-03 (never duplicate approval or memory logic in MOD-01).
        if parsed.kind == CallbackActionKind.PAGE:
            assert parsed.page is not None
            try:
                page_res = self._task_manager.get_interaction_page(
                    interaction_id=parsed.interaction_id,
                    actor_user_id=binding.user_id,
                    expected_tenant_id=binding.tenant_id,
                    page=parsed.page,
                    expected_interaction_version=parsed.expected_version,
                    correlation_id=corr_id,
                )
            except InteractionAuthorizationError as exc:
                self._safe_answer_callback(callback_query_id=cb_id, text="Not authorized.")
                return self._record_non_accepted(
                    update_id=update_id,
                    update_id_str=update_id_str,
                    outcome=IngressOutcome.REJECTED_UNAUTHORIZED,
                    external_user_id=ext_user_id,
                    external_chat_id=ext_chat_id,
                    chat_type=chat_type,
                    reason=str(exc),
                    tenant_id=binding.tenant_id,
                    user_id=binding.user_id,
                    interaction_id=parsed.interaction_id,
                    correlation_id=corr_id,
                    trace_id=trace_id,
                    callback_query_id=cb_id,
                )
            except (
                InteractionNotFoundError,
                OptimisticLockError,
                InvalidTaskStateTransitionError,
                ValueError,
            ) as exc:
                self._safe_answer_callback(
                    callback_query_id=cb_id,
                    text="This prompt has been updated or expired.",
                )
                return self._record_non_accepted(
                    update_id=update_id,
                    update_id_str=update_id_str,
                    outcome=IngressOutcome.REJECTED_INVALID_PAYLOAD,
                    external_user_id=ext_user_id,
                    external_chat_id=ext_chat_id,
                    chat_type=chat_type,
                    reason=str(exc),
                    tenant_id=binding.tenant_id,
                    user_id=binding.user_id,
                    interaction_id=parsed.interaction_id,
                    correlation_id=corr_id,
                    trace_id=trace_id,
                    callback_query_id=cb_id,
                )

            self._record_accepted_callback_ingress(
                update_id_str=update_id_str,
                ext_user_id=ext_user_id,
                ext_chat_id=ext_chat_id,
                chat_type=chat_type,
                task_id=page_res.interaction.task_id,
                interaction_id=page_res.interaction.interaction_id,
                tenant_id=binding.tenant_id,
                user_id=binding.user_id,
                corr_id=corr_id,
            )
            if self._delivery_service is not None:
                presentation = self._delivery_service.build_interaction_presentation(
                    page_res.interaction,
                    page=page_res.page,
                )
                self._safe_edit_callback_message(
                    chat_id=ext_chat_id,
                    message_id=msg_id,
                    text=presentation.body_text,
                    presentation=presentation,
                )
            self._safe_answer_callback(
                callback_query_id=cb_id,
                text=f"Page {page_res.page + 1} of {page_res.total_pages}",
            )
            return TelegramIngressResult(
                outcome=IngressOutcome.ACCEPTED,
                update_id=update_id,
                correlation_id=corr_id,
                trace_id=trace_id,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                task_id=page_res.interaction.task_id,
                interaction_id=page_res.interaction.interaction_id,
                callback_query_id=cb_id,
                tenant_id=binding.tenant_id,
                user_id=binding.user_id,
                duplicate_update=False,
            )

        # Action option tap (i:...)
        assert parsed.option_id is not None
        try:
            submission = self._task_manager.submit_interaction_response(
                interaction_id=parsed.interaction_id,
                responder_user_id=binding.user_id,
                expected_tenant_id=binding.tenant_id,
                expected_interaction_version=parsed.expected_version,
                selected_option_id=parsed.option_id,
                correlation_id=corr_id,
            )
        except InteractionAuthorizationError as exc:
            # Unauthorized callback NEVER mutates or edits the legitimate user's pending prompt.
            self._safe_answer_callback(callback_query_id=cb_id, text="Not authorized.")
            return self._record_non_accepted(
                update_id=update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_UNAUTHORIZED,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                reason=str(exc),
                tenant_id=binding.tenant_id,
                user_id=binding.user_id,
                interaction_id=parsed.interaction_id,
                correlation_id=corr_id,
                trace_id=trace_id,
                callback_query_id=cb_id,
            )
        except OptimisticLockError as exc:
            self._safe_answer_callback(
                callback_query_id=cb_id,
                text="This prompt has changed; please use the latest buttons.",
            )
            return self._record_non_accepted(
                update_id=update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_INVALID_PAYLOAD,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                reason=str(exc),
                tenant_id=binding.tenant_id,
                user_id=binding.user_id,
                interaction_id=parsed.interaction_id,
                correlation_id=corr_id,
                trace_id=trace_id,
                callback_query_id=cb_id,
            )
        except InvalidTaskStateTransitionError as exc:
            # Authorized user tapped an expired/cancelled/already-handled prompt: clear stale buttons.
            self._safe_answer_callback(
                callback_query_id=cb_id,
                text="This prompt has expired or was already handled.",
            )
            if self._delivery_service is not None:
                latest_inter = self._task_manager.get_interaction(parsed.interaction_id)
                if (
                    latest_inter is not None
                    and latest_inter.tenant_id == binding.tenant_id
                    and latest_inter.status != InteractionStatus.PENDING
                ):
                    terminal_text = self._delivery_service.render_terminal_interaction_text(
                        latest_inter
                    )
                    self._safe_edit_callback_message(
                        chat_id=ext_chat_id,
                        message_id=msg_id,
                        text=terminal_text,
                        presentation=None,
                    )
            return self._record_non_accepted(
                update_id=update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_INVALID_PAYLOAD,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                reason=str(exc),
                tenant_id=binding.tenant_id,
                user_id=binding.user_id,
                interaction_id=parsed.interaction_id,
                correlation_id=corr_id,
                trace_id=trace_id,
                callback_query_id=cb_id,
            )
        except (InteractionNotFoundError, ValueError) as exc:
            self._safe_answer_callback(callback_query_id=cb_id, text="Invalid action.")
            return self._record_non_accepted(
                update_id=update_id,
                update_id_str=update_id_str,
                outcome=IngressOutcome.REJECTED_INVALID_PAYLOAD,
                external_user_id=ext_user_id,
                external_chat_id=ext_chat_id,
                chat_type=chat_type,
                reason=str(exc),
                tenant_id=binding.tenant_id,
                user_id=binding.user_id,
                interaction_id=parsed.interaction_id,
                correlation_id=corr_id,
                trace_id=trace_id,
                callback_query_id=cb_id,
            )

        self._record_accepted_callback_ingress(
            update_id_str=update_id_str,
            ext_user_id=ext_user_id,
            ext_chat_id=ext_chat_id,
            chat_type=chat_type,
            task_id=submission.task.task_id,
            interaction_id=submission.interaction.interaction_id,
            tenant_id=binding.tenant_id,
            user_id=binding.user_id,
            corr_id=corr_id,
        )
        toast = "Already recorded." if submission.idempotent_replay else "Recorded."
        self._safe_answer_callback(callback_query_id=cb_id, text=toast)
        if self._delivery_service is not None:
            terminal_text = self._delivery_service.render_terminal_interaction_text(
                submission.interaction
            )
            self._safe_edit_callback_message(
                chat_id=ext_chat_id,
                message_id=msg_id,
                text=terminal_text,
                presentation=None,
            )
        log_event(
            _LOGGER,
            logging.INFO,
            "telegram.callback.accepted",
            "Routed Telegram callback_query to MOD-03 interaction response",
            module="MOD-01",
            task_id=submission.task.task_id,
            trace_id=submission.task.trace_id,
            correlation_id=corr_id,
            duration_ms=(time.monotonic() - started) * 1000.0,
            metadata={
                "update_id": update_id,
                "interaction_id": str(submission.interaction.interaction_id),
                "selected_option_id": parsed.option_id,
                "idempotent_replay": submission.idempotent_replay,
            },
        )
        return TelegramIngressResult(
            outcome=IngressOutcome.ACCEPTED,
            update_id=update_id,
            correlation_id=corr_id,
            trace_id=submission.task.trace_id,
            external_user_id=ext_user_id,
            external_chat_id=ext_chat_id,
            chat_type=chat_type,
            task_id=submission.task.task_id,
            interaction_id=submission.interaction.interaction_id,
            callback_query_id=cb_id,
            tenant_id=binding.tenant_id,
            user_id=binding.user_id,
            duplicate_update=False,
        )

    def _record_accepted_callback_ingress(
        self,
        *,
        update_id_str: str,
        ext_user_id: str,
        ext_chat_id: str | None,
        chat_type: str | None,
        task_id: UUID,
        interaction_id: UUID,
        tenant_id: UUID,
        user_id: UUID,
        corr_id: UUID,
    ) -> None:
        with self._pools.app_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_app.channel_ingress_events (
                    ingress_event_id,
                    channel,
                    external_update_id,
                    external_user_id,
                    external_chat_id,
                    chat_type,
                    outcome,
                    task_id,
                    interaction_id,
                    tenant_id,
                    user_id,
                    correlation_id
                )
                VALUES (%s, 'telegram', %s, %s, %s, %s, 'ACCEPTED', %s, %s, %s, %s, %s)
                ON CONFLICT (channel, external_update_id) DO NOTHING
                """,
                (
                    uuid4(),
                    update_id_str,
                    ext_user_id,
                    ext_chat_id,
                    chat_type,
                    task_id,
                    interaction_id,
                    tenant_id,
                    user_id,
                    corr_id,
                ),
            )

    def _get_existing_ingress(self, update_id_str: str) -> Mapping[str, Any] | None:
        with self._pools.app_connection() as conn:
            return conn.execute(
                """
                SELECT e.outcome, e.task_id, e.interaction_id, e.tenant_id, e.user_id, t.trace_id AS task_trace_id
                FROM orbi_app.channel_ingress_events e
                LEFT JOIN orbi_app.tasks t ON t.task_id = e.task_id
                WHERE e.channel = 'telegram' AND e.external_update_id = %s
                """,
                (update_id_str,),
            ).fetchone()

    def _record_non_accepted(
        self,
        *,
        update_id: int,
        update_id_str: str,
        outcome: IngressOutcome,
        external_user_id: str | None,
        external_chat_id: str | None,
        chat_type: str | None,
        reason: str,
        correlation_id: UUID,
        trace_id: UUID,
        tenant_id: UUID | None = None,
        user_id: UUID | None = None,
        interaction_id: UUID | None = None,
        callback_query_id: str | None = None,
    ) -> TelegramIngressResult:
        with self._pools.app_connection() as conn:
            inserted = conn.execute(
                """
                INSERT INTO orbi_app.channel_ingress_events (
                    ingress_event_id,
                    channel,
                    external_update_id,
                    external_user_id,
                    external_chat_id,
                    chat_type,
                    outcome,
                    interaction_id,
                    tenant_id,
                    user_id,
                    correlation_id
                )
                VALUES (%s, 'telegram', %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (channel, external_update_id) DO NOTHING
                RETURNING ingress_event_id
                """,
                (
                    uuid4(),
                    update_id_str,
                    external_user_id,
                    external_chat_id,
                    chat_type,
                    outcome.value,
                    interaction_id,
                    tenant_id,
                    user_id,
                    correlation_id,
                ),
            ).fetchone()

        if inserted is None:
            return TelegramIngressResult(
                outcome=IngressOutcome.DUPLICATE_IGNORED,
                update_id=update_id,
                correlation_id=correlation_id,
                trace_id=trace_id,
                external_user_id=external_user_id,
                external_chat_id=external_chat_id,
                chat_type=chat_type,
                interaction_id=interaction_id,
                callback_query_id=callback_query_id,
                tenant_id=tenant_id,
                user_id=user_id,
                duplicate_update=True,
                reason=f"Duplicate update_id {update_id} ignored",
            )

        self._audit_service.record_event(
            correlation_id=correlation_id,
            tenant_id=tenant_id,
            interaction_id=interaction_id,
            event_type=f"telegram.ingress.{outcome.value.lower()}",
            actor=(
                f"user:{user_id}"
                if user_id is not None
                else f"telegram_user:{external_user_id or 'unknown'}"
            ),
            outcome=AuditOutcome.DENIED,
            details={
                "update_id": update_id,
                "external_user_id": external_user_id,
                "external_chat_id": external_chat_id,
                "chat_type": chat_type,
                "callback_query_id": callback_query_id,
                "reason": reason,
            },
        )
        log_event(
            _LOGGER,
            logging.WARNING,
            "telegram.ingress.rejected",
            f"Rejected Telegram update ({outcome.value})",
            module="MOD-01",
            trace_id=trace_id,
            correlation_id=correlation_id,
            metadata={
                "update_id": update_id,
                "outcome": outcome.value,
                "chat_type": chat_type,
                "interaction_id": str(interaction_id) if interaction_id else None,
                "reason": reason,
            },
        )
        return TelegramIngressResult(
            outcome=outcome,
            update_id=update_id,
            correlation_id=correlation_id,
            trace_id=trace_id,
            external_user_id=external_user_id,
            external_chat_id=external_chat_id,
            chat_type=chat_type,
            interaction_id=interaction_id,
            callback_query_id=callback_query_id,
            tenant_id=tenant_id,
            user_id=user_id,
            duplicate_update=False,
            reason=reason,
        )
