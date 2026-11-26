"""MOD-01: aiogram 3.x Telegram Bot adapter, inline keyboards, message editing, and token helpers."""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import time
from typing import Any
from uuid import uuid4

from aiogram import Bot, Dispatcher, Router
from aiogram.exceptions import (
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramNotFound,
    TelegramRetryAfter,
    TelegramUnauthorizedError,
)
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    ReplyParameters,
    Update,
)

from orbi.config import OrbiSettings
from orbi.logging_config import get_log_context, log_context, log_event, register_log_secrets
from orbi.modules.mod01_telegram.callbacks import (
    encode_option_callback,
    encode_page_callback,
)
from orbi.modules.mod01_telegram.formatting import (
    format_telegram_messages,
    is_telegram_parse_error,
)
from orbi.modules.mod01_telegram.ingress import TelegramIngressService
from orbi.modules.mod03_tasks.contracts import PresentationKind
from orbi.modules.mod15_audit import sanitize_user_error_message
from orbi.modules.mod18_delivery import (
    ChannelDeliveryError,
    ContentFormat,
    InteractionPresentation,
)

_LOGGER = logging.getLogger("orbi.mod01_telegram")

_BENIGN_EDIT_ERROR_MARKERS = (
    "message is not modified",
    "message to edit not found",
    "message can't be edited",
    "message_id_invalid",
)
_BENIGN_CALLBACK_ACK_MARKERS = (
    "query is too old",
    "query_id_invalid",
    "response timeout expired",
)


def resolve_telegram_bot_token(settings: OrbiSettings | None = None) -> str | None:
    """Resolve backend-only Telegram Bot Token from settings or environment."""
    if settings is not None and settings.telegram_bot_token is not None:
        token = settings.telegram_bot_token.get_secret_value().strip()
        if token:
            return token
    for env_name in ("ORBI_TELEGRAM_BOT_TOKEN", "TELEGRAM_BOT_TOKEN"):
        val = os.environ.get(env_name, "").strip()
        if val:
            return val
    return None


async def validate_telegram_bot(bot: Bot) -> dict[str, Any]:
    """Verify bot credentials against Telegram's ``getMe`` endpoint without exposing tokens."""
    me = await bot.get_me()
    return {
        "bot_id": me.id,
        "username": me.username,
        "first_name": me.first_name,
    }


def build_inline_keyboard(
    presentation: InteractionPresentation | None,
) -> InlineKeyboardMarkup | None:
    """Render a channel-independent ``InteractionPresentation`` as a Telegram ``InlineKeyboardMarkup``.

    Callback payloads are strictly compact opaque identifiers within Telegram's 64-byte UTF-8 limit.
    """
    if presentation is None:
        return None

    rows: list[list[InlineKeyboardButton]] = []
    buttons = list(presentation.buttons)

    if buttons:
        two_col = (
            presentation.presentation_kind
            in (PresentationKind.APPROVAL, PresentationKind.CONFIRMATION)
            and len(buttons) == 2
            and all(len(btn.label) <= 24 for btn in buttons)
        )
        if two_col:
            rows.append(
                [
                    InlineKeyboardButton(
                        text=btn.label[:64],
                        callback_data=encode_option_callback(
                            interaction_id=presentation.interaction_id,
                            interaction_version=presentation.interaction_version,
                            option_id=btn.option_id,
                        ),
                    )
                    for btn in buttons
                ]
            )
        else:
            for btn in buttons:
                rows.append(
                    [
                        InlineKeyboardButton(
                            text=btn.label[:64],
                            callback_data=encode_option_callback(
                                interaction_id=presentation.interaction_id,
                                interaction_version=presentation.interaction_version,
                                option_id=btn.option_id,
                            ),
                        )
                    ]
                )

    pag = presentation.pagination
    if pag is not None and (pag.has_prev or pag.has_next):
        nav_row: list[InlineKeyboardButton] = []
        if pag.has_prev:
            nav_row.append(
                InlineKeyboardButton(
                    text="◀ Prev",
                    callback_data=encode_page_callback(
                        interaction_id=presentation.interaction_id,
                        interaction_version=presentation.interaction_version,
                        page=pag.page - 1,
                    ),
                )
            )
        if pag.has_next:
            nav_row.append(
                InlineKeyboardButton(
                    text="Next ▶",
                    callback_data=encode_page_callback(
                        interaction_id=presentation.interaction_id,
                        interaction_version=presentation.interaction_version,
                        page=pag.page + 1,
                    ),
                )
            )
        if nav_row:
            rows.append(nav_row)

    if not rows:
        return None
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _accepted_kwargs(fn: Any) -> set[str] | None:
    """Return accepted keyword parameter names, or ``None`` if ``**kwargs`` is accepted."""
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return None
    if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()):
        return None
    return set(sig.parameters.keys())


def _classify_telegram_error(exc: Exception) -> tuple[bool, bool]:
    """Return ``(retryable, ambiguous_outcome)`` for an aiogram Telegram exception.

    Rule: classify as ``ambiguous_outcome=True`` (``UNKNOWN_OUTCOME``) whenever
    acceptance by Telegram cannot be ruled out.
    """
    if isinstance(exc, TelegramRetryAfter):
        return True, False
    if isinstance(
        exc,
        (
            TelegramUnauthorizedError,
            TelegramForbiddenError,
            TelegramBadRequest,
            TelegramNotFound,
        ),
    ):
        return False, False
    return False, True


class AiogramTelegramSender:
    """Outbound ``ChannelSenderPort`` sending formatted replies and inline keyboards via aiogram."""

    def __init__(
        self,
        bot: Bot,
        *,
        bot_token: str | None = None,
        loop: asyncio.AbstractEventLoop | None = None,
        timeout_seconds: float = 15.0,
    ) -> None:
        self._bot = bot
        self._bot_token = bot_token
        self._loop = loop
        self._timeout_seconds = float(timeout_seconds)

    @property
    def channel_name(self) -> str:
        """Channel identifier ``telegram``."""
        return "telegram"

    @property
    def supports_interactive_choices(self) -> bool:
        """Telegram natively supports inline-keyboard interactive choices."""
        return True

    def _run_sync(self, coro: Any) -> Any:
        if self._loop is not None and self._loop.is_running():
            future = asyncio.run_coroutine_threadsafe(coro, self._loop)
            return future.result(timeout=self._timeout_seconds)
        return asyncio.run(coro)

    async def send_message_async(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
        presentation: InteractionPresentation | None = None,
        content_format: ContentFormat = ContentFormat.MARKDOWN,
    ) -> str:
        """Send a formatted Telegram message (chunked if long) with safe plain-text fallback."""
        extra_secrets = (self._bot_token,) if self._bot_token else ()
        if extra_secrets:
            register_log_secrets(extra_secrets)
        started = time.monotonic()
        chunks = format_telegram_messages(text, content_format=content_format)
        reply_markup = build_inline_keyboard(presentation)
        last_message_id: str | None = None

        try:
            for idx, chunk in enumerate(chunks):
                is_first = idx == 0
                is_last = idx == len(chunks) - 1
                reply_params = (
                    ReplyParameters(
                        message_id=reply_to_message_id,
                        allow_sending_without_reply=True,
                    )
                    if is_first and reply_to_message_id is not None
                    else None
                )
                chunk_markup = reply_markup if is_last else None
                send_kwargs: dict[str, Any] = {
                    "chat_id": int(chat_id),
                    "text": chunk.text,
                    "reply_parameters": reply_params,
                }
                bot_send_params = _accepted_kwargs(self._bot.send_message)
                if chunk.parse_mode is not None and (
                    bot_send_params is None or "parse_mode" in bot_send_params
                ):
                    send_kwargs["parse_mode"] = chunk.parse_mode
                if chunk_markup is not None and (
                    bot_send_params is None or "reply_markup" in bot_send_params
                ):
                    send_kwargs["reply_markup"] = chunk_markup

                try:
                    sent = await self._bot.send_message(**send_kwargs)
                except TelegramBadRequest as bad_req:
                    if chunk.parse_mode is not None and is_telegram_parse_error(bad_req):
                        # HTTP 400 entity parse rejection proves non-acceptance; safe plain-text fallback.
                        fallback_chunks = format_telegram_messages(
                            text,
                            content_format=ContentFormat.PLAIN_TEXT,
                        )
                        fallback_text = (
                            fallback_chunks[idx].text
                            if idx < len(fallback_chunks)
                            else chunk.text
                        )
                        fallback_kwargs: dict[str, Any] = {
                            "chat_id": int(chat_id),
                            "text": fallback_text,
                            "reply_parameters": reply_params,
                        }
                        if chunk_markup is not None:
                            fallback_kwargs["reply_markup"] = chunk_markup
                        sent = await self._bot.send_message(**fallback_kwargs)
                    else:
                        raise
                last_message_id = str(sent.message_id)

            assert last_message_id is not None
            duration_ms = (time.monotonic() - started) * 1000.0
            log_event(
                _LOGGER,
                logging.INFO,
                "telegram.api.send_message.succeeded",
                "Sent Telegram message",
                module="MOD-01",
                duration_ms=duration_ms,
                metadata={
                    "external_chat_id": chat_id,
                    "external_message_id": last_message_id,
                    "text_length": len(text),
                    "chunks": len(chunks),
                    "has_reply_markup": reply_markup is not None,
                },
            )
            return last_message_id
        except Exception as exc:
            duration_ms = (time.monotonic() - started) * 1000.0
            retryable, ambiguous_outcome = _classify_telegram_error(exc)
            api_error_code = getattr(exc, "retry_after", None) or getattr(
                getattr(exc, "response", None), "error_code", None
            )
            log_event(
                _LOGGER,
                logging.WARNING if retryable else logging.ERROR,
                "telegram.api.send_message.failed",
                f"Telegram send_message failed ({type(exc).__name__})",
                module="MOD-01",
                duration_ms=duration_ms,
                metadata={
                    "external_chat_id": chat_id,
                    "error_type": type(exc).__name__,
                    "retryable": retryable,
                    "ambiguous_outcome": ambiguous_outcome,
                    "api_error_code": str(api_error_code) if api_error_code is not None else None,
                },
                exc_info=True,
            )
            safe_msg = sanitize_user_error_message(
                f"Telegram send_message failed: {exc}",
                extra_secrets=extra_secrets,
                max_length=300,
            )
            raise ChannelDeliveryError(
                safe_msg,
                retryable=retryable,
                ambiguous_outcome=ambiguous_outcome,
            ) from None

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
        presentation: InteractionPresentation | None = None,
        content_format: ContentFormat = ContentFormat.MARKDOWN,
    ) -> str:
        """Synchronous wrapper callable cleanly from MOD-18 delivery worker threads."""
        ctx_task_id, ctx_trace_id, ctx_corr_id = get_log_context()

        async def _send_with_log_context() -> str:
            with log_context(
                task_id=ctx_task_id,
                trace_id=ctx_trace_id,
                correlation_id=ctx_corr_id,
            ):
                return await self.send_message_async(
                    chat_id=chat_id,
                    text=text,
                    reply_to_message_id=reply_to_message_id,
                    presentation=presentation,
                    content_format=content_format,
                )

        return str(self._run_sync(_send_with_log_context()))

    async def edit_message_async(
        self,
        *,
        chat_id: str,
        message_id: int,
        text: str,
        presentation: InteractionPresentation | None = None,
        content_format: ContentFormat = ContentFormat.MARKDOWN,
    ) -> bool:
        """Safely edit a Telegram message and update/clear its inline keyboard."""
        chunks = format_telegram_messages(text, content_format=content_format)
        first = chunks[0]
        reply_markup = build_inline_keyboard(presentation)
        edit_kwargs: dict[str, Any] = {
            "chat_id": int(chat_id),
            "message_id": int(message_id),
            "text": first.text,
            "reply_markup": reply_markup,
        }
        if first.parse_mode is not None:
            edit_kwargs["parse_mode"] = first.parse_mode
        try:
            await self._bot.edit_message_text(**edit_kwargs)
            return True
        except TelegramBadRequest as bad_req:
            err_lower = str(bad_req).lower()
            if any(marker in err_lower for marker in _BENIGN_EDIT_ERROR_MARKERS):
                return False
            if first.parse_mode is not None and is_telegram_parse_error(bad_req):
                plain = format_telegram_messages(text, content_format=ContentFormat.PLAIN_TEXT)[0]
                try:
                    await self._bot.edit_message_text(
                        chat_id=int(chat_id),
                        message_id=int(message_id),
                        text=plain.text,
                        reply_markup=reply_markup,
                    )
                    return True
                except Exception:
                    return False
            log_event(
                _LOGGER,
                logging.WARNING,
                "telegram.api.edit_message.failed",
                f"Telegram edit_message_text failed ({type(bad_req).__name__})",
                module="MOD-01",
                metadata={"external_chat_id": chat_id, "message_id": message_id},
            )
            return False
        except Exception as exc:
            log_event(
                _LOGGER,
                logging.WARNING,
                "telegram.api.edit_message.failed",
                f"Telegram edit_message_text failed ({type(exc).__name__})",
                module="MOD-01",
                metadata={"external_chat_id": chat_id, "message_id": message_id},
            )
            return False

    def edit_message(
        self,
        *,
        chat_id: str,
        message_id: int,
        text: str,
        presentation: InteractionPresentation | None = None,
        content_format: ContentFormat = ContentFormat.MARKDOWN,
    ) -> bool:
        """Synchronous wrapper for safe Telegram message edits."""
        ctx_task_id, ctx_trace_id, ctx_corr_id = get_log_context()

        async def _edit_with_log_context() -> bool:
            with log_context(
                task_id=ctx_task_id,
                trace_id=ctx_trace_id,
                correlation_id=ctx_corr_id,
            ):
                return await self.edit_message_async(
                    chat_id=chat_id,
                    message_id=message_id,
                    text=text,
                    presentation=presentation,
                    content_format=content_format,
                )

        return bool(self._run_sync(_edit_with_log_context()))

    async def answer_callback_async(
        self,
        *,
        callback_query_id: str,
        text: str | None = None,
        show_alert: bool = False,
    ) -> bool:
        """Acknowledge a Telegram ``callback_query`` cleanly, tolerating expired query IDs."""
        trimmed = text[:180] if isinstance(text, str) and text else None
        try:
            await self._bot.answer_callback_query(
                callback_query_id=callback_query_id,
                text=trimmed,
                show_alert=show_alert,
            )
            return True
        except TelegramBadRequest as bad_req:
            if any(marker in str(bad_req).lower() for marker in _BENIGN_CALLBACK_ACK_MARKERS):
                return False
            log_event(
                _LOGGER,
                logging.WARNING,
                "telegram.api.answer_callback.failed",
                f"Telegram answer_callback_query failed ({type(bad_req).__name__})",
                module="MOD-01",
                metadata={"callback_query_id": callback_query_id},
            )
            return False
        except Exception as exc:
            log_event(
                _LOGGER,
                logging.WARNING,
                "telegram.api.answer_callback.failed",
                f"Telegram answer_callback_query failed ({type(exc).__name__})",
                module="MOD-01",
                metadata={"callback_query_id": callback_query_id},
            )
            return False

    def answer_callback(
        self,
        *,
        callback_query_id: str,
        text: str | None = None,
        show_alert: bool = False,
    ) -> bool:
        """Synchronous wrapper for ``answer_callback_query``."""
        ctx_task_id, ctx_trace_id, ctx_corr_id = get_log_context()

        async def _ack_with_log_context() -> bool:
            with log_context(
                task_id=ctx_task_id,
                trace_id=ctx_trace_id,
                correlation_id=ctx_corr_id,
            ):
                return await self.answer_callback_async(
                    callback_query_id=callback_query_id,
                    text=text,
                    show_alert=show_alert,
                )

        return bool(self._run_sync(_ack_with_log_context()))


def build_aiogram_dispatcher(ingress_service: TelegramIngressService) -> Dispatcher:
    """Build an aiogram 3.x ``Dispatcher`` forwarding messages and callbacks into ``MOD-01``."""
    router = Router(name="orbi_telegram_ingress")

    async def _forward(update: Update) -> None:
        started = time.monotonic()
        corr_id = uuid4()
        trace_id = uuid4()
        with log_context(correlation_id=corr_id, trace_id=trace_id):
            log_event(
                _LOGGER,
                logging.DEBUG,
                "telegram.update.received",
                "Received Telegram polling update",
                module="MOD-01",
                trace_id=trace_id,
                correlation_id=corr_id,
                metadata={"update_id": update.update_id},
            )
            result = await asyncio.to_thread(
                ingress_service.handle_update,
                update,
                correlation_id=corr_id,
                trace_id=trace_id,
            )
            duration_ms = (time.monotonic() - started) * 1000.0
            log_event(
                _LOGGER,
                logging.INFO,
                "telegram.update.processed",
                "Processed Telegram polling update",
                module="MOD-01",
                task_id=result.task_id,
                trace_id=result.trace_id or trace_id,
                correlation_id=result.correlation_id,
                duration_ms=duration_ms,
                metadata={
                    "update_id": update.update_id,
                    "outcome": result.outcome.value,
                    "duplicate": result.duplicate_update,
                    "interaction_id": str(result.interaction_id) if result.interaction_id else None,
                },
            )

    @router.message()
    async def _on_message(message: Message, event_update: Update) -> None:
        await _forward(event_update)

    @router.edited_message()
    async def _on_edited_message(edited_message: Message, event_update: Update) -> None:
        await _forward(event_update)

    @router.channel_post()
    async def _on_channel_post(channel_post: Message, event_update: Update) -> None:
        await _forward(event_update)

    @router.edited_channel_post()
    async def _on_edited_channel_post(edited_channel_post: Message, event_update: Update) -> None:
        await _forward(event_update)

    @router.callback_query()
    async def _on_callback_query(callback_query: CallbackQuery, event_update: Update) -> None:
        await _forward(event_update)

    dispatcher = Dispatcher()
    dispatcher.include_router(router)
    return dispatcher
