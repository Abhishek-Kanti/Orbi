"""MOD-01: aiogram 3.x Telegram Bot adapter, outbound sender, and token helpers."""

from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import Any
from uuid import uuid4

from aiogram import Bot, Dispatcher, Router
from aiogram.exceptions import (
    TelegramAPIError,
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramNetworkError,
    TelegramNotFound,
    TelegramRetryAfter,
    TelegramServerError,
    TelegramUnauthorizedError,
)
from aiogram.types import Message, ReplyParameters, Update

from orbi.config import OrbiSettings
from orbi.logging_config import get_log_context, log_context, log_event, register_log_secrets
from orbi.modules.mod01_telegram.ingress import TelegramIngressService
from orbi.modules.mod15_audit import sanitize_user_error_message
from orbi.modules.mod18_delivery import ChannelDeliveryError

_LOGGER = logging.getLogger("orbi.mod01_telegram")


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


def _classify_telegram_error(exc: Exception) -> tuple[bool, bool]:
    """Return ``(retryable, ambiguous_outcome)`` for an aiogram Telegram exception.

    Rule: classify as ``ambiguous_outcome=True`` (``UNKNOWN_OUTCOME``) whenever
    acceptance by Telegram cannot be ruled out.
    - Explicit ``TelegramRetryAfter`` (429 rate-limit before dispatch) and explicit 4xx
      client rejections (``TelegramUnauthorizedError``, ``TelegramForbiddenError``,
      ``TelegramBadRequest``, ``TelegramNotFound``) prove non-acceptance.
    - ``TelegramServerError`` (5xx), ``TelegramNetworkError``, ``TimeoutError``, or any
      other ``TelegramAPIError`` / transport exception after transmission cannot prove
      that Telegram did not accept and deliver the message, so they are classified as
      ``(retryable=False, ambiguous_outcome=True)``.
    """
    if isinstance(exc, TelegramRetryAfter):
        # Explicit HTTP 429 rate-limit rejection: message was not accepted and is safe to retry.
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
        # Explicit HTTP 4xx rejection: message was not accepted and is terminal.
        return False, False
    # 5xx (TelegramServerError), network drops (TelegramNetworkError), timeouts, or other errors:
    # acceptance cannot be ruled out and sendMessage has no idempotency key.
    return False, True


class AiogramTelegramSender:
    """Outbound ``ChannelSenderPort`` sending replies strictly via backend aiogram ``Bot``."""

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

    async def send_message_async(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
    ) -> str:
        """Send a Telegram message asynchronously via aiogram and redact any failure strings."""
        extra_secrets = (self._bot_token,) if self._bot_token else ()
        if extra_secrets:
            register_log_secrets(extra_secrets)
        started = time.monotonic()
        try:
            reply_params = (
                ReplyParameters(
                    message_id=reply_to_message_id,
                    allow_sending_without_reply=True,
                )
                if reply_to_message_id is not None
                else None
            )
            sent = await self._bot.send_message(
                chat_id=int(chat_id),
                text=text,
                reply_parameters=reply_params,
            )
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
                    "external_message_id": str(sent.message_id),
                    "text_length": len(text),
                },
            )
            return str(sent.message_id)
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
                )

        coro = _send_with_log_context()
        if self._loop is not None and self._loop.is_running():
            future = asyncio.run_coroutine_threadsafe(coro, self._loop)
            return future.result(timeout=self._timeout_seconds)
        return asyncio.run(coro)


def build_aiogram_dispatcher(ingress_service: TelegramIngressService) -> Dispatcher:
    """Build an aiogram 3.x ``Dispatcher`` forwarding Telegram updates into ``MOD-01``."""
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

    dispatcher = Dispatcher()
    dispatcher.include_router(router)
    return dispatcher
