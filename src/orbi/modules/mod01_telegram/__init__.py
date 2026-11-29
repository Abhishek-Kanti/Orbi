"""MOD-01: Telegram Channel Gateway, Identity Bindings, Formatting, and Opaque Callbacks."""

from orbi.modules.mod01_telegram.adapter import (
    AiogramTelegramSender,
    build_aiogram_dispatcher,
    build_inline_keyboard,
    resolve_telegram_bot_token,
    validate_telegram_bot,
)
from orbi.modules.mod01_telegram.bindings import (
    ChannelBindingRepository,
    bootstrap_initial_owner,
    default_clock_resource_for_tenant,
    default_notes_resource_for_user,
    provision_user_memory_curation_access,
    provision_user_memory_search_access,
)
from orbi.modules.mod01_telegram.callbacks import (
    TELEGRAM_CALLBACK_MAX_BYTES,
    CallbackActionKind,
    ParsedCallbackData,
    decode_callback_data,
    encode_option_callback,
    encode_page_callback,
)
from orbi.modules.mod01_telegram.formatting import (
    DEFAULT_TELEGRAM_CHUNK_LIMIT,
    TELEGRAM_MAX_MESSAGE_LENGTH,
    FormattedChunk,
    format_telegram_messages,
    is_telegram_parse_error,
    markdown_to_telegram_html,
    utf16_len,
    validate_telegram_html,
)
from orbi.modules.mod01_telegram.ingress import TelegramIngressService
from orbi.modules.mod01_telegram.models import (
    BindingStatus,
    ChannelBinding,
    IngressOutcome,
    OwnerBootstrapResult,
    TelegramIngressResult,
)

__all__ = [
    "AiogramTelegramSender",
    "BindingStatus",
    "CallbackActionKind",
    "ChannelBinding",
    "ChannelBindingRepository",
    "DEFAULT_TELEGRAM_CHUNK_LIMIT",
    "FormattedChunk",
    "IngressOutcome",
    "OwnerBootstrapResult",
    "ParsedCallbackData",
    "TELEGRAM_CALLBACK_MAX_BYTES",
    "TELEGRAM_MAX_MESSAGE_LENGTH",
    "TelegramIngressResult",
    "TelegramIngressService",
    "bootstrap_initial_owner",
    "build_aiogram_dispatcher",
    "build_inline_keyboard",
    "decode_callback_data",
    "default_clock_resource_for_tenant",
    "default_notes_resource_for_user",
    "encode_option_callback",
    "encode_page_callback",
    "format_telegram_messages",
    "is_telegram_parse_error",
    "markdown_to_telegram_html",
    "provision_user_memory_curation_access",
    "provision_user_memory_search_access",
    "resolve_telegram_bot_token",
    "utf16_len",
    "validate_telegram_bot",
    "validate_telegram_html",
]
