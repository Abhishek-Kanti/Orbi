"""MOD-01: Telegram Channel Gateway & Identity Bindings."""

from orbi.modules.mod01_telegram.adapter import (
    AiogramTelegramSender,
    build_aiogram_dispatcher,
    resolve_telegram_bot_token,
    validate_telegram_bot,
)
from orbi.modules.mod01_telegram.bindings import (
    ChannelBindingRepository,
    bootstrap_initial_owner,
    default_clock_resource_for_tenant,
    default_notes_resource_for_user,
    provision_user_memory_search_access,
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
    "ChannelBinding",
    "ChannelBindingRepository",
    "IngressOutcome",
    "OwnerBootstrapResult",
    "TelegramIngressResult",
    "TelegramIngressService",
    "bootstrap_initial_owner",
    "build_aiogram_dispatcher",
    "default_clock_resource_for_tenant",
    "default_notes_resource_for_user",
    "provision_user_memory_search_access",
    "resolve_telegram_bot_token",
    "validate_telegram_bot",
]
