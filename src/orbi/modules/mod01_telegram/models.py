"""MOD-01: Telegram channel gateway domain models and ingress outcomes."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID


class BindingStatus(StrEnum):
    """Lifecycle status of an external channel identity binding."""

    ACTIVE = "ACTIVE"
    SUSPENDED = "SUSPENDED"
    REVOKED = "REVOKED"


class IngressOutcome(StrEnum):
    """Deterministic processing outcomes for an incoming channel update."""

    ACCEPTED = "ACCEPTED"
    DUPLICATE_IGNORED = "DUPLICATE_IGNORED"
    REJECTED_CHAT_SCOPE = "REJECTED_CHAT_SCOPE"
    REJECTED_UNBOUND = "REJECTED_UNBOUND"
    REJECTED_UNAUTHORIZED = "REJECTED_UNAUTHORIZED"
    REJECTED_INVALID_PAYLOAD = "REJECTED_INVALID_PAYLOAD"
    AUTHZ_UNAVAILABLE = "AUTHZ_UNAVAILABLE"


@dataclass(frozen=True)
class ChannelBinding:
    """Persisted mapping ``(channel, external_user_id) -> (user_id, tenant_id)``."""

    binding_id: UUID
    tenant_id: UUID
    user_id: UUID
    channel: str
    external_user_id: str
    external_chat_id: str | None
    status: BindingStatus
    metadata: dict[str, Any]
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class TelegramIngressResult:
    """Normalized outcome returned after processing a Telegram ``Update``."""

    outcome: IngressOutcome
    update_id: int
    correlation_id: UUID
    trace_id: UUID | None = None
    external_user_id: str | None = None
    external_chat_id: str | None = None
    chat_type: str | None = None
    task_id: UUID | None = None
    interaction_id: UUID | None = None
    callback_query_id: str | None = None
    tenant_id: UUID | None = None
    user_id: UUID | None = None
    duplicate_update: bool = False
    reason: str | None = None


@dataclass(frozen=True)
class OwnerBootstrapResult:
    """Identifiers returned by idempotent initial owner & runtime bootstrap."""

    tenant_id: UUID
    owner_user_id: UUID
    owner_binding_id: UUID | None
    agent_id: str
    clock_resource_id: str
    notes_resource_id: str
    memory_resource_id: str | None = None
    browser_resource_id: str | None = None
    desktop_resource_id: str | None = None
