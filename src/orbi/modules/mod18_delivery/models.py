"""MOD-18: Result & Delivery Manager domain models and channel sender protocol."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol
from uuid import UUID


class DeliveryStatus(StrEnum):
    """Lifecycle states of ``orbi_app.delivery_receipts``."""

    PENDING = "PENDING"
    DISPATCHING = "DISPATCHING"
    SENT = "SENT"
    UNKNOWN_OUTCOME = "UNKNOWN_OUTCOME"
    FAILED = "FAILED"


@dataclass(frozen=True)
class DeliveryReceipt:
    """Durable channel delivery record keyed by ``(outbox_event_id, channel)``."""

    delivery_id: UUID
    outbox_event_id: UUID
    task_id: UUID
    tenant_id: UUID
    user_id: UUID
    channel: str
    external_chat_id: str
    status: DeliveryStatus
    attempt_count: int
    external_message_id: str | None
    rendered_text: str
    last_error: str | None
    dispatched_at: datetime | None
    sent_at: datetime | None
    created_at: datetime
    updated_at: datetime
    trace_id: UUID | None = None
    correlation_id: UUID | None = None


class ChannelDeliveryError(RuntimeError):
    """Raised by a ``ChannelSenderPort`` when outbound delivery fails.

    ``retryable=True`` indicates a pre-commit/rejected failure that is safe to retry.
    ``ambiguous_outcome=True`` indicates a post-send or transport-drop failure where the
    channel may have accepted the message; MOD-18 transitions the receipt to
    ``UNKNOWN_OUTCOME`` and suppresses automatic retry to prevent duplicate messages.
    """

    def __init__(
        self,
        message: str,
        *,
        retryable: bool = True,
        ambiguous_outcome: bool = False,
    ) -> None:
        super().__init__(message)
        self.retryable = bool(retryable)
        self.ambiguous_outcome = bool(ambiguous_outcome)


class ChannelSenderPort(Protocol):
    """Outbound channel delivery adapter interface consumed by MOD-18."""

    @property
    def channel_name(self) -> str:
        """Channel identifier matching ``orbi_app.delivery_receipts.channel``."""
        ...

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
    ) -> str:
        """Send rendered message and return channel-specific message identifier."""
        ...
