"""MOD-18: Built-in local channel sender for CLI and local HTTP chat delivery."""

from __future__ import annotations

from uuid import uuid4

from orbi.modules.mod18_delivery.models import ContentFormat, InteractionPresentation


class LocalChannelSender:
    """In-process ``ChannelSenderPort`` for owner-scoped local chat sessions.

    MOD-18 persists every delivered message in ``orbi_app.delivery_receipts``
    (with ``channel='local'`` and ``external_chat_id=<session_id>``). The local
    HTTP API and ``orbi chat`` CLI read those durable receipts directly, keeping
    MOD-18 as the single outbound delivery pipeline with zero parallel store.
    """

    channel_name = "local"
    supports_interactive_choices = True

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
        presentation: InteractionPresentation | None = None,
        content_format: ContentFormat = ContentFormat.PLAIN_TEXT,
    ) -> str:
        """Accept a local outbound delivery and return a durable unique local message ID."""
        clean_chat = str(chat_id or "").strip()
        if not clean_chat:
            raise ValueError("Local delivery chat_id must be non-empty")
        return f"local-{uuid4().hex}"
