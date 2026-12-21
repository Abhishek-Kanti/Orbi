"""MOD-03: Channel-independent logical conversation store and attachment lifecycle (Stage A).

Owns authoritative conversational state in ``orbi_app`` strictly separated from:
- task-scoped LangGraph checkpoints (``langgraph_checkpoints``, ``thread_id == task_id``), and
- MOD-10 long-term persistent memory (``orbi_memory``).
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod03_tasks.errors import (
    ConversationAccessError,
    ConversationNotFoundError,
)
from orbi.security.canonical import validate_json_value

_LOGGER = logging.getLogger("orbi.mod03_tasks")

DEFAULT_CONVERSATION_KEY = "default"
_VALID_ROLES: frozenset[str] = frozenset({"user", "assistant", "tool"})

_CONVERSATION_COLUMNS = """
    conversation_id,
    tenant_id,
    owner_user_id,
    agent_id,
    conversation_key,
    title,
    status,
    last_turn_seq,
    last_msg_seq,
    summary_text,
    summarized_through_msg_seq,
    summarized_through_turn_seq,
    summary_version,
    summary_updated_at,
    summary_token_estimate,
    metadata,
    created_at,
    updated_at
"""

_ATTACHMENT_COLUMNS = """
    attachment_id,
    tenant_id,
    owner_user_id,
    agent_id,
    channel,
    external_session_id,
    conversation_id,
    attached_at,
    updated_at
"""

_MESSAGE_COLUMNS = """
    message_id,
    conversation_id,
    tenant_id,
    owner_user_id,
    task_id,
    turn_seq,
    msg_seq,
    role,
    content,
    tool_calls,
    tool_call_id,
    tool_name,
    provenance,
    source_channel,
    estimated_tokens,
    created_at
"""


class ConversationStatus(StrEnum):
    """Lifecycle status of a logical conversation."""

    ACTIVE = "ACTIVE"
    ARCHIVED = "ARCHIVED"


@dataclass(frozen=True)
class ConversationRecord:
    """Authoritative channel-independent logical conversation from ``orbi_app.conversations``."""

    conversation_id: UUID
    tenant_id: UUID
    owner_user_id: UUID
    agent_id: str
    conversation_key: str | None
    title: str
    status: ConversationStatus
    last_turn_seq: int
    last_msg_seq: int
    metadata: dict[str, Any]
    created_at: datetime
    updated_at: datetime
    summary_text: str | None = None
    summarized_through_msg_seq: int = 0
    summarized_through_turn_seq: int = 0
    summary_version: int = 0
    summary_updated_at: datetime | None = None
    summary_token_estimate: int = 0


@dataclass(frozen=True)
class ChannelAttachmentRecord:
    """Mapping from a channel-specific session to a logical conversation."""

    attachment_id: UUID
    tenant_id: UUID
    owner_user_id: UUID
    agent_id: str
    channel: str
    external_session_id: str
    conversation_id: UUID
    attached_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class ConversationMessageInput:
    """Input message appended as part of a completed conversational turn."""

    role: str
    content: str
    tool_calls: tuple[dict[str, Any], ...] = ()
    tool_call_id: str | None = None
    tool_name: str | None = None
    provenance: str | None = None
    estimated_tokens: int = 0

    def __post_init__(self) -> None:
        if self.role not in _VALID_ROLES:
            raise ValueError(f"Unsupported conversation message role: {self.role!r}")
        if self.role == "tool" and (not self.tool_call_id or not self.tool_call_id.strip()):
            raise ValueError("Conversation tool messages require a non-empty tool_call_id")
        if self.estimated_tokens < 0:
            raise ValueError("estimated_tokens must be >= 0")


@dataclass(frozen=True)
class ConversationMessageRecord:
    """Persisted message from a completed turn in ``orbi_app.conversation_messages``."""

    message_id: UUID
    conversation_id: UUID
    tenant_id: UUID
    owner_user_id: UUID
    task_id: UUID
    turn_seq: int
    msg_seq: int
    role: str
    content: str
    tool_calls: tuple[dict[str, Any], ...]
    tool_call_id: str | None
    tool_name: str | None
    provenance: str | None
    source_channel: str | None
    estimated_tokens: int
    created_at: datetime


@dataclass(frozen=True)
class ConversationContextSnapshot:
    """Recent persisted context loaded for MOD-04 assembly (Stage A recent + Stage B summary)."""

    conversation: ConversationRecord
    messages: tuple[ConversationMessageRecord, ...] = ()
    summary_text: str | None = None
    summarized_through_seq: int = 0
    summarized_through_turn_seq: int = 0
    summary_version: int = 0
    truncated_before_load: bool = False
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class UnsummarizedConversationStats:
    """Deterministic metrics over unsummarized turns used to trigger Stage B summarization."""

    conversation_id: UUID
    summary_version: int
    summarized_through_msg_seq: int
    summarized_through_turn_seq: int
    last_msg_seq: int
    last_turn_seq: int
    unsummarized_turns: int
    unsummarized_tokens: int
    target_through_msg_seq: int | None
    target_through_turn_seq: int | None


def _row_to_conversation(row: Mapping[str, Any]) -> ConversationRecord:
    return ConversationRecord(
        conversation_id=row["conversation_id"],
        tenant_id=row["tenant_id"],
        owner_user_id=row["owner_user_id"],
        agent_id=str(row["agent_id"]),
        conversation_key=(
            str(row["conversation_key"]) if row["conversation_key"] is not None else None
        ),
        title=str(row["title"] or ""),
        status=ConversationStatus(str(row["status"])),
        last_turn_seq=int(row["last_turn_seq"]),
        last_msg_seq=int(row["last_msg_seq"]),
        metadata=dict(row["metadata"] or {}),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        summary_text=(str(row["summary_text"]) if row.get("summary_text") is not None else None),
        summarized_through_msg_seq=int(row.get("summarized_through_msg_seq") or 0),
        summarized_through_turn_seq=int(row.get("summarized_through_turn_seq") or 0),
        summary_version=int(row.get("summary_version") or 0),
        summary_updated_at=row.get("summary_updated_at"),
        summary_token_estimate=int(row.get("summary_token_estimate") or 0),
    )


def _row_to_attachment(row: Mapping[str, Any]) -> ChannelAttachmentRecord:
    return ChannelAttachmentRecord(
        attachment_id=row["attachment_id"],
        tenant_id=row["tenant_id"],
        owner_user_id=row["owner_user_id"],
        agent_id=str(row["agent_id"]),
        channel=str(row["channel"]),
        external_session_id=str(row["external_session_id"]),
        conversation_id=row["conversation_id"],
        attached_at=row["attached_at"],
        updated_at=row["updated_at"],
    )


def _row_to_message(row: Mapping[str, Any]) -> ConversationMessageRecord:
    raw_calls = row["tool_calls"]
    tool_calls = (
        tuple(dict(item) for item in raw_calls if isinstance(item, Mapping))
        if isinstance(raw_calls, list)
        else ()
    )
    return ConversationMessageRecord(
        message_id=row["message_id"],
        conversation_id=row["conversation_id"],
        tenant_id=row["tenant_id"],
        owner_user_id=row["owner_user_id"],
        task_id=row["task_id"],
        turn_seq=int(row["turn_seq"]),
        msg_seq=int(row["msg_seq"]),
        role=str(row["role"]),
        content=str(row["content"] or ""),
        tool_calls=tool_calls,
        tool_call_id=(str(row["tool_call_id"]) if row["tool_call_id"] is not None else None),
        tool_name=(str(row["tool_name"]) if row["tool_name"] is not None else None),
        provenance=(str(row["provenance"]) if row["provenance"] is not None else None),
        source_channel=(
            str(row["source_channel"]) if row["source_channel"] is not None else None
        ),
        estimated_tokens=int(row["estimated_tokens"] or 0),
        created_at=row["created_at"],
    )


def _normalize_non_empty(value: str, field_name: str) -> str:
    cleaned = str(value).strip()
    if not cleaned:
        raise ValueError(f"{field_name} must be a non-empty string")
    return cleaned


class ConversationStore:
    """PostgreSQL-backed MOD-03 owner for channel-independent logical conversations."""

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def create_conversation(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        agent_id: str,
        title: str = "",
        conversation_key: str | None = None,
        metadata: Mapping[str, Any] | None = None,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> ConversationRecord:
        """Create a distinct logical conversation scoped to ``(tenant_id, owner_user_id, agent_id)``."""
        norm_agent = _normalize_non_empty(agent_id, "agent_id")
        norm_key = (
            _normalize_non_empty(conversation_key, "conversation_key")
            if conversation_key is not None
            else None
        )
        meta_dict = dict(metadata or {})
        validate_json_value(meta_dict, allow_floats=True)
        cid = uuid4()

        conn_cm = nullcontext(conn) if conn is not None else self._pools.app_connection()
        with conn_cm as active_conn:
            row = active_conn.execute(
                f"""
                INSERT INTO orbi_app.conversations (
                    conversation_id,
                    tenant_id,
                    owner_user_id,
                    agent_id,
                    conversation_key,
                    title,
                    status,
                    metadata
                )
                VALUES (%s, %s, %s, %s, %s, %s, 'ACTIVE', %s)
                RETURNING {_CONVERSATION_COLUMNS}
                """,
                (
                    cid,
                    tenant_id,
                    owner_user_id,
                    norm_agent,
                    norm_key,
                    str(title or "").strip(),
                    Jsonb(meta_dict),
                ),
            ).fetchone()
            assert row is not None
            return _row_to_conversation(row)

    def get_conversation(
        self,
        *,
        conversation_id: UUID,
        tenant_id: UUID,
        owner_user_id: UUID,
        agent_id: str | None = None,
        require_active: bool = False,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> ConversationRecord:
        """Fetch a logical conversation, failing closed on cross-tenant/user/agent access."""
        conn_cm = nullcontext(conn) if conn is not None else self._pools.app_connection()
        with conn_cm as active_conn:
            row = active_conn.execute(
                f"""
                SELECT {_CONVERSATION_COLUMNS}
                FROM orbi_app.conversations
                WHERE conversation_id = %s
                """,
                (conversation_id,),
            ).fetchone()
        if row is None:
            raise ConversationNotFoundError(f"Conversation {conversation_id} not found")
        record = _row_to_conversation(row)
        if record.tenant_id != tenant_id or record.owner_user_id != owner_user_id:
            raise ConversationAccessError(
                f"Actor is not authorized to access conversation {conversation_id}"
            )
        if agent_id is not None and record.agent_id != _normalize_non_empty(agent_id, "agent_id"):
            raise ConversationAccessError(
                f"Conversation {conversation_id} does not belong to agent {agent_id!r}"
            )
        if require_active and record.status != ConversationStatus.ACTIVE:
            raise ConversationAccessError(
                f"Conversation {conversation_id} is {record.status.value}, not ACTIVE"
            )
        return record

    def list_conversations(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        agent_id: str | None = None,
        include_archived: bool = False,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> list[ConversationRecord]:
        """List logical conversations owned strictly by ``(tenant_id, owner_user_id)``."""
        clauses = ["tenant_id = %s", "owner_user_id = %s"]
        params: list[Any] = [tenant_id, owner_user_id]
        if agent_id is not None:
            clauses.append("agent_id = %s")
            params.append(_normalize_non_empty(agent_id, "agent_id"))
        if not include_archived:
            clauses.append("status = 'ACTIVE'")
        where_sql = " AND ".join(clauses)
        conn_cm = nullcontext(conn) if conn is not None else self._pools.app_connection()
        with conn_cm as active_conn:
            rows = active_conn.execute(
                f"""
                SELECT {_CONVERSATION_COLUMNS}
                FROM orbi_app.conversations
                WHERE {where_sql}
                ORDER BY updated_at DESC, created_at DESC
                """,
                tuple(params),
            ).fetchall()
        return [_row_to_conversation(row) for row in rows]

    def get_or_create_default_conversation(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        agent_id: str,
        title: str = "Personal Assistant",
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> ConversationRecord:
        """Return or atomically create the user's default logical conversation for ``agent_id``."""
        norm_agent = _normalize_non_empty(agent_id, "agent_id")
        conn_cm = nullcontext(conn) if conn is not None else self._pools.app_connection()
        with conn_cm as active_conn:
            inserted = active_conn.execute(
                f"""
                INSERT INTO orbi_app.conversations (
                    conversation_id,
                    tenant_id,
                    owner_user_id,
                    agent_id,
                    conversation_key,
                    title,
                    status
                )
                VALUES (%s, %s, %s, %s, %s, %s, 'ACTIVE')
                ON CONFLICT (tenant_id, owner_user_id, agent_id, conversation_key)
                WHERE status = 'ACTIVE' AND conversation_key IS NOT NULL
                DO NOTHING
                RETURNING {_CONVERSATION_COLUMNS}
                """,
                (
                    uuid4(),
                    tenant_id,
                    owner_user_id,
                    norm_agent,
                    DEFAULT_CONVERSATION_KEY,
                    str(title or "Personal Assistant").strip(),
                ),
            ).fetchone()
            if inserted is not None:
                return _row_to_conversation(inserted)

            existing = active_conn.execute(
                f"""
                SELECT {_CONVERSATION_COLUMNS}
                FROM orbi_app.conversations
                WHERE tenant_id = %s
                  AND owner_user_id = %s
                  AND agent_id = %s
                  AND conversation_key = %s
                  AND status = 'ACTIVE'
                """,
                (tenant_id, owner_user_id, norm_agent, DEFAULT_CONVERSATION_KEY),
            ).fetchone()
            assert existing is not None
            return _row_to_conversation(existing)

    def attach_channel_session(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        agent_id: str,
        channel: str,
        external_session_id: str,
        conversation_id: UUID,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> ChannelAttachmentRecord:
        """Attach or re-attach a channel session to an authorized ACTIVE logical conversation."""
        norm_agent = _normalize_non_empty(agent_id, "agent_id")
        norm_channel = _normalize_non_empty(channel, "channel").lower()
        norm_session = _normalize_non_empty(external_session_id, "external_session_id")

        conn_cm = nullcontext(conn) if conn is not None else self._pools.app_connection()
        with conn_cm as active_conn:
            # Fail-closed validation that conversation belongs to (tenant_id, owner_user_id, agent_id).
            self.get_conversation(
                conversation_id=conversation_id,
                tenant_id=tenant_id,
                owner_user_id=owner_user_id,
                agent_id=norm_agent,
                require_active=True,
                conn=active_conn,
            )
            row = active_conn.execute(
                f"""
                INSERT INTO orbi_app.conversation_channel_attachments (
                    attachment_id,
                    tenant_id,
                    owner_user_id,
                    agent_id,
                    channel,
                    external_session_id,
                    conversation_id
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, owner_user_id, agent_id, channel, external_session_id)
                DO UPDATE SET
                    conversation_id = EXCLUDED.conversation_id,
                    updated_at = now()
                RETURNING {_ATTACHMENT_COLUMNS}
                """,
                (
                    uuid4(),
                    tenant_id,
                    owner_user_id,
                    norm_agent,
                    norm_channel,
                    norm_session,
                    conversation_id,
                ),
            ).fetchone()
            assert row is not None
            return _row_to_attachment(row)

    def get_channel_attachment(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        agent_id: str,
        channel: str,
        external_session_id: str,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> ChannelAttachmentRecord | None:
        """Look up the logical conversation attached to a channel session, if any."""
        norm_agent = _normalize_non_empty(agent_id, "agent_id")
        norm_channel = _normalize_non_empty(channel, "channel").lower()
        norm_session = _normalize_non_empty(external_session_id, "external_session_id")
        conn_cm = nullcontext(conn) if conn is not None else self._pools.app_connection()
        with conn_cm as active_conn:
            row = active_conn.execute(
                f"""
                SELECT {_ATTACHMENT_COLUMNS}
                FROM orbi_app.conversation_channel_attachments
                WHERE tenant_id = %s
                  AND owner_user_id = %s
                  AND agent_id = %s
                  AND channel = %s
                  AND external_session_id = %s
                """,
                (tenant_id, owner_user_id, norm_agent, norm_channel, norm_session),
            ).fetchone()
        return _row_to_attachment(row) if row is not None else None

    def resolve_conversation_for_channel(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        agent_id: str,
        channel: str,
        external_session_id: str,
        explicit_conversation_id: UUID | None = None,
        auto_attach_default: bool = True,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> ConversationRecord:
        """Resolve a channel session to its logical conversation without coupling identity to channel IDs.

        Resolution order:
        1. Explicit ``explicit_conversation_id`` (validated fail-closed for ownership & ACTIVE status;
           updates channel attachment to that conversation).
        2. Existing channel attachment pointing to an ACTIVE conversation owned by the caller.
        3. User's default logical conversation (``conversation_key='default'``) when
           ``auto_attach_default=True``, attaching the channel session so Telegram/voice/web/desktop
           share continuity by default while still allowing explicit separate conversations.
        """
        norm_agent = _normalize_non_empty(agent_id, "agent_id")
        norm_channel = _normalize_non_empty(channel, "channel").lower()
        norm_session = _normalize_non_empty(external_session_id, "external_session_id")

        conn_cm = nullcontext(conn) if conn is not None else self._pools.app_connection()
        with conn_cm as active_conn:
            if explicit_conversation_id is not None:
                conv = self.get_conversation(
                    conversation_id=explicit_conversation_id,
                    tenant_id=tenant_id,
                    owner_user_id=owner_user_id,
                    agent_id=norm_agent,
                    require_active=True,
                    conn=active_conn,
                )
                self.attach_channel_session(
                    tenant_id=tenant_id,
                    owner_user_id=owner_user_id,
                    agent_id=norm_agent,
                    channel=norm_channel,
                    external_session_id=norm_session,
                    conversation_id=conv.conversation_id,
                    conn=active_conn,
                )
                return conv

            att = self.get_channel_attachment(
                tenant_id=tenant_id,
                owner_user_id=owner_user_id,
                agent_id=norm_agent,
                channel=norm_channel,
                external_session_id=norm_session,
                conn=active_conn,
            )
            if att is not None:
                try:
                    return self.get_conversation(
                        conversation_id=att.conversation_id,
                        tenant_id=tenant_id,
                        owner_user_id=owner_user_id,
                        agent_id=norm_agent,
                        require_active=True,
                        conn=active_conn,
                    )
                except (ConversationNotFoundError, ConversationAccessError):
                    # Attached conversation was archived/removed; fall through to default policy.
                    pass

            if not auto_attach_default:
                raise ConversationNotFoundError(
                    f"No active conversation attached for {norm_channel}:{norm_session}"
                )

            default_conv = self.get_or_create_default_conversation(
                tenant_id=tenant_id,
                owner_user_id=owner_user_id,
                agent_id=norm_agent,
                conn=active_conn,
            )
            self.attach_channel_session(
                tenant_id=tenant_id,
                owner_user_id=owner_user_id,
                agent_id=norm_agent,
                channel=norm_channel,
                external_session_id=norm_session,
                conversation_id=default_conv.conversation_id,
                conn=active_conn,
            )
            return default_conv

    def append_completed_turn(
        self,
        *,
        conversation_id: UUID,
        tenant_id: UUID,
        owner_user_id: UUID,
        task_id: UUID,
        messages: Sequence[ConversationMessageInput],
        source_channel: str | None = None,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> tuple[ConversationMessageRecord, ...]:
        """Atomically and idempotently persist messages for one COMPLETED task turn."""
        if not messages:
            return ()
        norm_channel = (
            str(source_channel).strip().lower()
            if source_channel is not None and str(source_channel).strip()
            else None
        )

        conn_cm = nullcontext(conn) if conn is not None else self._pools.app_connection()
        with conn_cm as active_conn:
            conv_row = active_conn.execute(
                f"""
                SELECT {_CONVERSATION_COLUMNS}
                FROM orbi_app.conversations
                WHERE conversation_id = %s
                FOR UPDATE
                """,
                (conversation_id,),
            ).fetchone()
            if conv_row is None:
                raise ConversationNotFoundError(f"Conversation {conversation_id} not found")
            conv = _row_to_conversation(conv_row)
            if conv.tenant_id != tenant_id or conv.owner_user_id != owner_user_id:
                raise ConversationAccessError(
                    f"Cannot append turn to conversation {conversation_id}: ownership mismatch"
                )
            if conv.status != ConversationStatus.ACTIVE:
                raise ConversationAccessError(
                    f"Cannot append turn to non-active conversation {conversation_id} ({conv.status.value})"
                )

            # Idempotent replay guard: never duplicate messages if the same task_id is already persisted.
            existing_rows = active_conn.execute(
                f"""
                SELECT {_MESSAGE_COLUMNS}
                FROM orbi_app.conversation_messages
                WHERE conversation_id = %s AND task_id = %s
                ORDER BY msg_seq ASC
                """,
                (conversation_id, task_id),
            ).fetchall()
            if existing_rows:
                return tuple(_row_to_message(r) for r in existing_rows)

            next_turn_seq = conv.last_turn_seq + 1
            cur_msg_seq = conv.last_msg_seq
            persisted: list[ConversationMessageRecord] = []
            for msg in messages:
                cur_msg_seq += 1
                tool_calls_list = [dict(tc) for tc in msg.tool_calls]
                validate_json_value(tool_calls_list, allow_floats=True)
                inserted = active_conn.execute(
                    f"""
                    INSERT INTO orbi_app.conversation_messages (
                        message_id,
                        conversation_id,
                        tenant_id,
                        owner_user_id,
                        task_id,
                        turn_seq,
                        msg_seq,
                        role,
                        content,
                        tool_calls,
                        tool_call_id,
                        tool_name,
                        provenance,
                        source_channel,
                        estimated_tokens
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING {_MESSAGE_COLUMNS}
                    """,
                    (
                        uuid4(),
                        conversation_id,
                        tenant_id,
                        owner_user_id,
                        task_id,
                        next_turn_seq,
                        cur_msg_seq,
                        msg.role,
                        msg.content,
                        Jsonb(tool_calls_list),
                        msg.tool_call_id,
                        msg.tool_name,
                        msg.provenance,
                        norm_channel,
                        int(msg.estimated_tokens),
                    ),
                ).fetchone()
                assert inserted is not None
                persisted.append(_row_to_message(inserted))

            active_conn.execute(
                """
                UPDATE orbi_app.conversations
                SET last_turn_seq = %s,
                    last_msg_seq = %s,
                    updated_at = now()
                WHERE conversation_id = %s
                """,
                (next_turn_seq, cur_msg_seq, conversation_id),
            )

        log_event(
            _LOGGER,
            logging.INFO,
            "conversation.turn.persisted",
            f"Persisted completed turn {next_turn_seq} to conversation",
            module="MOD-03",
            task_id=task_id,
            metadata={
                "conversation_id": str(conversation_id),
                "turn_seq": next_turn_seq,
                "message_count": len(persisted),
                "total_estimated_tokens": sum(m.estimated_tokens for m in persisted),
                "source_channel": norm_channel,
            },
        )
        return tuple(persisted)

    def compute_unsummarized_stats(
        self,
        *,
        conversation_id: UUID,
        tenant_id: UUID,
        owner_user_id: UUID,
        keep_recent_turns: int = 2,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> UnsummarizedConversationStats:
        """Compute unsummarized turn/token totals and candidate rolling summary boundary."""
        keep_n = max(1, int(keep_recent_turns))
        conn_cm = nullcontext(conn) if conn is not None else self._pools.app_connection()
        with conn_cm as active_conn:
            conv = self.get_conversation(
                conversation_id=conversation_id,
                tenant_id=tenant_id,
                owner_user_id=owner_user_id,
                require_active=False,
                conn=active_conn,
            )
            turn_rows = active_conn.execute(
                """
                SELECT
                    turn_seq,
                    MAX(msg_seq) AS max_msg_seq,
                    COALESCE(SUM(estimated_tokens), 0) AS turn_tokens
                FROM orbi_app.conversation_messages
                WHERE conversation_id = %s
                  AND tenant_id = %s
                  AND owner_user_id = %s
                  AND msg_seq > %s
                GROUP BY turn_seq
                ORDER BY turn_seq ASC
                """,
                (conversation_id, tenant_id, owner_user_id, conv.summarized_through_msg_seq),
            ).fetchall()

        unsummarized_turns = len(turn_rows)
        unsummarized_tokens = sum(int(r["turn_tokens"] or 0) for r in turn_rows)
        target_msg_seq: int | None = None
        target_turn_seq: int | None = None
        if unsummarized_turns > keep_n:
            cutoff_row = turn_rows[unsummarized_turns - keep_n - 1]
            target_msg_seq = int(cutoff_row["max_msg_seq"])
            target_turn_seq = int(cutoff_row["turn_seq"])

        return UnsummarizedConversationStats(
            conversation_id=conversation_id,
            summary_version=conv.summary_version,
            summarized_through_msg_seq=conv.summarized_through_msg_seq,
            summarized_through_turn_seq=conv.summarized_through_turn_seq,
            last_msg_seq=conv.last_msg_seq,
            last_turn_seq=conv.last_turn_seq,
            unsummarized_turns=unsummarized_turns,
            unsummarized_tokens=unsummarized_tokens,
            target_through_msg_seq=target_msg_seq,
            target_through_turn_seq=target_turn_seq,
        )

    def load_recent_context(
        self,
        *,
        conversation_id: UUID,
        tenant_id: UUID,
        owner_user_id: UUID,
        agent_id: str | None = None,
        token_budget_hint: int | None = None,
        max_rows_cap: int = 500,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> ConversationContextSnapshot:
        """Load unsummarized recent completed messages + current rolling Stage B summary.

        When a valid Stage B summary exists (``summary_version > 0``, ``summary_text`` non-empty,
        ``summarized_through_msg_seq > 0``), fetches ONLY messages strictly after
        ``summarized_through_msg_seq`` so summarized content is never duplicated in raw history.
        When no valid summary exists, preserves exact Stage A recent-history loading.
        """
        if max_rows_cap < 1:
            raise ValueError("max_rows_cap must be >= 1")

        conn_cm = nullcontext(conn) if conn is not None else self._pools.app_connection()
        with conn_cm as active_conn:
            conv = self.get_conversation(
                conversation_id=conversation_id,
                tenant_id=tenant_id,
                owner_user_id=owner_user_id,
                agent_id=agent_id,
                require_active=False,
                conn=active_conn,
            )
            has_valid_summary = bool(
                conv.summary_version > 0
                and conv.summarized_through_msg_seq > 0
                and conv.summary_text
                and conv.summary_text.strip()
            )
            min_msg_seq = conv.summarized_through_msg_seq if has_valid_summary else 0
            rows = active_conn.execute(
                f"""
                SELECT {_MESSAGE_COLUMNS}
                FROM orbi_app.conversation_messages
                WHERE conversation_id = %s
                  AND tenant_id = %s
                  AND owner_user_id = %s
                  AND msg_seq > %s
                ORDER BY msg_seq DESC
                LIMIT %s
                """,
                (conversation_id, tenant_id, owner_user_id, min_msg_seq, int(max_rows_cap) + 1),
            ).fetchall()

        hit_row_cap = len(rows) > max_rows_cap
        if hit_row_cap:
            rows = rows[:max_rows_cap]

        records_desc = [_row_to_message(r) for r in rows]

        # If we hit the defensive row cap, drop any incomplete oldest turn_seq fragment so
        # we never return a half-turn with orphaned tool messages.
        if hit_row_cap and records_desc:
            oldest_turn_seq = records_desc[-1].turn_seq
            if len({m.turn_seq for m in records_desc}) > 1:
                records_desc = [m for m in records_desc if m.turn_seq != oldest_turn_seq]

        # When a token_budget_hint is supplied, include complete turns from newest backward until
        # we comfortably exceed the hint (headroom for exact MOD-04 packing) while keeping full turns.
        if token_budget_hint is not None and token_budget_hint > 0 and records_desc:
            target_tokens = int(token_budget_hint) + max(512, int(token_budget_hint) // 2)
            turns_desc: list[list[ConversationMessageRecord]] = []
            current_turn: list[ConversationMessageRecord] = []
            current_turn_seq: int | None = None
            for rec in records_desc:
                if current_turn_seq is None or rec.turn_seq == current_turn_seq:
                    current_turn.append(rec)
                    current_turn_seq = rec.turn_seq
                else:
                    turns_desc.append(current_turn)
                    current_turn = [rec]
                    current_turn_seq = rec.turn_seq
            if current_turn:
                turns_desc.append(current_turn)

            selected_desc: list[ConversationMessageRecord] = []
            acc_tokens = 0
            truncated_by_hint = False
            for idx, turn_msgs in enumerate(turns_desc):
                turn_toks = sum(max(1, m.estimated_tokens) for m in turn_msgs)
                if idx == 0 or acc_tokens < target_tokens:
                    selected_desc.extend(turn_msgs)
                    acc_tokens += turn_toks
                else:
                    truncated_by_hint = True
                    break
            records_desc = selected_desc
            hit_row_cap = hit_row_cap or truncated_by_hint

        records_asc = tuple(reversed(records_desc))
        return ConversationContextSnapshot(
            conversation=conv,
            messages=records_asc,
            summary_text=conv.summary_text if has_valid_summary else None,
            summarized_through_seq=conv.summarized_through_msg_seq if has_valid_summary else 0,
            summarized_through_turn_seq=(
                conv.summarized_through_turn_seq if has_valid_summary else 0
            ),
            summary_version=conv.summary_version if has_valid_summary else 0,
            truncated_before_load=hit_row_cap,
        )
