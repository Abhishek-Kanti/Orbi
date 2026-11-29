"""Stage A: Channel-independent logical conversations, channel attachments, and completed turn messages.

Revision ID: 0013_conversation_context
Revises: 0012_verification_foundation
Create Date: 2026-11-30 00:35:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0013_conversation_context"
down_revision: Union[str, Sequence[str], None] = "0012_verification_foundation"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Create channel-independent conversation tables and nullable tasks.conversation_id FK."""
    # 1. Logical conversations scoped to (tenant_id, owner_user_id, agent_id), independent of channels.
    op.execute(
        """
        CREATE TABLE orbi_app.conversations (
            conversation_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            owner_user_id UUID NOT NULL REFERENCES orbi_app.users(user_id),
            agent_id TEXT NOT NULL CHECK (char_length(btrim(agent_id)) > 0),
            conversation_key TEXT CHECK (
                conversation_key IS NULL OR char_length(btrim(conversation_key)) > 0
            ),
            title TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (
                status IN ('ACTIVE', 'ARCHIVED')
            ),
            last_turn_seq BIGINT NOT NULL DEFAULT 0 CHECK (last_turn_seq >= 0),
            last_msg_seq BIGINT NOT NULL DEFAULT 0 CHECK (last_msg_seq >= 0),
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(metadata) = 'object'
            ),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )

    op.execute(
        """
        CREATE UNIQUE INDEX uq_conversations_active_key
            ON orbi_app.conversations (tenant_id, owner_user_id, agent_id, conversation_key)
            WHERE status = 'ACTIVE' AND conversation_key IS NOT NULL
        """
    )

    op.execute(
        """
        CREATE INDEX idx_conversations_owner_updated
            ON orbi_app.conversations (tenant_id, owner_user_id, agent_id, updated_at DESC)
        """
    )

    # 2. Channel session -> logical conversation attachments (Telegram, voice, web, desktop, etc.).
    op.execute(
        """
        CREATE TABLE orbi_app.conversation_channel_attachments (
            attachment_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            owner_user_id UUID NOT NULL REFERENCES orbi_app.users(user_id),
            agent_id TEXT NOT NULL CHECK (char_length(btrim(agent_id)) > 0),
            channel TEXT NOT NULL CHECK (char_length(btrim(channel)) > 0),
            external_session_id TEXT NOT NULL CHECK (char_length(btrim(external_session_id)) > 0),
            conversation_id UUID NOT NULL
                REFERENCES orbi_app.conversations(conversation_id) ON DELETE CASCADE,
            attached_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (tenant_id, owner_user_id, agent_id, channel, external_session_id)
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_conversation_attachments_conversation
            ON orbi_app.conversation_channel_attachments (conversation_id)
        """
    )

    # 3. Completed conversational turns (atomic turn_seq groups, chronological msg_seq).
    op.execute(
        """
        CREATE TABLE orbi_app.conversation_messages (
            message_id UUID PRIMARY KEY,
            conversation_id UUID NOT NULL
                REFERENCES orbi_app.conversations(conversation_id) ON DELETE CASCADE,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            owner_user_id UUID NOT NULL REFERENCES orbi_app.users(user_id),
            task_id UUID NOT NULL REFERENCES orbi_app.tasks(task_id),
            turn_seq BIGINT NOT NULL CHECK (turn_seq >= 1),
            msg_seq BIGINT NOT NULL CHECK (msg_seq >= 1),
            role TEXT NOT NULL CHECK (role IN ('user', 'assistant', 'tool')),
            content TEXT NOT NULL DEFAULT '',
            tool_calls JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (
                jsonb_typeof(tool_calls) = 'array'
            ),
            tool_call_id TEXT,
            tool_name TEXT,
            provenance TEXT,
            source_channel TEXT,
            estimated_tokens INTEGER NOT NULL DEFAULT 0 CHECK (estimated_tokens >= 0),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (conversation_id, msg_seq),
            CHECK (
                role <> 'tool'
                OR (tool_call_id IS NOT NULL AND char_length(btrim(tool_call_id)) > 0)
            )
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_conversation_messages_conv_turn
            ON orbi_app.conversation_messages (conversation_id, turn_seq DESC, msg_seq ASC)
        """
    )

    op.execute(
        """
        CREATE INDEX idx_conversation_messages_conv_task
            ON orbi_app.conversation_messages (conversation_id, task_id)
        """
    )

    # 4. Nullable conversation linkage on MOD-03 tasks (NULL when conversation memory is disabled).
    op.execute(
        """
        ALTER TABLE orbi_app.tasks
            ADD COLUMN conversation_id UUID
                REFERENCES orbi_app.conversations(conversation_id)
        """
    )

    op.execute(
        """
        CREATE INDEX idx_tasks_conversation_created
            ON orbi_app.tasks (conversation_id, created_at DESC)
            WHERE conversation_id IS NOT NULL
        """
    )


def downgrade() -> None:
    """Revert Stage A conversation context tables and tasks.conversation_id column."""
    op.execute("DROP INDEX IF EXISTS orbi_app.idx_tasks_conversation_created")
    op.execute("ALTER TABLE orbi_app.tasks DROP COLUMN IF EXISTS conversation_id")

    op.execute("DROP INDEX IF EXISTS orbi_app.idx_conversation_messages_conv_task")
    op.execute("DROP INDEX IF EXISTS orbi_app.idx_conversation_messages_conv_turn")
    op.execute("DROP TABLE IF EXISTS orbi_app.conversation_messages")

    op.execute("DROP INDEX IF EXISTS orbi_app.idx_conversation_attachments_conversation")
    op.execute("DROP TABLE IF EXISTS orbi_app.conversation_channel_attachments")

    op.execute("DROP INDEX IF EXISTS orbi_app.idx_conversations_owner_updated")
    op.execute("DROP INDEX IF EXISTS orbi_app.uq_conversations_active_key")
    op.execute("DROP TABLE IF EXISTS orbi_app.conversations")
