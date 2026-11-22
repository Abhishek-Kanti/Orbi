"""MOD-01 channel bindings/ingress deduplication and MOD-18 delivery receipts.

Revision ID: 0005_channels_and_deliveries
Revises: 0004_task_manager_and_approvals
Create Date: 2026-11-20 01:25:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0005_channels_and_deliveries"
down_revision: Union[str, Sequence[str], None] = "0004_task_manager_and_approvals"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Create channel_bindings, channel_ingress_events, and delivery_receipts in orbi_app."""
    op.execute(
        """
        CREATE TABLE orbi_app.channel_bindings (
            binding_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE CASCADE,
            user_id UUID NOT NULL REFERENCES orbi_app.users(user_id) ON DELETE CASCADE,
            channel TEXT NOT NULL CHECK (channel IN ('telegram')),
            external_user_id TEXT NOT NULL,
            external_chat_id TEXT,
            status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (
                status IN ('ACTIVE', 'SUSPENDED', 'REVOKED')
            ),
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(metadata) = 'object'
            ),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (channel, external_user_id)
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_channel_bindings_user_channel_status
            ON orbi_app.channel_bindings (user_id, channel, status)
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_app.channel_ingress_events (
            ingress_event_id UUID PRIMARY KEY,
            channel TEXT NOT NULL CHECK (channel IN ('telegram')),
            external_update_id TEXT NOT NULL,
            external_user_id TEXT,
            external_chat_id TEXT,
            chat_type TEXT,
            outcome TEXT NOT NULL CHECK (
                outcome IN (
                    'ACCEPTED',
                    'REJECTED_CHAT_SCOPE',
                    'REJECTED_UNBOUND',
                    'REJECTED_UNAUTHORIZED',
                    'REJECTED_INVALID_PAYLOAD',
                    'AUTHZ_UNAVAILABLE'
                )
            ),
            task_id UUID REFERENCES orbi_app.tasks(task_id) ON DELETE SET NULL,
            tenant_id UUID REFERENCES orbi_app.tenants(tenant_id) ON DELETE SET NULL,
            user_id UUID REFERENCES orbi_app.users(user_id) ON DELETE SET NULL,
            correlation_id UUID NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (channel, external_update_id)
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_channel_ingress_events_created
            ON orbi_app.channel_ingress_events (channel, created_at DESC)
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_app.delivery_receipts (
            delivery_id UUID PRIMARY KEY,
            outbox_event_id UUID NOT NULL REFERENCES orbi_app.task_lifecycle_outbox(event_id) ON DELETE CASCADE,
            task_id UUID NOT NULL REFERENCES orbi_app.tasks(task_id) ON DELETE CASCADE,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            user_id UUID NOT NULL REFERENCES orbi_app.users(user_id),
            channel TEXT NOT NULL CHECK (channel IN ('telegram')),
            external_chat_id TEXT NOT NULL,
            status TEXT NOT NULL CHECK (
                status IN ('PENDING', 'DISPATCHING', 'SENT', 'UNKNOWN_OUTCOME', 'FAILED')
            ),
            attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
            external_message_id TEXT,
            rendered_text TEXT NOT NULL,
            last_error TEXT,
            dispatched_at TIMESTAMPTZ,
            sent_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (outbox_event_id, channel)
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_delivery_receipts_task_status
            ON orbi_app.delivery_receipts (task_id, status, created_at)
        """
    )


def downgrade() -> None:
    """Drop delivery_receipts, channel_ingress_events, and channel_bindings."""
    op.execute("DROP TABLE IF EXISTS orbi_app.delivery_receipts")
    op.execute("DROP TABLE IF EXISTS orbi_app.channel_ingress_events")
    op.execute("DROP TABLE IF EXISTS orbi_app.channel_bindings")
