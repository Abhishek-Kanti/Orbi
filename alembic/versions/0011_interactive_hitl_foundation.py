"""M7 Stage 1: Interactive HITL delivery outbox, interaction-linked receipts, and callback ingress.

Revision ID: 0011_interactive_hitl
Revises: 0010_memory_extraction
Create Date: 2026-11-24 20:40:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0011_interactive_hitl"
down_revision: Union[str, Sequence[str], None] = "0010_memory_extraction"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Add DELIVER_INTERACTION_PROMPT outbox event and interaction_id tracking columns."""
    # 1. Extend orbi_app.task_lifecycle_outbox event_type CHECK to include DELIVER_INTERACTION_PROMPT.
    op.execute(
        """
        ALTER TABLE orbi_app.task_lifecycle_outbox
            DROP CONSTRAINT IF EXISTS task_lifecycle_outbox_event_type_check
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_app.task_lifecycle_outbox
            ADD CONSTRAINT task_lifecycle_outbox_event_type_check CHECK (
                event_type IN (
                    'SUSPENDED_WAITING_FOR_USER',
                    'DELIVER_INTERACTION_PROMPT',
                    'RESUME_TASK',
                    'MEMORY_CLARIFICATION_DECIDED',
                    'MEMORY_EXTRACTION_REQUESTED',
                    'TASK_COMPLETED',
                    'TASK_FAILED',
                    'TASK_CANCELLED',
                    'TASK_EXPIRED'
                )
            )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX uq_task_lifecycle_outbox_deliver_interaction_once
            ON orbi_app.task_lifecycle_outbox (task_id, execution_id, interaction_id)
            WHERE event_type = 'DELIVER_INTERACTION_PROMPT' AND interaction_id IS NOT NULL
        """
    )

    # 2. Link delivery_receipts to interaction_requests for safe post-resolution message editing.
    op.execute(
        """
        ALTER TABLE orbi_app.delivery_receipts
            ADD COLUMN interaction_id UUID
                REFERENCES orbi_app.interaction_requests(interaction_id) ON DELETE SET NULL
        """
    )
    op.execute(
        """
        CREATE INDEX idx_delivery_receipts_interaction_channel
            ON orbi_app.delivery_receipts (interaction_id, channel, created_at DESC)
            WHERE interaction_id IS NOT NULL
        """
    )

    # 3. Link channel_ingress_events to interaction_requests for callback audit correlation.
    op.execute(
        """
        ALTER TABLE orbi_app.channel_ingress_events
            ADD COLUMN interaction_id UUID
                REFERENCES orbi_app.interaction_requests(interaction_id) ON DELETE SET NULL
        """
    )


def downgrade() -> None:
    """Revert M7 Stage 1 schema additions cleanly."""
    op.execute(
        """
        ALTER TABLE orbi_app.channel_ingress_events
            DROP COLUMN IF EXISTS interaction_id
        """
    )

    op.execute(
        "DROP INDEX IF EXISTS orbi_app.idx_delivery_receipts_interaction_channel"
    )
    op.execute(
        """
        ALTER TABLE orbi_app.delivery_receipts
            DROP COLUMN IF EXISTS interaction_id
        """
    )

    op.execute(
        "DROP INDEX IF EXISTS orbi_app.uq_task_lifecycle_outbox_deliver_interaction_once"
    )
    op.execute(
        """
        DELETE FROM orbi_app.task_lifecycle_outbox
        WHERE event_type = 'DELIVER_INTERACTION_PROMPT'
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_app.task_lifecycle_outbox
            DROP CONSTRAINT IF EXISTS task_lifecycle_outbox_event_type_check
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_app.task_lifecycle_outbox
            ADD CONSTRAINT task_lifecycle_outbox_event_type_check CHECK (
                event_type IN (
                    'SUSPENDED_WAITING_FOR_USER',
                    'RESUME_TASK',
                    'MEMORY_CLARIFICATION_DECIDED',
                    'MEMORY_EXTRACTION_REQUESTED',
                    'TASK_COMPLETED',
                    'TASK_FAILED',
                    'TASK_CANCELLED',
                    'TASK_EXPIRED'
                )
            )
        """
    )
