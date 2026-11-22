"""MOD-10 M6.2: Memory resolution clarification outbox, candidate metadata, and idempotency results.

Revision ID: 0008_memory_resolution
Revises: 0007_memory_foundation
Create Date: 2026-11-21 22:10:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0008_memory_resolution"
down_revision: Union[str, Sequence[str], None] = "0007_memory_foundation"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Extend MOD-03 outbox for memory clarifications and add M6.2 MOD-10 helper columns."""
    # 1. Extend orbi_app.task_lifecycle_outbox event_type CHECK to include MEMORY_CLARIFICATION_DECIDED.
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
        CREATE UNIQUE INDEX uq_task_lifecycle_outbox_memory_clarification_once
            ON orbi_app.task_lifecycle_outbox (task_id, execution_id, interaction_id)
            WHERE event_type = 'MEMORY_CLARIFICATION_DECIDED' AND interaction_id IS NOT NULL
        """
    )

    # 2. Add M6.2 helper columns to orbi_memory.memory_resolution_candidates.
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_resolution_candidates
            ADD COLUMN source_task_id UUID REFERENCES orbi_app.tasks(task_id) ON DELETE SET NULL,
            ADD COLUMN proposed_metadata JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(proposed_metadata) = 'object'
            ),
            ADD COLUMN resolved_memory_unit_id UUID,
            ADD COLUMN resolved_deletion_request_id UUID
                REFERENCES orbi_memory.memory_deletion_requests(deletion_request_id) ON DELETE SET NULL,
            ADD COLUMN resolution_reason TEXT
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_resolution_candidates
            ADD CONSTRAINT fk_memory_resolution_candidates_resolved_unit
                FOREIGN KEY (tenant_id, resolved_memory_unit_id)
                REFERENCES orbi_memory.memory_units(tenant_id, memory_unit_id)
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX uq_memory_resolution_candidates_tenant_interaction
            ON orbi_memory.memory_resolution_candidates (tenant_id, interaction_id)
            WHERE interaction_id IS NOT NULL
        """
    )

    # 3. Add result_payload to orbi_memory.memory_sync_processed_events for idempotent replay.
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_processed_events
            ADD COLUMN result_payload JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(result_payload) = 'object'
            )
        """
    )


def downgrade() -> None:
    """Revert M6.2 schema additions cleanly."""
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_processed_events
            DROP COLUMN IF EXISTS result_payload
        """
    )

    op.execute(
        "DROP INDEX IF EXISTS orbi_memory.uq_memory_resolution_candidates_tenant_interaction"
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_resolution_candidates
            DROP CONSTRAINT IF EXISTS fk_memory_resolution_candidates_resolved_unit
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_resolution_candidates
            DROP COLUMN IF EXISTS resolution_reason,
            DROP COLUMN IF EXISTS resolved_deletion_request_id,
            DROP COLUMN IF EXISTS resolved_memory_unit_id,
            DROP COLUMN IF EXISTS proposed_metadata,
            DROP COLUMN IF EXISTS source_task_id
        """
    )

    op.execute(
        "DROP INDEX IF EXISTS orbi_app.uq_task_lifecycle_outbox_memory_clarification_once"
    )
    op.execute(
        """
        DELETE FROM orbi_app.task_lifecycle_outbox
        WHERE event_type = 'MEMORY_CLARIFICATION_DECIDED'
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
                    'TASK_COMPLETED',
                    'TASK_FAILED',
                    'TASK_CANCELLED',
                    'TASK_EXPIRED'
                )
            )
        """
    )
