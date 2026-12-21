"""CM-2: Stage B rolling conversation summary state, outbox event, and durable summary jobs.

Strictly scoped to CM-2 Stage B rolling conversation summaries in ``orbi_app`` (owned by MOD-03):
1. Adds versioned rolling summary columns on ``orbi_app.conversations`` tracking exact
   ``summarized_through_msg_seq``, ``summarized_through_turn_seq``, ``summary_version``,
   ``summary_updated_at``, and ``summary_token_estimate``.
2. Extends ``orbi_app.task_lifecycle_outbox`` to allow ``CONVERSATION_SUMMARY_REQUESTED`` with
   an at-most-once unique partial index per ``(task_id, execution_id)``.
3. Creates ``orbi_app.conversation_summary_jobs`` with lease fencing (``lease_token``),
   retry backoff, and an active-job uniqueness constraint (at most one ``PENDING``/``PROCESSING``
   job per ``conversation_id``).

Revision ID: 0020_cm2_stage_b_summaries
Revises: 0019_cm1_tool_output_hardening
Create Date: 2026-12-21
"""

from __future__ import annotations

from alembic import op

revision = "0020_cm2_stage_b_summaries"
down_revision = "0019_cm1_tool_output_hardening"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 1. Rolling summary columns on authoritative orbi_app.conversations.
    op.execute(
        """
        ALTER TABLE orbi_app.conversations
            ADD COLUMN IF NOT EXISTS summary_text TEXT,
            ADD COLUMN IF NOT EXISTS summarized_through_msg_seq BIGINT NOT NULL DEFAULT 0
                CHECK (summarized_through_msg_seq >= 0),
            ADD COLUMN IF NOT EXISTS summarized_through_turn_seq BIGINT NOT NULL DEFAULT 0
                CHECK (summarized_through_turn_seq >= 0),
            ADD COLUMN IF NOT EXISTS summary_version BIGINT NOT NULL DEFAULT 0
                CHECK (summary_version >= 0),
            ADD COLUMN IF NOT EXISTS summary_updated_at TIMESTAMPTZ,
            ADD COLUMN IF NOT EXISTS summary_token_estimate INTEGER NOT NULL DEFAULT 0
                CHECK (summary_token_estimate >= 0);

        ALTER TABLE orbi_app.conversations
            DROP CONSTRAINT IF EXISTS chk_conversations_summarized_seq_bounds;

        ALTER TABLE orbi_app.conversations
            ADD CONSTRAINT chk_conversations_summarized_seq_bounds CHECK (
                summarized_through_msg_seq <= last_msg_seq
                AND summarized_through_turn_seq <= last_turn_seq
            );
        """
    )

    # 2. Extend task_lifecycle_outbox event_type CHECK to include CONVERSATION_SUMMARY_REQUESTED.
    op.execute(
        """
        ALTER TABLE orbi_app.task_lifecycle_outbox
            DROP CONSTRAINT IF EXISTS task_lifecycle_outbox_event_type_check;

        ALTER TABLE orbi_app.task_lifecycle_outbox
            ADD CONSTRAINT task_lifecycle_outbox_event_type_check CHECK (
                event_type IN (
                    'SUSPENDED_WAITING_FOR_USER',
                    'DELIVER_INTERACTION_PROMPT',
                    'RESUME_TASK',
                    'MEMORY_CLARIFICATION_DECIDED',
                    'MEMORY_EXTRACTION_REQUESTED',
                    'CONVERSATION_SUMMARY_REQUESTED',
                    'TASK_COMPLETED',
                    'TASK_FAILED',
                    'TASK_CANCELLED',
                    'TASK_EXPIRED'
                )
            );

        CREATE UNIQUE INDEX IF NOT EXISTS uq_task_lifecycle_outbox_conv_summary_once
            ON orbi_app.task_lifecycle_outbox (task_id, execution_id)
            WHERE event_type = 'CONVERSATION_SUMMARY_REQUESTED';
        """
    )

    # 3. Durable, lease-fenced conversation_summary_jobs table.
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS orbi_app.conversation_summary_jobs (
            job_id UUID PRIMARY KEY,
            conversation_id UUID NOT NULL
                REFERENCES orbi_app.conversations(conversation_id) ON DELETE CASCADE,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            owner_user_id UUID NOT NULL REFERENCES orbi_app.users(user_id),
            target_through_msg_seq BIGINT NOT NULL CHECK (target_through_msg_seq >= 1),
            target_through_turn_seq BIGINT NOT NULL CHECK (target_through_turn_seq >= 1),
            base_summary_version BIGINT NOT NULL DEFAULT 0 CHECK (base_summary_version >= 0),
            status TEXT NOT NULL DEFAULT 'PENDING' CHECK (
                status IN (
                    'PENDING',
                    'PROCESSING',
                    'COMPLETED',
                    'SUPERSEDED',
                    'DEAD_LETTERED'
                )
            ),
            attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
            max_attempts INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
            next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            claimed_by_worker_id TEXT,
            lease_token UUID,
            locked_until TIMESTAMPTZ,
            last_error_code TEXT,
            last_error TEXT,
            completed_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );

        CREATE UNIQUE INDEX IF NOT EXISTS uq_conversation_summary_jobs_active_per_conv
            ON orbi_app.conversation_summary_jobs (conversation_id)
            WHERE status IN ('PENDING', 'PROCESSING');

        CREATE INDEX IF NOT EXISTS idx_conversation_summary_jobs_claimable
            ON orbi_app.conversation_summary_jobs (next_attempt_at ASC, created_at ASC)
            WHERE status = 'PENDING';

        CREATE INDEX IF NOT EXISTS idx_conversation_summary_jobs_lease
            ON orbi_app.conversation_summary_jobs (locked_until ASC)
            WHERE status = 'PROCESSING';
        """
    )


def downgrade() -> None:
    op.execute(
        """
        DROP INDEX IF EXISTS orbi_app.idx_conversation_summary_jobs_lease;
        DROP INDEX IF EXISTS orbi_app.idx_conversation_summary_jobs_claimable;
        DROP INDEX IF EXISTS orbi_app.uq_conversation_summary_jobs_active_per_conv;
        DROP TABLE IF EXISTS orbi_app.conversation_summary_jobs;

        DROP INDEX IF EXISTS orbi_app.uq_task_lifecycle_outbox_conv_summary_once;
        DELETE FROM orbi_app.task_lifecycle_outbox
            WHERE event_type = 'CONVERSATION_SUMMARY_REQUESTED';

        ALTER TABLE orbi_app.task_lifecycle_outbox
            DROP CONSTRAINT IF EXISTS task_lifecycle_outbox_event_type_check;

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
            );

        ALTER TABLE orbi_app.conversations
            DROP CONSTRAINT IF EXISTS chk_conversations_summarized_seq_bounds;

        ALTER TABLE orbi_app.conversations
            DROP COLUMN IF EXISTS summary_token_estimate,
            DROP COLUMN IF EXISTS summary_updated_at,
            DROP COLUMN IF EXISTS summary_version,
            DROP COLUMN IF EXISTS summarized_through_turn_seq,
            DROP COLUMN IF EXISTS summarized_through_msg_seq,
            DROP COLUMN IF EXISTS summary_text;
        """
    )
