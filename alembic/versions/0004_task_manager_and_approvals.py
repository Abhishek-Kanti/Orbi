"""MOD-03 PostgreSQL task manager, ADR-004 approvals, and lifecycle outbox.

Revision ID: 0004_task_manager_and_approvals
Revises: 0003_gateway_receipts_and_notes
Create Date: 2026-11-19 22:25:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0004_task_manager_and_approvals"
down_revision: Union[str, Sequence[str], None] = "0003_gateway_receipts_and_notes"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Create MOD-03 task, interaction, approval, outbox, and deduplication tables."""
    op.execute(
        """
        CREATE TABLE orbi_app.tasks (
            task_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            owner_user_id UUID NOT NULL REFERENCES orbi_app.users(user_id),
            owner_principal TEXT NOT NULL,
            execution_id UUID NOT NULL,
            thread_id TEXT NOT NULL,
            agent_id TEXT NOT NULL,
            title TEXT NOT NULL DEFAULT '',
            input_payload JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(input_payload) = 'object'
            ),
            automation_generation INTEGER CHECK (
                automation_generation IS NULL OR automation_generation >= 0
            ),
            status TEXT NOT NULL CHECK (
                status IN (
                    'CREATED',
                    'QUEUED',
                    'RUNNING',
                    'SUSPENDING_FOR_USER',
                    'WAITING_FOR_USER',
                    'COMPLETED',
                    'FAILED',
                    'CANCELLED',
                    'CANCELLED_AFTER_EXTERNAL_COMMIT',
                    'EXPIRED'
                )
            ),
            task_version BIGINT NOT NULL DEFAULT 1 CHECK (task_version >= 1),
            claim_epoch INTEGER NOT NULL DEFAULT 0 CHECK (claim_epoch >= 0),
            claimed_by_worker_id TEXT,
            lease_expires_at TIMESTAMPTZ,
            cancellation_requested BOOLEAN NOT NULL DEFAULT FALSE,
            waiting_reason TEXT CHECK (
                waiting_reason IS NULL OR waiting_reason IN (
                    'USER_CLARIFICATION',
                    'APPROVAL_REQUIRED',
                    'SESSION_HANDOFF'
                )
            ),
            active_interaction_id UUID,
            resume_token_id UUID,
            current_checkpoint_id TEXT,
            result_payload JSONB CHECK (
                result_payload IS NULL OR jsonb_typeof(result_payload) = 'object'
            ),
            error_code TEXT,
            error_message TEXT,
            expires_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_tasks_claimable
            ON orbi_app.tasks (status, lease_expires_at, created_at)
            WHERE status IN ('CREATED', 'QUEUED', 'RUNNING')
        """
    )

    op.execute(
        """
        CREATE INDEX idx_tasks_expires_at
            ON orbi_app.tasks (expires_at)
            WHERE expires_at IS NOT NULL
              AND status NOT IN (
                  'COMPLETED',
                  'FAILED',
                  'CANCELLED',
                  'CANCELLED_AFTER_EXTERNAL_COMMIT',
                  'EXPIRED'
              )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_tasks_tenant_status_created
            ON orbi_app.tasks (tenant_id, status, created_at DESC)
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_app.interaction_requests (
            interaction_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            task_id UUID NOT NULL REFERENCES orbi_app.tasks(task_id) ON DELETE CASCADE,
            execution_id UUID NOT NULL,
            logical_interaction_key TEXT NOT NULL,
            interaction_type TEXT NOT NULL CHECK (
                interaction_type IN ('CLARIFICATION', 'APPROVAL', 'SESSION_HANDOFF')
            ),
            status TEXT NOT NULL CHECK (
                status IN ('PENDING', 'RESPONDED', 'CANCELLED', 'EXPIRED')
            ),
            interaction_version BIGINT NOT NULL DEFAULT 1 CHECK (interaction_version >= 1),
            prompt_payload JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(prompt_payload) = 'object'
            ),
            response_payload JSONB CHECK (
                response_payload IS NULL OR jsonb_typeof(response_payload) = 'object'
            ),
            responded_by_user_id UUID REFERENCES orbi_app.users(user_id),
            responded_at TIMESTAMPTZ,
            resume_token_id UUID,
            expires_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (task_id, execution_id, logical_interaction_key)
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_interaction_requests_task_status
            ON orbi_app.interaction_requests (task_id, status, created_at)
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_app.approval_requests (
            approval_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            task_id UUID NOT NULL REFERENCES orbi_app.tasks(task_id) ON DELETE CASCADE,
            execution_id UUID NOT NULL,
            interaction_id UUID NOT NULL UNIQUE REFERENCES orbi_app.interaction_requests(interaction_id) ON DELETE CASCADE,
            user_id TEXT NOT NULL,
            automation_generation INTEGER CHECK (
                automation_generation IS NULL OR automation_generation >= 0
            ),
            tool_id TEXT NOT NULL,
            tool_version TEXT NOT NULL,
            canonical_arguments_hash TEXT NOT NULL,
            target_resource TEXT NOT NULL,
            policy_version BIGINT NOT NULL CHECK (policy_version >= 1),
            binding_digest TEXT NOT NULL,
            signature_hmac TEXT NOT NULL,
            status TEXT NOT NULL CHECK (
                status IN (
                    'PENDING',
                    'APPROVED',
                    'CONSUMED',
                    'REJECTED',
                    'INVALIDATED',
                    'EXPIRED'
                )
            ),
            decided_by_user_id UUID REFERENCES orbi_app.users(user_id),
            decided_at TIMESTAMPTZ,
            consumed_at TIMESTAMPTZ,
            consumed_receipt_id UUID,
            invalidation_reason TEXT,
            expires_at TIMESTAMPTZ NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            FOREIGN KEY (tool_id, tool_version)
                REFERENCES orbi_app.tool_definitions(tool_id, tool_version)
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_approval_requests_task_status
            ON orbi_app.approval_requests (task_id, status, expires_at)
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_app.task_lifecycle_outbox (
            event_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            task_id UUID NOT NULL REFERENCES orbi_app.tasks(task_id) ON DELETE CASCADE,
            execution_id UUID NOT NULL,
            interaction_id UUID REFERENCES orbi_app.interaction_requests(interaction_id) ON DELETE CASCADE,
            event_type TEXT NOT NULL CHECK (
                event_type IN (
                    'SUSPENDED_WAITING_FOR_USER',
                    'RESUME_TASK',
                    'TASK_COMPLETED',
                    'TASK_FAILED',
                    'TASK_CANCELLED',
                    'TASK_EXPIRED'
                )
            ),
            payload JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(payload) = 'object'
            ),
            status TEXT NOT NULL CHECK (
                status IN ('PENDING', 'PROCESSING', 'PROCESSED', 'SUPERSEDED')
            ),
            claimed_by_worker_id TEXT,
            lease_expires_at TIMESTAMPTZ,
            attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
            last_error TEXT,
            processed_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_task_lifecycle_outbox_pending
            ON orbi_app.task_lifecycle_outbox (event_type, status, lease_expires_at, created_at)
            WHERE status IN ('PENDING', 'PROCESSING')
        """
    )

    op.execute(
        """
        CREATE UNIQUE INDEX uq_task_lifecycle_outbox_resume_once
            ON orbi_app.task_lifecycle_outbox (task_id, execution_id, interaction_id)
            WHERE event_type = 'RESUME_TASK' AND interaction_id IS NOT NULL
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_app.task_lifecycle_processed_events (
            consumer_name TEXT NOT NULL,
            event_id UUID NOT NULL REFERENCES orbi_app.task_lifecycle_outbox(event_id) ON DELETE CASCADE,
            task_id UUID NOT NULL REFERENCES orbi_app.tasks(task_id) ON DELETE CASCADE,
            processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (consumer_name, event_id)
        )
        """
    )


def downgrade() -> None:
    """Drop MOD-03 task, interaction, approval, outbox, and deduplication tables."""
    op.execute("DROP TABLE IF EXISTS orbi_app.task_lifecycle_processed_events")
    op.execute("DROP TABLE IF EXISTS orbi_app.task_lifecycle_outbox")
    op.execute("DROP TABLE IF EXISTS orbi_app.approval_requests")
    op.execute("DROP TABLE IF EXISTS orbi_app.interaction_requests")
    op.execute("DROP TABLE IF EXISTS orbi_app.tasks")
