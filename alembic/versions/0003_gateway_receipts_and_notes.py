"""MOD-08 write-ahead step execution receipts and M2 starter personal_notes table.

Revision ID: 0003_gateway_receipts_and_notes
Revises: 0002_authz_and_registries
Create Date: 2026-11-19 20:35:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0003_gateway_receipts_and_notes"
down_revision: Union[str, Sequence[str], None] = "0002_authz_and_registries"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Create step_execution_receipts and personal_notes tables in orbi_app."""
    op.execute(
        """
        CREATE TABLE orbi_app.step_execution_receipts (
            receipt_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            task_id UUID NOT NULL,
            execution_id UUID NOT NULL,
            logical_step_id TEXT NOT NULL,
            tool_id TEXT NOT NULL,
            tool_version TEXT NOT NULL,
            canonical_arguments_hash TEXT NOT NULL,
            target_resource TEXT NOT NULL,
            approval_id UUID,
            action_idempotency_key TEXT NOT NULL UNIQUE,
            external_idempotency_mode TEXT NOT NULL CHECK (
                external_idempotency_mode IN (
                    'PROVIDER_IDEMPOTENCY_KEY',
                    'RECONCILABLE_READ_PROBE',
                    'NON_IDEMPOTENT_NO_RECONCILE'
                )
            ),
            reconciliation_probe_tool_id TEXT,
            status TEXT NOT NULL CHECK (
                status IN (
                    'PREPARED',
                    'DISPATCHING',
                    'CONFIRMED_SUCCESS',
                    'CONFIRMED_FAILURE_SAFE_TO_RETRY',
                    'CONFIRMED_FAILURE_TERMINAL',
                    'UNKNOWN_OUTCOME'
                )
            ),
            policy_version BIGINT,
            dispatched_claim_epoch INTEGER,
            dispatched_at TIMESTAMPTZ,
            provider_reference_id TEXT,
            sanitized_output JSONB,
            error_code TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            FOREIGN KEY (tool_id, tool_version)
                REFERENCES orbi_app.tool_definitions(tool_id, tool_version),
            UNIQUE (task_id, execution_id, logical_step_id)
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_step_execution_receipts_tenant_task
            ON orbi_app.step_execution_receipts (tenant_id, task_id, created_at)
        """
    )

    op.execute(
        """
        CREATE TABLE orbi_app.personal_notes (
            note_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            owner_user_id UUID NOT NULL REFERENCES orbi_app.users(user_id),
            resource_id TEXT NOT NULL,
            title TEXT NOT NULL,
            body TEXT NOT NULL,
            tags JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (
                jsonb_typeof(tags) = 'array'
            ),
            source_action_idempotency_key TEXT UNIQUE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_personal_notes_tenant_resource_created
            ON orbi_app.personal_notes (tenant_id, resource_id, created_at DESC)
        """
    )


def downgrade() -> None:
    """Drop personal_notes and step_execution_receipts tables."""
    op.execute("DROP INDEX IF EXISTS orbi_app.idx_personal_notes_tenant_resource_created")
    op.execute("DROP TABLE IF EXISTS orbi_app.personal_notes")
    op.execute("DROP INDEX IF EXISTS orbi_app.idx_step_execution_receipts_tenant_task")
    op.execute("DROP TABLE IF EXISTS orbi_app.step_execution_receipts")
