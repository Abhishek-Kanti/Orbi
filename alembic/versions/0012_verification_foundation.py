"""Verification Loop V1.1: MOD-07 verification_spec, MOD-08 probe receipts, MOD-03 verification_records.

Revision ID: 0012_verification_foundation
Revises: 0011_interactive_hitl
Create Date: 2026-11-27 02:00:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0012_verification_foundation"
down_revision: Union[str, Sequence[str], None] = "0011_interactive_hitl"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Add MOD-07 verification_spec, MOD-08 probe receipt linkage, and append-only verification_records."""
    # 1. MOD-07: Optional version-pinned declarative verification spec on tool_definitions.
    op.execute(
        """
        ALTER TABLE orbi_app.tool_definitions
            ADD COLUMN verification_spec JSONB CHECK (
                verification_spec IS NULL OR jsonb_typeof(verification_spec) = 'object'
            )
        """
    )
    op.execute(
        """
        UPDATE orbi_app.tool_definitions
        SET verification_spec = metadata->'_downgraded_verification_spec',
            metadata = metadata - '_downgraded_verification_spec'
        WHERE metadata ? '_downgraded_verification_spec'
        """
    )

    # 2. MOD-08: Distinguish ACTION vs VERIFICATION_PROBE receipts with immutable parent linkage.
    op.execute(
        """
        ALTER TABLE orbi_app.step_execution_receipts
            ADD COLUMN receipt_kind TEXT NOT NULL DEFAULT 'ACTION' CHECK (
                receipt_kind IN ('ACTION', 'VERIFICATION_PROBE')
            ),
            ADD COLUMN parent_action_receipt_id UUID
                REFERENCES orbi_app.step_execution_receipts(receipt_id)
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_app.step_execution_receipts
            ADD CONSTRAINT chk_step_receipt_kind_parent_consistency CHECK (
                (receipt_kind = 'ACTION' AND parent_action_receipt_id IS NULL)
                OR (
                    receipt_kind = 'VERIFICATION_PROBE'
                    AND parent_action_receipt_id IS NOT NULL
                    AND parent_action_receipt_id <> receipt_id
                )
            )
        """
    )
    op.execute(
        """
        CREATE INDEX idx_step_execution_receipts_task_probe
            ON orbi_app.step_execution_receipts (task_id, receipt_kind)
            WHERE receipt_kind = 'VERIFICATION_PROBE'
        """
    )
    op.execute(
        """
        CREATE INDEX idx_step_execution_receipts_parent_action
            ON orbi_app.step_execution_receipts (parent_action_receipt_id)
            WHERE parent_action_receipt_id IS NOT NULL
        """
    )

    # 3. MOD-03: Append-only verification_records table for bounded, sanitized verification evidence.
    op.execute(
        """
        CREATE TABLE orbi_app.verification_records (
            verification_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            task_id UUID NOT NULL REFERENCES orbi_app.tasks(task_id),
            execution_id UUID NOT NULL,
            scope TEXT NOT NULL CHECK (scope IN ('STEP', 'GOAL')),
            action_receipt_id UUID REFERENCES orbi_app.step_execution_receipts(receipt_id),
            probe_receipt_id UUID REFERENCES orbi_app.step_execution_receipts(receipt_id),
            tool_id TEXT,
            verification_method TEXT NOT NULL CHECK (
                verification_method IN (
                    'READ_BACK_PROBE',
                    'RECEIPT_ASSERTION',
                    'EVIDENCE_PRESENCE'
                )
            ),
            status TEXT NOT NULL CHECK (
                status IN ('NOT_REQUIRED', 'VERIFIED', 'UNVERIFIED', 'FAILED')
            ),
            expected_summary JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(expected_summary) = 'object'
            ),
            observed_summary JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (
                jsonb_typeof(observed_summary) = 'object'
            ),
            mismatch_reason TEXT,
            recoverable BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CHECK (
                scope <> 'STEP'
                OR (action_receipt_id IS NOT NULL AND tool_id IS NOT NULL)
            ),
            CHECK (
                probe_receipt_id IS NULL
                OR action_receipt_id IS NULL
                OR probe_receipt_id <> action_receipt_id
            ),
            CHECK (
                mismatch_reason IS NULL OR char_length(mismatch_reason) <= 500
            )
        )
        """
    )

    op.execute(
        """
        CREATE INDEX idx_verification_records_tenant_task_created
            ON orbi_app.verification_records (tenant_id, task_id, created_at ASC, verification_id ASC)
        """
    )
    op.execute(
        """
        CREATE INDEX idx_verification_records_task_scope_created
            ON orbi_app.verification_records (task_id, scope, created_at ASC)
        """
    )
    op.execute(
        """
        CREATE INDEX idx_verification_records_action_receipt
            ON orbi_app.verification_records (action_receipt_id)
            WHERE action_receipt_id IS NOT NULL
        """
    )
    op.execute(
        """
        CREATE INDEX idx_verification_records_probe_receipt
            ON orbi_app.verification_records (probe_receipt_id)
            WHERE probe_receipt_id IS NOT NULL
        """
    )

    op.execute(
        """
        CREATE OR REPLACE FUNCTION orbi_app.prevent_verification_record_mutation()
        RETURNS TRIGGER AS $$
        BEGIN
            RAISE EXCEPTION 'orbi_app.verification_records is append-only; UPDATE and DELETE are prohibited';
        END;
        $$ LANGUAGE plpgsql
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_prevent_verification_record_mutation
            BEFORE UPDATE OR DELETE ON orbi_app.verification_records
            FOR EACH ROW EXECUTE FUNCTION orbi_app.prevent_verification_record_mutation()
        """
    )


def downgrade() -> None:
    """Revert Verification Loop V1.1 schema additions cleanly."""
    op.execute(
        "DROP TRIGGER IF EXISTS trg_prevent_verification_record_mutation ON orbi_app.verification_records"
    )
    op.execute("DROP FUNCTION IF EXISTS orbi_app.prevent_verification_record_mutation()")
    op.execute("DROP INDEX IF EXISTS orbi_app.idx_verification_records_probe_receipt")
    op.execute("DROP INDEX IF EXISTS orbi_app.idx_verification_records_action_receipt")
    op.execute("DROP INDEX IF EXISTS orbi_app.idx_verification_records_task_scope_created")
    op.execute("DROP INDEX IF EXISTS orbi_app.idx_verification_records_tenant_task_created")
    op.execute("DROP TABLE IF EXISTS orbi_app.verification_records")
    op.execute(
        "DELETE FROM orbi_app.step_execution_receipts WHERE receipt_kind = 'VERIFICATION_PROBE'"
    )

    op.execute("DROP INDEX IF EXISTS orbi_app.idx_step_execution_receipts_parent_action")
    op.execute("DROP INDEX IF EXISTS orbi_app.idx_step_execution_receipts_task_probe")
    op.execute(
        """
        ALTER TABLE orbi_app.step_execution_receipts
            DROP CONSTRAINT IF EXISTS chk_step_receipt_kind_parent_consistency
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_app.step_execution_receipts
            DROP COLUMN IF EXISTS parent_action_receipt_id,
            DROP COLUMN IF EXISTS receipt_kind
        """
    )

    op.execute(
        """
        UPDATE orbi_app.tool_definitions
        SET metadata = jsonb_set(
            COALESCE(metadata, '{}'::jsonb),
            '{_downgraded_verification_spec}',
            verification_spec
        )
        WHERE verification_spec IS NOT NULL
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_app.tool_definitions
            DROP COLUMN IF EXISTS verification_spec
        """
    )
