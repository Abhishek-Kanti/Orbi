"""CM-1: Add provenance, size, and retention-pruning columns on step_execution_receipts.

Strictly additive CM-1 schema hardening for durable tool-output retrieval and retention:
- ``output_provenance`` preserves originating ``OutputProvenance`` (``internal_trusted`` vs
  ``untrusted_external``) so chunks retrieved via ``runtime.read_tool_output`` preserve
  prompt-injection fencing.
- ``output_bytes`` records the UTF-8 serialized size of stored ``sanitized_output``.
- ``output_pruned_at`` records when aged terminal task payloads were replaced with a pruning
  marker while preserving receipt rows and ``action_idempotency_key`` replay guarantees.

Revision ID: 0019_cm1_tool_output_hardening
Revises: 0018_local_channel_support
Create Date: 2026-12-21
"""

from __future__ import annotations

from alembic import op

revision = "0019_cm1_tool_output_hardening"
down_revision = "0018_local_channel_support"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        ALTER TABLE orbi_app.step_execution_receipts
            ADD COLUMN IF NOT EXISTS output_provenance TEXT
                CHECK (
                    output_provenance IS NULL
                    OR output_provenance IN ('internal_trusted', 'untrusted_external')
                ),
            ADD COLUMN IF NOT EXISTS output_bytes INTEGER
                CHECK (output_bytes IS NULL OR output_bytes >= 0),
            ADD COLUMN IF NOT EXISTS output_pruned_at TIMESTAMPTZ;

        CREATE INDEX IF NOT EXISTS idx_step_execution_receipts_prunable
            ON orbi_app.step_execution_receipts (created_at)
            WHERE sanitized_output IS NOT NULL AND output_pruned_at IS NULL;
        """
    )


def downgrade() -> None:
    op.execute(
        """
        DROP INDEX IF EXISTS orbi_app.idx_step_execution_receipts_prunable;

        ALTER TABLE orbi_app.step_execution_receipts
            DROP COLUMN IF EXISTS output_pruned_at,
            DROP COLUMN IF EXISTS output_bytes,
            DROP COLUMN IF EXISTS output_provenance;
        """
    )
