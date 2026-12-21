"""CM-3: Add persistent memory_category column and active-category index on orbi_memory.memory_units.

Strictly additive and backward-compatible:
- Existing ``orbi_memory.memory_units`` rows remain ``memory_category = NULL`` (no silent
  backfill or misclassification).
- Enforces the canonical MOD-10 category taxonomy via CHECK constraint.
- Adds a partial covering index for bounded startup preference & durable-fact queries.

Revision ID: 0021_cm3_memory_category
Revises: 0020_cm2_stage_b_summaries
Create Date: 2026-12-22
"""

from __future__ import annotations

from alembic import op

revision = "0021_cm3_memory_category"
down_revision = "0020_cm2_stage_b_summaries"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_units
            ADD COLUMN IF NOT EXISTS memory_category TEXT
                CHECK (
                    memory_category IS NULL
                    OR memory_category IN (
                        'preference',
                        'fact',
                        'project',
                        'work',
                        'person',
                        'relationship',
                        'location',
                        'event',
                        'constraint',
                        'general'
                    )
                );

        CREATE INDEX IF NOT EXISTS idx_memory_units_tenant_category_active
            ON orbi_memory.memory_units (tenant_id, memory_category, trust_tier, updated_at DESC)
            WHERE deletion_state = 'ACTIVE'
              AND recorded_to IS NULL
              AND memory_category IS NOT NULL;
        """
    )


def downgrade() -> None:
    op.execute(
        """
        DROP INDEX IF EXISTS orbi_memory.idx_memory_units_tenant_category_active;

        ALTER TABLE orbi_memory.memory_units
            DROP COLUMN IF EXISTS memory_category;
        """
    )
