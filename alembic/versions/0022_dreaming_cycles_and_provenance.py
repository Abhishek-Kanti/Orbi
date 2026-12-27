"""M7: Add durable Dreaming Engine cycle, checkpoint, and provenance tables in orbi_memory.

Revision ID: 0022_dreaming_cycles
Revises: 0021_cm3_memory_category
Create Date: 2026-12-26
"""

from __future__ import annotations

from alembic import op

revision = "0022_dreaming_cycles"
down_revision = "0021_cm3_memory_category"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS orbi_memory.dreaming_cycles (
            cycle_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL,
            actor_user_id UUID NOT NULL,
            actor_principal TEXT NOT NULL,
            state TEXT NOT NULL,
            trigger TEXT NOT NULL,
            window_start TIMESTAMPTZ NOT NULL,
            window_end TIMESTAMPTZ NOT NULL,
            idempotency_key TEXT NOT NULL,
            experience_count INTEGER NOT NULL DEFAULT 0,
            episode_count INTEGER NOT NULL DEFAULT 0,
            pattern_count INTEGER NOT NULL DEFAULT 0,
            candidate_count INTEGER NOT NULL DEFAULT 0,
            consolidation_results_json JSONB NOT NULL DEFAULT '[]'::jsonb,
            checkpoint_stage TEXT,
            error_code TEXT,
            error_message TEXT,
            version INTEGER NOT NULL DEFAULT 1,
            locked_by TEXT,
            lease_token UUID,
            lease_expires_at TIMESTAMPTZ,
            retryable_failure BOOLEAN NOT NULL DEFAULT TRUE,
            created_at TIMESTAMPTZ NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL,
            completed_at TIMESTAMPTZ,
            UNIQUE (tenant_id, idempotency_key),
            UNIQUE (tenant_id, cycle_id)
        );

        CREATE INDEX IF NOT EXISTS idx_dreaming_cycles_tenant_state
            ON orbi_memory.dreaming_cycles (tenant_id, state, created_at);

        CREATE INDEX IF NOT EXISTS idx_dreaming_cycles_lease_expiry
            ON orbi_memory.dreaming_cycles (state, lease_expires_at)
            WHERE lease_expires_at IS NOT NULL;

        CREATE TABLE IF NOT EXISTS orbi_memory.dreaming_stage_checkpoints (
            cycle_id UUID NOT NULL,
            tenant_id UUID NOT NULL,
            stage TEXT NOT NULL,
            stage_idempotency_key TEXT NOT NULL,
            completed_at TIMESTAMPTZ NOT NULL,
            output_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
            PRIMARY KEY (cycle_id, stage),
            FOREIGN KEY (tenant_id, cycle_id)
                REFERENCES orbi_memory.dreaming_cycles(tenant_id, cycle_id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS orbi_memory.dreaming_candidates_and_provenance (
            candidate_id UUID PRIMARY KEY,
            cycle_id UUID NOT NULL,
            tenant_id UUID NOT NULL,
            reference_key TEXT NOT NULL,
            candidate_json JSONB NOT NULL,
            provenance_json JSONB NOT NULL,
            consolidation_result_json JSONB NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (tenant_id, reference_key),
            FOREIGN KEY (tenant_id, cycle_id)
                REFERENCES orbi_memory.dreaming_cycles(tenant_id, cycle_id) ON DELETE CASCADE
        );

        CREATE INDEX IF NOT EXISTS idx_dreaming_candidates_cycle
            ON orbi_memory.dreaming_candidates_and_provenance (tenant_id, cycle_id);
        """
    )


def downgrade() -> None:
    op.execute(
        """
        DROP INDEX IF EXISTS orbi_memory.idx_dreaming_candidates_cycle;
        DROP TABLE IF EXISTS orbi_memory.dreaming_candidates_and_provenance;
        DROP TABLE IF EXISTS orbi_memory.dreaming_stage_checkpoints;
        DROP INDEX IF EXISTS orbi_memory.idx_dreaming_cycles_lease_expiry;
        DROP INDEX IF EXISTS orbi_memory.idx_dreaming_cycles_tenant_state;
        DROP TABLE IF EXISTS orbi_memory.dreaming_cycles;
        """
    )
