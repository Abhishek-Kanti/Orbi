"""M9.2: Add Dreaming feedback events table for durable, idempotent feedback learning.

Revision ID: 0024_dreaming_m9_feedback
Revises: 0023_dreaming_m8_control
Create Date: 2026-12-28
"""

from __future__ import annotations

from alembic import op

revision = "0024_dreaming_m9_feedback"
down_revision = "0023_dreaming_m8_control"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS orbi_memory.dreaming_feedback_events (
            feedback_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL,
            actor_user_id UUID NOT NULL,
            actor_principal TEXT NOT NULL,
            proposal_id UUID NOT NULL,
            feedback_type TEXT NOT NULL
                CHECK (feedback_type IN (
                    'APPROVED', 'REJECTED', 'CORRECTED',
                    'POST_APPROVAL_CORRECTION', 'CLARIFIED', 'WITHDRAWN'
                )),
            feedback_source TEXT NOT NULL
                CHECK (feedback_source IN (
                    'm8_proposal_review', 'user_explicit_feedback',
                    'user_clarification', 'synthetic_benchmark'
                )),
            occurred_at TIMESTAMPTZ NOT NULL,
            idempotency_key TEXT NOT NULL,
            proposal_snapshot_hash TEXT NOT NULL,
            category TEXT NOT NULL,
            content_hash TEXT NOT NULL,
            contextual_scope TEXT NULL,
            original_value TEXT NULL,
            corrected_value TEXT NULL,
            correction_kind TEXT NULL
                CHECK (correction_kind IS NULL OR correction_kind IN (
                    'incorrect_interpretation', 'incorrect_value', 'missing_context',
                    'outdated_info', 'incorrect_temporal_scope',
                    'incorrect_categorization', 'ambiguous'
                )),
            is_temporary BOOLEAN NOT NULL DEFAULT FALSE,
            explanation TEXT NOT NULL DEFAULT '',
            trust_tier TEXT NOT NULL
                CHECK (trust_tier IN ('user_explicit', 'user_inferred', 'system_verified')),
            is_sensitive BOOLEAN NOT NULL DEFAULT FALSE,
            lifecycle_status TEXT NOT NULL DEFAULT 'ACTIVE'
                CHECK (lifecycle_status IN ('ACTIVE', 'SUPERSEDED', 'WITHDRAWN', 'STALE')),
            superseded_by_feedback_id UUID NULL,
            session_id TEXT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (tenant_id, idempotency_key)
        );

        CREATE INDEX IF NOT EXISTS idx_dreaming_feedback_tenant_actor_time
            ON orbi_memory.dreaming_feedback_events (tenant_id, actor_user_id, occurred_at DESC);

        CREATE INDEX IF NOT EXISTS idx_dreaming_feedback_proposal
            ON orbi_memory.dreaming_feedback_events (tenant_id, proposal_id, lifecycle_status);
        """
    )


def downgrade() -> None:
    op.execute(
        """
        DROP INDEX IF EXISTS orbi_memory.idx_dreaming_feedback_proposal;
        DROP INDEX IF EXISTS orbi_memory.idx_dreaming_feedback_tenant_actor_time;
        DROP TABLE IF EXISTS orbi_memory.dreaming_feedback_events;
        """
    )
