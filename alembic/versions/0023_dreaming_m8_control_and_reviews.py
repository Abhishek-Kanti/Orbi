"""M8: Add Dreaming configuration, atomic daily quotas, and immutable proposal review tables.

Revision ID: 0023_dreaming_m8_control
Revises: 0022_dreaming_cycles
Create Date: 2026-12-27
"""

from __future__ import annotations

from alembic import op

revision = "0023_dreaming_m8_control"
down_revision = "0022_dreaming_cycles"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS orbi_memory.dreaming_configs (
            tenant_id UUID NOT NULL,
            actor_user_id UUID NOT NULL,
            enabled BOOLEAN NOT NULL DEFAULT FALSE,
            auto_schedule_enabled BOOLEAN NOT NULL DEFAULT FALSE,
            frequency_minutes INTEGER NOT NULL DEFAULT 1440
                CHECK (frequency_minutes BETWEEN 15 AND 10080),
            missed_window_policy TEXT NOT NULL DEFAULT 'run_once'
                CHECK (missed_window_policy IN ('run_once', 'skip')),
            max_cycles_per_day INTEGER NOT NULL DEFAULT 4
                CHECK (max_cycles_per_day BETWEEN 1 AND 48),
            schedule_timezone TEXT NOT NULL DEFAULT 'UTC',
            last_scheduled_run_at TIMESTAMPTZ NULL,
            next_scheduled_run_at TIMESTAMPTZ NULL,
            claimed_window_end TIMESTAMPTZ NULL,
            scheduler_locked_by TEXT NULL,
            scheduler_lease_token UUID NULL,
            scheduler_lease_expires_at TIMESTAMPTZ NULL,
            updated_by_principal TEXT NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (tenant_id, actor_user_id)
        );

        CREATE INDEX IF NOT EXISTS idx_dreaming_configs_sched_due
            ON orbi_memory.dreaming_configs (enabled, auto_schedule_enabled, next_scheduled_run_at)
            WHERE enabled = TRUE AND auto_schedule_enabled = TRUE;

        CREATE TABLE IF NOT EXISTS orbi_memory.dreaming_daily_quotas (
            tenant_id UUID NOT NULL,
            actor_user_id UUID NOT NULL,
            local_date DATE NOT NULL,
            reserved_count INTEGER NOT NULL DEFAULT 0 CHECK (reserved_count >= 0),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (tenant_id, actor_user_id, local_date)
        );

        CREATE TABLE IF NOT EXISTS orbi_memory.dreaming_proposal_reviews (
            candidate_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL,
            cycle_id UUID NOT NULL,
            actor_user_id UUID NOT NULL,
            review_state TEXT NOT NULL
                CHECK (review_state IN ('PENDING_REVIEW', 'PENDING_SUBMISSION', 'APPROVED', 'REJECTED', 'FAILED_PERMANENT')),
            submission_state TEXT NOT NULL DEFAULT 'NOT_SUBMITTED'
                CHECK (submission_state IN ('NOT_SUBMITTED', 'IN_FLIGHT', 'UNCERTAIN_RETRYABLE', 'FAILED_RETRYABLE', 'FAILED_PERMANENT', 'SUBMITTED')),
            approval_idempotency_key TEXT NOT NULL,
            candidate_snapshot_hash TEXT NOT NULL,
            audit_snapshot_json JSONB NOT NULL,
            decided_by_user_id UUID NULL,
            decided_by_principal TEXT NULL,
            decision_reason TEXT NOT NULL DEFAULT '',
            decided_at TIMESTAMPTZ NULL,
            mod10_resolution_outcome TEXT NULL,
            resulting_memory_unit_id UUID NULL,
            quarantined_candidate_id UUID NULL,
            last_error_code TEXT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (tenant_id, candidate_id),
            UNIQUE (tenant_id, approval_idempotency_key)
        );

        CREATE INDEX IF NOT EXISTS idx_dreaming_reviews_tenant_state
            ON orbi_memory.dreaming_proposal_reviews (tenant_id, actor_user_id, review_state, created_at DESC);

        ALTER TABLE orbi_memory.dreaming_cycles
            ADD COLUMN IF NOT EXISTS request_fingerprint TEXT NULL,
            ADD COLUMN IF NOT EXISTS triggered_by_principal TEXT NULL;
        """
    )


def downgrade() -> None:
    op.execute(
        """
        ALTER TABLE orbi_memory.dreaming_cycles
            DROP COLUMN IF EXISTS triggered_by_principal,
            DROP COLUMN IF EXISTS request_fingerprint;

        DROP INDEX IF EXISTS orbi_memory.idx_dreaming_reviews_tenant_state;
        DROP TABLE IF EXISTS orbi_memory.dreaming_proposal_reviews;
        DROP TABLE IF EXISTS orbi_memory.dreaming_daily_quotas;
        DROP INDEX IF EXISTS orbi_memory.idx_dreaming_configs_sched_due;
        DROP TABLE IF EXISTS orbi_memory.dreaming_configs;
        """
    )
