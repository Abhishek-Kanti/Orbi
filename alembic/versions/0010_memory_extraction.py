"""MOD-10 M6.5 Stage 1: TrustTier.USER_INFERRED, MEMORY_EXTRACTION_REQUESTED outbox, and extraction jobs.

Revision ID: 0010_memory_extraction
Revises: 0009_hybrid_retrieval
Create Date: 2026-11-22 22:00:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0010_memory_extraction"
down_revision: Union[str, Sequence[str], None] = "0009_hybrid_retrieval"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Add user_inferred trust tier, extraction outbox event type, and durable extraction jobs table."""
    # 1. Extend orbi_memory.memory_units.trust_tier CHECK constraint to include 'user_inferred'.
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_units
            DROP CONSTRAINT IF EXISTS memory_units_trust_tier_check
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_units
            ADD CONSTRAINT memory_units_trust_tier_check CHECK (
                trust_tier IN (
                    'user_explicit',
                    'user_inferred',
                    'system_verified',
                    'untrusted_external'
                )
            )
        """
    )

    # 2. Extend orbi_memory.memory_resolution_candidates.original_trust_tier CHECK constraint.
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_resolution_candidates
            DROP CONSTRAINT IF EXISTS memory_resolution_candidates_original_trust_tier_check
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_resolution_candidates
            ADD CONSTRAINT memory_resolution_candidates_original_trust_tier_check CHECK (
                original_trust_tier IN (
                    'user_explicit',
                    'user_inferred',
                    'system_verified',
                    'untrusted_external'
                )
            )
        """
    )

    # 3. Extend orbi_app.task_lifecycle_outbox event_type CHECK to include MEMORY_EXTRACTION_REQUESTED
    #    (isolated from MOD-18 DeliveryService, which filters strictly on delivery event types).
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
                    'MEMORY_EXTRACTION_REQUESTED',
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
        CREATE UNIQUE INDEX uq_task_lifecycle_outbox_memory_extraction_once
            ON orbi_app.task_lifecycle_outbox (task_id, execution_id)
            WHERE event_type = 'MEMORY_EXTRACTION_REQUESTED'
        """
    )

    # 4. Create durable, privacy-hardened orbi_memory.memory_extraction_jobs table.
    op.execute(
        """
        CREATE TABLE orbi_memory.memory_extraction_jobs (
            job_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE CASCADE,
            task_id UUID NOT NULL REFERENCES orbi_app.tasks(task_id) ON DELETE CASCADE,
            execution_id UUID NOT NULL,
            owner_user_id UUID NOT NULL,
            owner_principal TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'PENDING' CHECK (
                status IN (
                    'PENDING',
                    'PROCESSING',
                    'COMPLETED',
                    'SKIPPED',
                    'EXPIRED',
                    'DEAD_LETTERED'
                )
            ),
            turn_snapshot TEXT CHECK (
                turn_snapshot IS NULL OR char_length(turn_snapshot) <= 4000
            ),
            snapshot_expires_at TIMESTAMPTZ,
            snapshot_scrubbed_at TIMESTAMPTZ,
            attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
            max_attempts INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
            next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            claimed_by_worker_id TEXT,
            locked_until TIMESTAMPTZ,
            last_error_code TEXT,
            last_error TEXT,
            candidates_extracted INTEGER NOT NULL DEFAULT 0 CHECK (candidates_extracted >= 0),
            committed_count INTEGER NOT NULL DEFAULT 0 CHECK (committed_count >= 0),
            clarification_count INTEGER NOT NULL DEFAULT 0 CHECK (clarification_count >= 0),
            skipped_sensitive_count INTEGER NOT NULL DEFAULT 0 CHECK (skipped_sensitive_count >= 0),
            completed_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (tenant_id, task_id, execution_id),
            FOREIGN KEY (tenant_id, owner_user_id)
                REFERENCES orbi_app.tenant_memberships(tenant_id, user_id),
            CONSTRAINT chk_memory_extraction_jobs_terminal_scrub CHECK (
                status NOT IN ('COMPLETED', 'SKIPPED', 'EXPIRED', 'DEAD_LETTERED')
                OR turn_snapshot IS NULL
            ),
            CONSTRAINT chk_memory_extraction_jobs_snapshot_ttl CHECK (
                snapshot_expires_at IS NULL
                OR (
                    snapshot_expires_at >= created_at
                    AND snapshot_expires_at <= created_at + INTERVAL '24 hours'
                )
            )
        )
        """
    )

    # Enforce at the DB layer that retries can NEVER extend snapshot_expires_at past original creation TTL.
    op.execute(
        """
        CREATE OR REPLACE FUNCTION orbi_memory.enforce_extraction_snapshot_ttl_immutable()
        RETURNS TRIGGER AS $$
        BEGIN
            IF OLD.snapshot_expires_at IS NOT NULL
               AND NEW.snapshot_expires_at IS NOT NULL
               AND NEW.snapshot_expires_at > OLD.snapshot_expires_at THEN
                RAISE EXCEPTION 'snapshot_expires_at cannot be extended after job creation';
            END IF;
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_memory_extraction_jobs_immutable_ttl
            BEFORE UPDATE ON orbi_memory.memory_extraction_jobs
            FOR EACH ROW
            EXECUTE FUNCTION orbi_memory.enforce_extraction_snapshot_ttl_immutable()
        """
    )

    op.execute(
        """
        CREATE INDEX idx_memory_extraction_jobs_due
            ON orbi_memory.memory_extraction_jobs (status, next_attempt_at, locked_until, created_at)
            WHERE status IN ('PENDING', 'PROCESSING')
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_extraction_jobs_snapshot_expiry
            ON orbi_memory.memory_extraction_jobs (snapshot_expires_at)
            WHERE turn_snapshot IS NOT NULL
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_extraction_jobs_terminal_cleanup
            ON orbi_memory.memory_extraction_jobs (completed_at)
            WHERE status IN ('COMPLETED', 'SKIPPED', 'EXPIRED', 'DEAD_LETTERED')
        """
    )


def downgrade() -> None:
    """Revert M6.5 Stage 1 schema additions cleanly."""
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_extraction_jobs_terminal_cleanup")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_extraction_jobs_snapshot_expiry")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_extraction_jobs_due")
    op.execute(
        """
        DROP TRIGGER IF EXISTS trg_memory_extraction_jobs_immutable_ttl
            ON orbi_memory.memory_extraction_jobs
        """
    )
    op.execute("DROP FUNCTION IF EXISTS orbi_memory.enforce_extraction_snapshot_ttl_immutable()")
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_extraction_jobs")

    op.execute("DROP INDEX IF EXISTS orbi_app.uq_task_lifecycle_outbox_memory_extraction_once")
    op.execute(
        """
        DELETE FROM orbi_app.task_lifecycle_outbox
        WHERE event_type = 'MEMORY_EXTRACTION_REQUESTED'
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
        DELETE FROM orbi_memory.memory_resolution_candidates
        WHERE original_trust_tier = 'user_inferred'
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_resolution_candidates
            DROP CONSTRAINT IF EXISTS memory_resolution_candidates_original_trust_tier_check
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_resolution_candidates
            ADD CONSTRAINT memory_resolution_candidates_original_trust_tier_check CHECK (
                original_trust_tier IN ('user_explicit', 'system_verified', 'untrusted_external')
            )
        """
    )

    op.execute(
        """
        DELETE FROM orbi_memory.memory_units
        WHERE trust_tier = 'user_inferred'
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_units
            DROP CONSTRAINT IF EXISTS memory_units_trust_tier_check
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_units
            ADD CONSTRAINT memory_units_trust_tier_check CHECK (
                trust_tier IN ('user_explicit', 'system_verified', 'untrusted_external')
            )
        """
    )
