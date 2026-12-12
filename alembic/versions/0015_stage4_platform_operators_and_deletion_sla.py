"""MOD-10 M6.7 Stage 4: Global platform operators, decommission state machine, and deletion deferral SLA.

Revision ID: 0015_stage4_decomm_and_del_sla
Revises: 0014_memory_projection_lifecycle
Create Date: 2026-12-13 00:15:00

Additive, cleanly reversible schema changes for M6.7 Stage 4:
1. ``orbi_app.platform_operators`` — PostgreSQL defense-in-depth mirror for global
   platform-operator authorization (strictly isolated from tenant OWNER / tenant#admin).
2. ``orbi_memory.memory_global_operator_consumed_capabilities`` — single-use L8 capability
   consumption table for global (non-tenant-scoped) projection decommissioning actions.
3. ``orbi_memory.memory_projection_decommission_ops`` — durable crash-consistent state machine
   (``REQUESTED -> SEALING -> SEALED_NOT_EMPTY / SEALED_VERIFIED -> COMMITTED``, plus
   ``FAILED_PRE_SEAL`` and ``SUPERSEDED_BY_BREAK_GLASS``) for irreversible adapter sealing.
4. ``orbi_memory.memory_sync_outbox.deferral_count`` — explicit bounded-deferral counter so
   expected projection lag and active-ACL quiescence never consume hard-failure retry budget
   and ``attempt_count`` remains strictly monotonic.
5. ``orbi_memory.memory_deletion_requests.propagation_sla_deadline_at`` — durable wall-clock
   SLA deadline after which prolonged projection lag surfaces ``FAILED_REQUIRES_RECONCILIATION``
   while keeping the ``DELETE`` outbox event recoverable.
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0015_stage4_decomm_and_del_sla"
down_revision: Union[str, Sequence[str], None] = "0014_memory_projection_lifecycle"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Apply M6.7 Stage 4 additive schema tables, columns, constraints, and indexes."""
    # ------------------------------------------------------------------
    # 1. orbi_app.platform_operators: explicit global platform-operator authority
    # ------------------------------------------------------------------
    op.execute(
        """
        CREATE TABLE orbi_app.platform_operators (
            user_id UUID PRIMARY KEY REFERENCES orbi_app.users(user_id) ON DELETE CASCADE,
            role TEXT NOT NULL CHECK (role IN ('PROJECTION_OPERATOR', 'PLATFORM_ADMIN')),
            status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'REVOKED')),
            granted_by TEXT NOT NULL CHECK (length(btrim(granted_by)) > 0),
            granted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            revoked_at TIMESTAMPTZ,
            CONSTRAINT platform_operators_revoked_at_check CHECK (
                (status = 'ACTIVE' AND revoked_at IS NULL)
                OR (status = 'REVOKED' AND revoked_at IS NOT NULL)
            )
        )
        """
    )

    # ------------------------------------------------------------------
    # 2. orbi_memory.memory_global_operator_consumed_capabilities: L8 single-use store
    # ------------------------------------------------------------------
    op.execute(
        """
        CREATE TABLE orbi_memory.memory_global_operator_consumed_capabilities (
            capability_id UUID PRIMARY KEY,
            allowed_action TEXT NOT NULL CHECK (
                allowed_action IN (
                    'DECOMMISSION_VERIFIED_EMPTY',
                    'RESUME_DECOMMISSION_VERIFIED_EMPTY',
                    'DECOMMISSION_BREAK_GLASS_GENERATION',
                    'DECOMMISSION_BREAK_GLASS_ENTIRE_PROJECTION'
                )
            ),
            projection_name TEXT NOT NULL CHECK (length(btrim(projection_name)) > 0),
            generation_id BIGINT CHECK (generation_id IS NULL OR generation_id >= 1),
            operator_user_id UUID NOT NULL REFERENCES orbi_app.users(user_id),
            issued_at TIMESTAMPTZ NOT NULL,
            expires_at TIMESTAMPTZ NOT NULL,
            consumed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            CONSTRAINT memory_global_cap_window_check CHECK (expires_at > issued_at)
        )
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_global_cap_expires
            ON orbi_memory.memory_global_operator_consumed_capabilities (expires_at)
        """
    )

    # ------------------------------------------------------------------
    # 3. orbi_memory.memory_projection_decommission_ops: durable crash-consistent state machine
    # ------------------------------------------------------------------
    op.execute(
        """
        CREATE TABLE orbi_memory.memory_projection_decommission_ops (
            decommission_op_id UUID PRIMARY KEY,
            projection_name TEXT NOT NULL CHECK (length(btrim(projection_name)) > 0),
            generation_id BIGINT NOT NULL CHECK (generation_id >= 1),
            action TEXT NOT NULL CHECK (action IN ('DECOMMISSION_VERIFIED_EMPTY')),
            status TEXT NOT NULL CHECK (
                status IN (
                    'REQUESTED',
                    'SEALING',
                    'SEALED_NOT_EMPTY',
                    'SEALED_VERIFIED',
                    'COMMITTED',
                    'FAILED_PRE_SEAL',
                    'SUPERSEDED_BY_BREAK_GLASS'
                )
            ),
            initiated_by_user_id UUID NOT NULL REFERENCES orbi_app.users(user_id),
            initiated_by_principal TEXT NOT NULL CHECK (length(btrim(initiated_by_principal)) > 0),
            capability_id UUID NOT NULL UNIQUE
                REFERENCES orbi_memory.memory_global_operator_consumed_capabilities(capability_id),
            resume_capability_id UUID UNIQUE
                REFERENCES orbi_memory.memory_global_operator_consumed_capabilities(capability_id),
            correlation_id UUID NOT NULL,
            target_created_at_snapshot TIMESTAMPTZ NOT NULL,
            build_id_snapshot UUID,
            reason TEXT,
            sealed_at TIMESTAMPTZ,
            verified_empty_at TIMESTAMPTZ,
            verified_empty_evidence JSONB CHECK (
                verified_empty_evidence IS NULL
                OR jsonb_typeof(verified_empty_evidence) = 'object'
            ),
            attempt_count INTEGER NOT NULL DEFAULT 1 CHECK (attempt_count >= 1),
            last_error TEXT,
            committed_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX uq_memory_proj_decomm_ops_active
            ON orbi_memory.memory_projection_decommission_ops (projection_name, generation_id)
            WHERE status IN ('REQUESTED', 'SEALING', 'SEALED_NOT_EMPTY', 'SEALED_VERIFIED')
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_proj_decomm_ops_incomplete
            ON orbi_memory.memory_projection_decommission_ops (updated_at ASC, decommission_op_id ASC)
            WHERE status IN ('REQUESTED', 'SEALING', 'SEALED_NOT_EMPTY', 'SEALED_VERIFIED')
        """
    )

    # ------------------------------------------------------------------
    # 4. orbi_memory.memory_sync_outbox: deferral_count (monotonic attempt accounting)
    # ------------------------------------------------------------------
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            ADD COLUMN deferral_count INTEGER NOT NULL DEFAULT 0 CHECK (deferral_count >= 0)
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            ADD CONSTRAINT memory_sync_outbox_deferral_le_attempts_check
            CHECK (deferral_count <= attempt_count)
        """
    )

    # ------------------------------------------------------------------
    # 5. orbi_memory.memory_deletion_requests: durable propagation SLA deadline
    # ------------------------------------------------------------------
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_deletion_requests
            ADD COLUMN propagation_sla_deadline_at TIMESTAMPTZ
        """
    )


def downgrade() -> None:
    """Reverse M6.7 Stage 4 schema additions cleanly back to 0014."""
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_deletion_requests
            DROP COLUMN IF EXISTS propagation_sla_deadline_at
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            DROP CONSTRAINT IF EXISTS memory_sync_outbox_deferral_le_attempts_check,
            DROP COLUMN IF EXISTS deferral_count
        """
    )
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_proj_decomm_ops_incomplete")
    op.execute("DROP INDEX IF EXISTS orbi_memory.uq_memory_proj_decomm_ops_active")
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_projection_decommission_ops")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_global_cap_expires")
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_global_operator_consumed_capabilities")
    op.execute("DROP TABLE IF EXISTS orbi_app.platform_operators")
