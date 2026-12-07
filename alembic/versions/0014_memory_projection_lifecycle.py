"""MOD-10 M6.7 Stage 1: Graph projection lifecycle schema, multi-consumer outbox, and legacy remediation.

Revision ID: 0014_memory_projection_lifecycle
Revises: 0013_conversation_context
Create Date: 2026-12-08 00:00:00

Downgrade semantics (approved M6.7 v5 §5.3):
- Schema-reversible, NOT data-semantic-lossless once post-0014 traffic occurs.
- Pre-0014 legacy PENDING METADATA_UPDATE and RETIRE_BELIEF rows stamped with
  ``last_error = 'M6_7_LEGACY_UNCONSUMED_REMEDIATED'`` are restored to PENDING on immediate
  pre-traffic downgrade.
- Post-0014 GRAPH_* outbox rows, new projection/deletion-target tables, source_version,
  deletion_completed_at, pg_graph_done, and openfga_hygiene_* columns are dropped on downgrade,
  and any remaining post-0014 CANCELLED non-graph outbox rows are collapsed into PROCESSED.
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0014_memory_projection_lifecycle"
down_revision: Union[str, Sequence[str], None] = "0013_conversation_context"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_LEGACY_REMEDIATION_MARKER = "M6_7_LEGACY_UNCONSUMED_REMEDIATED"


def upgrade() -> None:
    """Apply M6.7 Stage 1 additive schema changes, indexes, and legacy outbox remediation."""
    # ------------------------------------------------------------------
    # 1. orbi_memory.memory_units: source_version, deletion_completed_at,
    #    and durable recurring OpenFGA tombstone hygiene columns + indexes
    # ------------------------------------------------------------------
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_units
            ADD COLUMN source_version BIGINT NOT NULL DEFAULT 1 CHECK (source_version >= 1),
            ADD COLUMN deletion_completed_at TIMESTAMPTZ,
            ADD COLUMN openfga_hygiene_state TEXT NOT NULL DEFAULT 'CLEAN' CHECK (
                openfga_hygiene_state IN ('CLEAN', 'REPAIR_PENDING')
            ),
            ADD COLUMN openfga_hygiene_checked_at TIMESTAMPTZ,
            ADD COLUMN openfga_hygiene_last_error TEXT
        """
    )

    op.execute(
        """
        UPDATE orbi_memory.memory_units u
        SET deletion_completed_at = COALESCE(
            (
                SELECT r.completed_at
                FROM orbi_memory.memory_deletion_requests r
                WHERE r.tenant_id = u.tenant_id
                  AND r.deletion_request_id = u.deletion_request_id
            ),
            u.deleted_at,
            u.updated_at
        )
        WHERE u.deletion_state = 'COMPLETED'
          AND u.deletion_completed_at IS NULL
        """
    )

    op.execute(
        """
        CREATE INDEX idx_memory_units_openfga_hygiene_repair
            ON orbi_memory.memory_units (openfga_hygiene_checked_at ASC NULLS FIRST, memory_unit_id ASC)
            WHERE deletion_state = 'COMPLETED' AND openfga_hygiene_state = 'REPAIR_PENDING'
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_units_openfga_hygiene_clean
            ON orbi_memory.memory_units (openfga_hygiene_checked_at ASC NULLS FIRST, memory_unit_id ASC)
            WHERE deletion_state = 'COMPLETED' AND openfga_hygiene_state = 'CLEAN'
        """
    )

    # ------------------------------------------------------------------
    # 2. orbi_memory.memory_sync_outbox: multi-consumer routing, event_seq,
    #    source_version, lease_token, cancel_requested, CANCELLED status,
    #    backfill, legacy remediation, and targeted indexes
    # ------------------------------------------------------------------
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            ADD COLUMN event_seq BIGSERIAL NOT NULL,
            ADD COLUMN target_consumer TEXT NOT NULL DEFAULT 'LEGACY',
            ADD COLUMN target_projection_name TEXT,
            ADD COLUMN generation_id BIGINT CHECK (generation_id IS NULL OR generation_id >= 1),
            ADD COLUMN source_version BIGINT NOT NULL DEFAULT 1 CHECK (source_version >= 1),
            ADD COLUMN lease_token UUID,
            ADD COLUMN cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
            ADD COLUMN cancel_requested_at TIMESTAMPTZ
        """
    )

    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            ADD CONSTRAINT memory_sync_outbox_target_consumer_check CHECK (
                target_consumer IN (
                    'ACL',
                    'EMBEDDING',
                    'GRAPH_PROJECTION',
                    'DELETION_COORDINATOR',
                    'LEGACY'
                )
            )
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            ADD CONSTRAINT memory_sync_outbox_target_projection_check CHECK (
                (
                    target_consumer = 'GRAPH_PROJECTION'
                    AND target_projection_name IS NOT NULL
                    AND length(btrim(target_projection_name)) > 0
                )
                OR (
                    target_consumer <> 'GRAPH_PROJECTION'
                    AND target_projection_name IS NULL
                )
            )
        """
    )

    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            DROP CONSTRAINT IF EXISTS memory_sync_outbox_op_type_check
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            ADD CONSTRAINT memory_sync_outbox_op_type_check CHECK (
                op_type IN (
                    'UPSERT',
                    'METADATA_UPDATE',
                    'RETIRE_BELIEF',
                    'DELETE',
                    'ACL_UPDATE',
                    'GRAPH_UPSERT',
                    'GRAPH_RETIRE',
                    'GRAPH_DELETE'
                )
            )
        """
    )

    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            DROP CONSTRAINT IF EXISTS memory_sync_outbox_status_check
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            ADD CONSTRAINT memory_sync_outbox_status_check CHECK (
                status IN ('PENDING', 'PROCESSING', 'PROCESSED', 'CANCELLED', 'DEAD_LETTERED')
            )
        """
    )

    # Backfill explicit target_consumer routing for pre-0014 rows.
    op.execute(
        """
        UPDATE orbi_memory.memory_sync_outbox
        SET target_consumer = 'ACL'
        WHERE op_type = 'ACL_UPDATE'
          AND target_consumer = 'LEGACY'
        """
    )
    op.execute(
        """
        UPDATE orbi_memory.memory_sync_outbox
        SET target_consumer = 'EMBEDDING'
        WHERE op_type = 'UPSERT'
          AND target_consumer = 'LEGACY'
        """
    )
    op.execute(
        """
        UPDATE orbi_memory.memory_sync_outbox
        SET target_consumer = 'DELETION_COORDINATOR'
        WHERE op_type = 'DELETE'
          AND target_consumer = 'LEGACY'
        """
    )

    # Remediate pre-0014 unconsumed PENDING METADATA_UPDATE & RETIRE_BELIEF rows cleanly.
    op.execute(
        f"""
        UPDATE orbi_memory.memory_sync_outbox
        SET status = 'CANCELLED',
            target_consumer = 'LEGACY',
            processed_at = COALESCE(processed_at, now()),
            last_error = '{_LEGACY_REMEDIATION_MARKER}',
            updated_at = now()
        WHERE op_type IN ('METADATA_UPDATE', 'RETIRE_BELIEF')
          AND status = 'PENDING'
        """
    )

    op.execute(
        """
        CREATE UNIQUE INDEX uq_memory_sync_outbox_event_seq
            ON orbi_memory.memory_sync_outbox (event_seq)
        """
    )
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_sync_outbox_pending")
    op.execute(
        """
        CREATE INDEX idx_memory_sync_outbox_consumer_due
            ON orbi_memory.memory_sync_outbox (
                target_consumer,
                target_projection_name,
                generation_id,
                status,
                next_attempt_at,
                locked_until,
                event_seq
            )
            WHERE status IN ('PENDING', 'PROCESSING')
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_sync_outbox_unit_consumer
            ON orbi_memory.memory_sync_outbox (
                tenant_id,
                memory_unit_id,
                target_consumer,
                status
            )
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_sync_outbox_deletion_req
            ON orbi_memory.memory_sync_outbox (
                tenant_id,
                (payload ->> 'deletion_request_id')
            )
            WHERE op_type IN ('DELETE', 'GRAPH_DELETE')
        """
    )

    # ------------------------------------------------------------------
    # 3. orbi_memory.memory_deletion_requests: pg_graph_done decoupling
    # ------------------------------------------------------------------
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_deletion_requests
            ADD COLUMN pg_graph_done BOOLEAN NOT NULL DEFAULT FALSE
        """
    )
    op.execute(
        """
        UPDATE orbi_memory.memory_deletion_requests
        SET pg_graph_done = TRUE
        WHERE graph_recomputed_done = TRUE
          AND pg_graph_done = FALSE
        """
    )

    # ------------------------------------------------------------------
    # 4. orbi_memory.memory_projection_targets: derived projection registry
    # ------------------------------------------------------------------
    op.execute(
        """
        CREATE TABLE orbi_memory.memory_projection_targets (
            projection_name TEXT PRIMARY KEY CHECK (length(btrim(projection_name)) > 0),
            projection_kind TEXT NOT NULL CHECK (projection_kind IN ('DERIVED_GRAPH')),
            backend_type TEXT NOT NULL CHECK (length(btrim(backend_type)) > 0),
            status TEXT NOT NULL DEFAULT 'DISABLED' CHECK (
                status IN ('DISABLED', 'REBUILDING', 'SHADOW', 'ACTIVE', 'DRAINING')
            ),
            active_generation_id BIGINT NOT NULL DEFAULT 0 CHECK (active_generation_id >= 0),
            serving_generation_id BIGINT CHECK (
                serving_generation_id IS NULL OR serving_generation_id >= 1
            ),
            decommissioned_at TIMESTAMPTZ,
            decommission_proof TEXT CHECK (
                decommission_proof IS NULL
                OR decommission_proof IN ('VERIFIED_EMPTY', 'OPERATOR_ATTESTED_DESTROYED')
            ),
            decommission_reason TEXT,
            last_verified_at TIMESTAMPTZ,
            last_drift_count INTEGER NOT NULL DEFAULT 0 CHECK (last_drift_count >= 0),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CONSTRAINT memory_projection_targets_decommission_reason_check CHECK (
                decommission_proof IS DISTINCT FROM 'OPERATOR_ATTESTED_DESTROYED'
                OR (
                    decommission_reason IS NOT NULL
                    AND length(btrim(decommission_reason, E' \\t\\n\\r\\f' || chr(11))) > 0
                )
            )
        )
        """
    )

    # ------------------------------------------------------------------
    # 5. orbi_memory.memory_projection_builds: resumable rebuild tracking
    # ------------------------------------------------------------------
    op.execute(
        """
        CREATE TABLE orbi_memory.memory_projection_builds (
            build_id UUID PRIMARY KEY,
            projection_name TEXT NOT NULL
                REFERENCES orbi_memory.memory_projection_targets(projection_name)
                ON DELETE CASCADE,
            generation_id BIGINT NOT NULL CHECK (generation_id >= 1),
            tenant_id UUID,
            status TEXT NOT NULL CHECK (
                status IN (
                    'INITIALIZING',
                    'BARRIER_A_WAIT',
                    'SNAPSHOTTING',
                    'BARRIER_C_WAIT',
                    'CATCHING_UP',
                    'VERIFYING',
                    'READY',
                    'FAILED',
                    'CANCELLED'
                )
            ),
            barrier_a_xmax BIGINT,
            barrier_c_xmax BIGINT,
            cursor_tenant_id UUID,
            cursor_memory_unit_id UUID,
            units_scanned BIGINT NOT NULL DEFAULT 0 CHECK (units_scanned >= 0),
            units_projected BIGINT NOT NULL DEFAULT 0 CHECK (units_projected >= 0),
            cutover_attempts INTEGER NOT NULL DEFAULT 0 CHECK (cutover_attempts >= 0),
            claimed_by_worker_id TEXT,
            lease_token UUID,
            locked_until TIMESTAMPTZ,
            last_error TEXT,
            started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            completed_at TIMESTAMPTZ,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX uq_memory_projection_builds_active_per_target
            ON orbi_memory.memory_projection_builds (projection_name)
            WHERE status IN (
                'INITIALIZING',
                'BARRIER_A_WAIT',
                'SNAPSHOTTING',
                'BARRIER_C_WAIT',
                'CATCHING_UP',
                'VERIFYING'
            )
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_projection_builds_target_gen
            ON orbi_memory.memory_projection_builds (projection_name, generation_id DESC)
        """
    )

    # ------------------------------------------------------------------
    # 6. orbi_memory.memory_deletion_target_states: generation-scoped
    #    deletion receipts per (deletion_request_id, projection_name, generation_id)
    # ------------------------------------------------------------------
    op.execute(
        """
        CREATE TABLE orbi_memory.memory_deletion_target_states (
            deletion_request_id UUID NOT NULL
                REFERENCES orbi_memory.memory_deletion_requests(deletion_request_id)
                ON DELETE CASCADE,
            tenant_id UUID NOT NULL,
            projection_name TEXT NOT NULL CHECK (length(btrim(projection_name)) > 0),
            generation_id BIGINT NOT NULL CHECK (generation_id >= 1),
            target_status_at_capture TEXT NOT NULL CHECK (
                target_status_at_capture IN (
                    'DISABLED',
                    'REBUILDING',
                    'SHADOW',
                    'ACTIVE',
                    'DRAINING'
                )
            ),
            status TEXT NOT NULL DEFAULT 'PENDING' CHECK (
                status IN (
                    'PENDING',
                    'PRUNED',
                    'VERIFIED_ABSENT',
                    'DECOMMISSIONED_VERIFIED',
                    'FAILED_REQUIRES_RECONCILIATION'
                )
            ),
            attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
            verified_absent_at TIMESTAMPTZ,
            last_error TEXT,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (deletion_request_id, projection_name, generation_id)
        )
        """
    )
    op.execute(
        """
        CREATE INDEX idx_memory_deletion_target_states_target_gen
            ON orbi_memory.memory_deletion_target_states (
                projection_name,
                generation_id,
                status
            )
        """
    )


def downgrade() -> None:
    """Revert M6.7 Stage 1 schema changes (schema-reversible; data-semantic-lossy post-traffic)."""
    # 1. Drop new projection & generation-scoped deletion receipt tables.
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_deletion_target_states_target_gen")
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_deletion_target_states")

    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_projection_builds_target_gen")
    op.execute("DROP INDEX IF EXISTS orbi_memory.uq_memory_projection_builds_active_per_target")
    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_projection_builds")

    op.execute("DROP TABLE IF EXISTS orbi_memory.memory_projection_targets")

    # 2. Revert orbi_memory.memory_deletion_requests.pg_graph_done.
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_deletion_requests
            DROP COLUMN IF EXISTS pg_graph_done
        """
    )

    # 3. Revert orbi_memory.memory_sync_outbox per v5 §5.3 semantics:
    #    - Restore stamped pre-0014 legacy remediated rows to PENDING.
    #    - Drop post-0014 GRAPH_* rows.
    #    - Collapse remaining post-0014 CANCELLED rows into PROCESSED.
    op.execute(
        f"""
        UPDATE orbi_memory.memory_sync_outbox
        SET status = 'PENDING',
            processed_at = NULL,
            last_error = NULL,
            updated_at = now()
        WHERE op_type IN ('METADATA_UPDATE', 'RETIRE_BELIEF')
          AND status = 'CANCELLED'
          AND last_error = '{_LEGACY_REMEDIATION_MARKER}'
        """
    )
    op.execute(
        """
        DELETE FROM orbi_memory.memory_sync_outbox
        WHERE op_type IN ('GRAPH_UPSERT', 'GRAPH_RETIRE', 'GRAPH_DELETE')
        """
    )
    op.execute(
        """
        UPDATE orbi_memory.memory_sync_outbox
        SET status = 'PROCESSED',
            processed_at = COALESCE(processed_at, now()),
            updated_at = now()
        WHERE status = 'CANCELLED'
        """
    )

    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_sync_outbox_deletion_req")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_sync_outbox_unit_consumer")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_sync_outbox_consumer_due")
    op.execute("DROP INDEX IF EXISTS orbi_memory.uq_memory_sync_outbox_event_seq")

    op.execute(
        """
        CREATE INDEX idx_memory_sync_outbox_pending
            ON orbi_memory.memory_sync_outbox (status, next_attempt_at, locked_until, created_at)
            WHERE status IN ('PENDING', 'PROCESSING')
        """
    )

    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            DROP CONSTRAINT IF EXISTS memory_sync_outbox_status_check
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            ADD CONSTRAINT memory_sync_outbox_status_check CHECK (
                status IN ('PENDING', 'PROCESSING', 'PROCESSED', 'DEAD_LETTERED')
            )
        """
    )

    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            DROP CONSTRAINT IF EXISTS memory_sync_outbox_op_type_check
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            ADD CONSTRAINT memory_sync_outbox_op_type_check CHECK (
                op_type IN ('UPSERT', 'METADATA_UPDATE', 'RETIRE_BELIEF', 'DELETE', 'ACL_UPDATE')
            )
        """
    )

    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            DROP CONSTRAINT IF EXISTS memory_sync_outbox_target_projection_check,
            DROP CONSTRAINT IF EXISTS memory_sync_outbox_target_consumer_check
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_sync_outbox
            DROP COLUMN IF EXISTS cancel_requested_at,
            DROP COLUMN IF EXISTS cancel_requested,
            DROP COLUMN IF EXISTS lease_token,
            DROP COLUMN IF EXISTS source_version,
            DROP COLUMN IF EXISTS generation_id,
            DROP COLUMN IF EXISTS target_projection_name,
            DROP COLUMN IF EXISTS target_consumer,
            DROP COLUMN IF EXISTS event_seq
        """
    )

    # 4. Revert orbi_memory.memory_units additions & partial hygiene indexes.
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_units_openfga_hygiene_clean")
    op.execute("DROP INDEX IF EXISTS orbi_memory.idx_memory_units_openfga_hygiene_repair")
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_units
            DROP COLUMN IF EXISTS openfga_hygiene_last_error,
            DROP COLUMN IF EXISTS openfga_hygiene_checked_at,
            DROP COLUMN IF EXISTS openfga_hygiene_state,
            DROP COLUMN IF EXISTS deletion_completed_at,
            DROP COLUMN IF EXISTS source_version
        """
    )
