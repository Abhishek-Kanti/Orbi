"""MOD-19 Phase 1: NOCA execution bridge tables and dual PostgreSQL concurrency constraints.

Implements the PostgreSQL foundation specified in ADR-015:
1. ``orbi_app.noca_desktop_targets`` — canonical physical/VM desktop identity (tenant-scoped).
2. ``orbi_app.noca_sandboxes`` — OpenShell sandbox identity mapped to a desktop target.
3. ``orbi_app.noca_executions`` — durable execution lifecycle, event cursor, 3-tier kill-switch
   state, stale-runner tracking, and TWO independent PostgreSQL partial unique indexes:
   - ``uq_noca_executions_one_active_per_sandbox`` (NOCA one-active-task-per-sandbox invariant)
   - ``uq_noca_executions_one_active_per_desktop_target`` (Orbi two-sandbox / one-desktop-target
     isolation invariant)
   plus a composite FK ``(sandbox_id, desktop_target_id)`` to ``noca_sandboxes`` preventing
   target-identity mismatch.
4. ``orbi_app.noca_hil_requests`` — durable correlation of NOCA HIL requests (tool approvals,
   clarifications, recovery prompts), idempotent dispatch state, and positive-evidence event seqs.

Revision ID: 0022_noca_execution_bridge
Revises: 0021_cm3_memory_category
Create Date: 2026-12-26
"""

from __future__ import annotations

from alembic import op

revision = "0022_noca_execution_bridge"
down_revision = "0021_cm3_memory_category"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS orbi_app.noca_desktop_targets (
            desktop_target_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            owner_user_id UUID NOT NULL REFERENCES orbi_app.users(user_id),
            slug TEXT NOT NULL CHECK (btrim(slug) <> ''),
            display_name TEXT NOT NULL CHECK (btrim(display_name) <> ''),
            host_identity TEXT NOT NULL CHECK (btrim(host_identity) <> ''),
            os_kind TEXT NOT NULL CHECK (os_kind IN ('windows', 'linux', 'macos')),
            controller_port INTEGER NOT NULL DEFAULT 8000
                CHECK (controller_port BETWEEN 1 AND 65535),
            companion_endpoint TEXT,
            status TEXT NOT NULL DEFAULT 'ACTIVE'
                CHECK (status IN ('ACTIVE', 'DRAINING', 'DISABLED')),
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb
                CHECK (jsonb_typeof(metadata) = 'object'),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CONSTRAINT uq_noca_desktop_targets_tenant_slug
                UNIQUE (tenant_id, slug),
            CONSTRAINT uq_noca_desktop_targets_tenant_host_identity
                UNIQUE (tenant_id, host_identity)
        );

        CREATE INDEX IF NOT EXISTS idx_noca_desktop_targets_tenant_status
            ON orbi_app.noca_desktop_targets (tenant_id, status);

        CREATE TABLE IF NOT EXISTS orbi_app.noca_sandboxes (
            sandbox_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            owner_user_id UUID NOT NULL REFERENCES orbi_app.users(user_id),
            desktop_target_id UUID NOT NULL
                REFERENCES orbi_app.noca_desktop_targets(desktop_target_id),
            sandbox_name TEXT NOT NULL CHECK (
                sandbox_name ~ '^[a-z0-9](?:[-a-z0-9]{0,17}[a-z0-9])?$'
            ),
            agent_runtime TEXT NOT NULL DEFAULT 'native'
                CHECK (agent_runtime IN ('native', 'codex')),
            openshell_workspace TEXT NOT NULL DEFAULT 'default'
                CHECK (btrim(openshell_workspace) <> ''),
            noca_version_pin TEXT NOT NULL DEFAULT 'v0.0.2'
                CHECK (btrim(noca_version_pin) <> ''),
            openshell_version_pin TEXT NOT NULL DEFAULT 'v0.1.4'
                CHECK (btrim(openshell_version_pin) <> ''),
            is_lite BOOLEAN NOT NULL DEFAULT FALSE,
            status TEXT NOT NULL DEFAULT 'READY'
                CHECK (status IN ('READY', 'DRAINING', 'OFFLINE', 'DECOMMISSIONED')),
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb
                CHECK (jsonb_typeof(metadata) = 'object'),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CONSTRAINT uq_noca_sandboxes_tenant_name
                UNIQUE (tenant_id, sandbox_name),
            CONSTRAINT uq_noca_sandboxes_id_target
                UNIQUE (sandbox_id, desktop_target_id)
        );

        CREATE INDEX IF NOT EXISTS idx_noca_sandboxes_desktop_target
            ON orbi_app.noca_sandboxes (desktop_target_id, status);

        CREATE INDEX IF NOT EXISTS idx_noca_sandboxes_tenant_status
            ON orbi_app.noca_sandboxes (tenant_id, status);

        CREATE TABLE IF NOT EXISTS orbi_app.noca_executions (
            execution_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            owner_user_id UUID NOT NULL REFERENCES orbi_app.users(user_id),
            orbi_task_id UUID REFERENCES orbi_app.tasks(task_id),
            sandbox_id UUID NOT NULL,
            desktop_target_id UUID NOT NULL,
            noca_task_id TEXT NOT NULL CHECK (
                noca_task_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'
            ),
            authorization_ref TEXT NOT NULL CHECK (btrim(authorization_ref) <> ''),
            status TEXT NOT NULL CHECK (
                status IN (
                    'QUEUED',
                    'STARTING',
                    'RUNNING',
                    'AWAITING_FEEDBACK',
                    'PAUSED',
                    'INTERRUPTED',
                    'RECOVERY_REQUIRED',
                    'STOPPING',
                    'COMPLETED',
                    'FAILED',
                    'STOPPED'
                )
            ),
            noca_reported_state TEXT,
            noca_revision BIGINT NOT NULL DEFAULT 0 CHECK (noca_revision >= 0),
            last_event_seq BIGINT NOT NULL DEFAULT 0 CHECK (last_event_seq >= 0),
            last_event_at TIMESTAMPTZ,
            last_polled_at TIMESTAMPTZ,
            stale_runner_suspected BOOLEAN NOT NULL DEFAULT FALSE,
            kill_switch_state TEXT NOT NULL DEFAULT 'NONE' CHECK (
                kill_switch_state IN (
                    'NONE',
                    'STOP_REQUESTED',
                    'NOCA_TASK_STOP_CONFIRMED',
                    'CONTROLLER_ACTIVITY_DRAINED',
                    'DESKTOP_INPUT_HALT_VERIFIED'
                )
            ),
            kill_switch_evidence JSONB NOT NULL DEFAULT '{}'::jsonb
                CHECK (jsonb_typeof(kill_switch_evidence) = 'object'),
            claimed_by_worker_id TEXT,
            lease_token UUID,
            lease_expires_at TIMESTAMPTZ,
            version BIGINT NOT NULL DEFAULT 1 CHECK (version >= 1),
            final_payload JSONB CHECK (
                final_payload IS NULL OR jsonb_typeof(final_payload) = 'object'
            ),
            error_code TEXT,
            error_message TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            completed_at TIMESTAMPTZ,
            CONSTRAINT fk_noca_executions_sandbox_and_target
                FOREIGN KEY (sandbox_id, desktop_target_id)
                REFERENCES orbi_app.noca_sandboxes(sandbox_id, desktop_target_id),
            CONSTRAINT uq_noca_executions_sandbox_noca_task_id
                UNIQUE (sandbox_id, noca_task_id)
        );

        -- Concurrency Invariant 1 (ADR-015 §2):
        -- At most ONE active execution per sandbox_id.
        CREATE UNIQUE INDEX IF NOT EXISTS uq_noca_executions_one_active_per_sandbox
            ON orbi_app.noca_executions (sandbox_id)
            WHERE status IN (
                'STARTING',
                'RUNNING',
                'AWAITING_FEEDBACK',
                'PAUSED',
                'INTERRUPTED',
                'RECOVERY_REQUIRED',
                'STOPPING'
            );

        -- Concurrency Invariant 2 (ADR-015 §2):
        -- At most ONE active execution per desktop_target_id across ALL sandboxes.
        CREATE UNIQUE INDEX IF NOT EXISTS uq_noca_executions_one_active_per_desktop_target
            ON orbi_app.noca_executions (desktop_target_id)
            WHERE status IN (
                'STARTING',
                'RUNNING',
                'AWAITING_FEEDBACK',
                'PAUSED',
                'INTERRUPTED',
                'RECOVERY_REQUIRED',
                'STOPPING'
            );

        CREATE INDEX IF NOT EXISTS idx_noca_executions_queued_fifo
            ON orbi_app.noca_executions (desktop_target_id, created_at ASC)
            WHERE status = 'QUEUED';

        CREATE INDEX IF NOT EXISTS idx_noca_executions_active_poll
            ON orbi_app.noca_executions (status, last_polled_at ASC NULLS FIRST)
            WHERE status IN (
                'STARTING',
                'RUNNING',
                'AWAITING_FEEDBACK',
                'PAUSED',
                'INTERRUPTED',
                'RECOVERY_REQUIRED',
                'STOPPING'
            );

        CREATE INDEX IF NOT EXISTS idx_noca_executions_orbi_task
            ON orbi_app.noca_executions (orbi_task_id)
            WHERE orbi_task_id IS NOT NULL;

        CREATE TABLE IF NOT EXISTS orbi_app.noca_hil_requests (
            hil_record_id UUID PRIMARY KEY,
            execution_id UUID NOT NULL
                REFERENCES orbi_app.noca_executions(execution_id) ON DELETE CASCADE,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id),
            noca_request_id TEXT NOT NULL CHECK (btrim(noca_request_id) <> ''),
            request_kind TEXT NOT NULL CHECK (
                request_kind IN ('TOOL_APPROVAL', 'CLARIFICATION', 'RECOVERY')
            ),
            question TEXT NOT NULL,
            approvals_payload JSONB NOT NULL DEFAULT '[]'::jsonb
                CHECK (jsonb_typeof(approvals_payload) = 'array'),
            noca_status TEXT NOT NULL CHECK (
                noca_status IN ('pending', 'answered', 'consumed', 'superseded')
            ),
            orbi_dispatch_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (
                orbi_dispatch_status IN (
                    'PENDING',
                    'DISPATCH_IN_FLIGHT',
                    'UNKNOWN_OUTCOME',
                    'ANSWERED_CONFIRMED',
                    'CONSUMED_CONFIRMED',
                    'SUPERSEDED',
                    'EXPIRED_ESCALATED'
                )
            ),
            dispatched_response JSONB CHECK (
                dispatched_response IS NULL OR jsonb_typeof(dispatched_response) = 'object'
            ),
            idempotency_key TEXT,
            response_recorded_seq BIGINT CHECK (
                response_recorded_seq IS NULL OR response_recorded_seq >= 1
            ),
            response_consumed_seq BIGINT CHECK (
                response_consumed_seq IS NULL OR response_consumed_seq >= 1
            ),
            superseded_seq BIGINT CHECK (
                superseded_seq IS NULL OR superseded_seq >= 1
            ),
            expires_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CONSTRAINT uq_noca_hil_requests_exec_req_id
                UNIQUE (execution_id, noca_request_id)
        );

        CREATE INDEX IF NOT EXISTS idx_noca_hil_requests_exec_status
            ON orbi_app.noca_hil_requests (execution_id, noca_status, orbi_dispatch_status);

        CREATE INDEX IF NOT EXISTS idx_noca_hil_requests_pending_expiry
            ON orbi_app.noca_hil_requests (expires_at ASC)
            WHERE expires_at IS NOT NULL
              AND orbi_dispatch_status = 'PENDING';
        """
    )


def downgrade() -> None:
    op.execute(
        """
        DROP INDEX IF EXISTS orbi_app.idx_noca_hil_requests_pending_expiry;
        DROP INDEX IF EXISTS orbi_app.idx_noca_hil_requests_exec_status;
        DROP TABLE IF EXISTS orbi_app.noca_hil_requests;

        DROP INDEX IF EXISTS orbi_app.idx_noca_executions_orbi_task;
        DROP INDEX IF EXISTS orbi_app.idx_noca_executions_active_poll;
        DROP INDEX IF EXISTS orbi_app.idx_noca_executions_queued_fifo;
        DROP INDEX IF EXISTS orbi_app.uq_noca_executions_one_active_per_desktop_target;
        DROP INDEX IF EXISTS orbi_app.uq_noca_executions_one_active_per_sandbox;
        DROP TABLE IF EXISTS orbi_app.noca_executions;

        DROP INDEX IF EXISTS orbi_app.idx_noca_sandboxes_tenant_status;
        DROP INDEX IF EXISTS orbi_app.idx_noca_sandboxes_desktop_target;
        DROP TABLE IF EXISTS orbi_app.noca_sandboxes;

        DROP INDEX IF EXISTS orbi_app.idx_noca_desktop_targets_tenant_status;
        DROP TABLE IF EXISTS orbi_app.noca_desktop_targets;
        """
    )
