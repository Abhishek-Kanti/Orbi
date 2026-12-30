"""MOD-19 Phase 3 P3-0B: Shared desktop ownership locks, canonical desktop IDs, and break-glass ledger.

Implements:
1. Additive ``canonical_desktop_id`` column on ``orbi_app.noca_desktop_targets`` (backfilled
   deterministically for existing rows).
2. Global ``orbi_app.desktop_control_leases`` table enforcing cross-tenant, cross-worker,
   cross-sandbox, cross-backend (``MOD14_COMPANION`` vs ``MOD19_NOCA``) exclusive desktop
   ownership keyed by ``canonical_desktop_id`` with monotonic ``generation_id`` fencing and
   explicit ``ACTIVE`` / ``UNCERTAIN_HELD`` / ``FREE`` invariants.
3. Additive ``noca.execution.force_close_destroyed`` action on ``ck_noca_consumed_grants_action``
   and append-only idempotent/replay-protected ``orbi_app.noca_force_close_ops`` ledger.
4. Least-privilege ACL hardening (F-02) for ``orbi_app_runtime`` and ``PUBLIC`` revocations.

Revision ID: 0024_noca_p30b_desktop_locks
Revises: 0023_noca_p2_idemp_reconcile
Create Date: 2026-12-30
"""

from __future__ import annotations

from alembic import op

revision = "0024_noca_p30b_desktop_locks"
down_revision = "0023_noca_p2_idemp_reconcile"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        -- 1. Canonical desktop target identity on noca_desktop_targets
        ALTER TABLE orbi_app.noca_desktop_targets
            ADD COLUMN canonical_desktop_id TEXT;

        UPDATE orbi_app.noca_desktop_targets
        SET canonical_desktop_id = CASE
            WHEN lower(btrim(host_identity)) IN (
                'localhost', '127.0.0.1', '::1', '[::1]', '0.0.0.0',
                'host.docker.internal', 'host.openshell.internal'
            ) THEN 'desktop:local:localhost'
            ELSE 'desktop:remote:' || regexp_replace(lower(btrim(host_identity)), '\\.+$', '')
        END
        WHERE canonical_desktop_id IS NULL;

        ALTER TABLE orbi_app.noca_desktop_targets
            ALTER COLUMN canonical_desktop_id SET NOT NULL,
            ADD CONSTRAINT ck_noca_desktop_targets_canonical_nonblank
                CHECK (btrim(canonical_desktop_id) <> '');

        CREATE INDEX idx_noca_desktop_targets_canonical
            ON orbi_app.noca_desktop_targets (canonical_desktop_id);

        -- 2. Global shared desktop ownership table (MOD-14 <-> MOD-19)
        CREATE TABLE orbi_app.desktop_control_leases (
            canonical_desktop_id TEXT PRIMARY KEY
                CHECK (btrim(canonical_desktop_id) <> ''),
            generation_id BIGINT NOT NULL DEFAULT 1
                CHECK (generation_id >= 1),
            status TEXT NOT NULL DEFAULT 'FREE'
                CHECK (status IN ('FREE', 'ACTIVE', 'UNCERTAIN_HELD')),
            owner_backend TEXT
                CHECK (owner_backend IS NULL OR owner_backend IN ('MOD14_COMPANION', 'MOD19_NOCA')),
            owner_worker_id TEXT
                CHECK (owner_worker_id IS NULL OR btrim(owner_worker_id) <> ''),
            owner_token UUID,
            owner_tenant_id UUID REFERENCES orbi_app.tenants(tenant_id) ON DELETE RESTRICT,
            owner_user_id UUID REFERENCES orbi_app.users(user_id) ON DELETE RESTRICT,
            owner_execution_id UUID,
            owner_sandbox_id UUID,
            owner_task_id UUID,
            lease_expires_at TIMESTAMPTZ,
            uncertain_reason TEXT,
            last_evidence JSONB NOT NULL DEFAULT '{}'::jsonb
                CHECK (jsonb_typeof(last_evidence) = 'object'),
            acquired_at TIMESTAMPTZ,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT pg_catalog.clock_timestamp(),
            CONSTRAINT ck_desktop_control_leases_state_owner_coherence CHECK (
                (
                    status = 'FREE'
                    AND owner_backend IS NULL
                    AND owner_worker_id IS NULL
                    AND owner_token IS NULL
                    AND owner_execution_id IS NULL
                    AND owner_sandbox_id IS NULL
                    AND owner_task_id IS NULL
                    AND lease_expires_at IS NULL
                    AND uncertain_reason IS NULL
                )
                OR (
                    status IN ('ACTIVE', 'UNCERTAIN_HELD')
                    AND owner_backend IS NOT NULL
                    AND owner_worker_id IS NOT NULL
                    AND owner_token IS NOT NULL
                    AND acquired_at IS NOT NULL
                    AND (status <> 'UNCERTAIN_HELD' OR (uncertain_reason IS NOT NULL AND btrim(uncertain_reason) <> ''))
                )
            )
        );

        CREATE INDEX idx_desktop_control_leases_status_backend
            ON orbi_app.desktop_control_leases (status, owner_backend)
            WHERE status <> 'FREE';

        CREATE INDEX idx_desktop_control_leases_execution
            ON orbi_app.desktop_control_leases (owner_execution_id)
            WHERE owner_execution_id IS NOT NULL;

        -- 3. Extend noca_consumed_grants allowed actions for P3-0B break-glass
        ALTER TABLE orbi_app.noca_consumed_grants
            DROP CONSTRAINT ck_noca_consumed_grants_action,
            ADD CONSTRAINT ck_noca_consumed_grants_action CHECK (
                action IN (
                    'noca.target.register', 'noca.sandbox.register', 'noca.execution.request',
                    'noca.execution.pause', 'noca.execution.stop', 'noca.execution.scrub_query',
                    'noca.execution.reconcile_observe', 'noca.execution.reconcile_resume',
                    'noca.execution.read_live', 'noca.hil.respond',
                    'noca.execution.force_close_destroyed'
                )
            );

        -- 4. Append-only idempotent & replay-protected break-glass ledger
        CREATE TABLE orbi_app.noca_force_close_ops (
            force_close_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE RESTRICT,
            execution_id UUID NOT NULL REFERENCES orbi_app.noca_executions(execution_id) ON DELETE RESTRICT,
            sandbox_id UUID NOT NULL REFERENCES orbi_app.noca_sandboxes(sandbox_id) ON DELETE RESTRICT,
            desktop_target_id UUID NOT NULL REFERENCES orbi_app.noca_desktop_targets(desktop_target_id) ON DELETE RESTRICT,
            canonical_desktop_id TEXT NOT NULL CHECK (btrim(canonical_desktop_id) <> ''),
            approver_user_id UUID NOT NULL REFERENCES orbi_app.users(user_id) ON DELETE RESTRICT,
            approval_id UUID NOT NULL,
            grant_id UUID NOT NULL REFERENCES orbi_app.noca_consumed_grants(grant_id) ON DELETE RESTRICT,
            idempotency_key TEXT NOT NULL CHECK (btrim(idempotency_key) <> ''),
            request_fingerprint TEXT NOT NULL CHECK (btrim(request_fingerprint) <> ''),
            reason TEXT NOT NULL CHECK (btrim(reason) <> ''),
            sandbox_destroy_evidence JSONB NOT NULL CHECK (jsonb_typeof(sandbox_destroy_evidence) = 'object'),
            desktop_halt_evidence JSONB NOT NULL CHECK (jsonb_typeof(desktop_halt_evidence) = 'object'),
            desktop_ownership_released BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT pg_catalog.clock_timestamp(),
            CONSTRAINT uq_noca_force_close_ops_tenant_idemp UNIQUE (tenant_id, idempotency_key),
            CONSTRAINT uq_noca_force_close_ops_approval_id UNIQUE (approval_id),
            CONSTRAINT uq_noca_force_close_ops_grant_id UNIQUE (grant_id)
        );

        CREATE INDEX idx_noca_force_close_ops_execution
            ON orbi_app.noca_force_close_ops (execution_id, created_at DESC);

        -- 5. Least-privilege ACL hardening (F-02)
        REVOKE ALL ON TABLE orbi_app.desktop_control_leases FROM PUBLIC;
        REVOKE ALL ON TABLE orbi_app.noca_force_close_ops FROM PUBLIC;

        DO $$
        DECLARE
            v_role RECORD;
            v_leases_owner NAME;
            v_fc_owner NAME;
        BEGIN
            SELECT tableowner INTO v_leases_owner
            FROM pg_catalog.pg_tables WHERE schemaname = 'orbi_app' AND tablename = 'desktop_control_leases';

            SELECT tableowner INTO v_fc_owner
            FROM pg_catalog.pg_tables WHERE schemaname = 'orbi_app' AND tablename = 'noca_force_close_ops';

            FOR v_role IN
                SELECT rolname
                FROM pg_catalog.pg_roles
                WHERE NOT rolsuper
                  AND rolname NOT IN (v_leases_owner, v_fc_owner, current_user)
                  AND rolname NOT LIKE 'pg_%'
            LOOP
                EXECUTE format('REVOKE DELETE, TRUNCATE ON TABLE orbi_app.desktop_control_leases FROM %I', v_role.rolname);
                EXECUTE format('REVOKE GRANT OPTION FOR ALL ON TABLE orbi_app.desktop_control_leases FROM %I', v_role.rolname);
                EXECUTE format('REVOKE UPDATE, DELETE, TRUNCATE ON TABLE orbi_app.noca_force_close_ops FROM %I', v_role.rolname);
                EXECUTE format('REVOKE GRANT OPTION FOR ALL ON TABLE orbi_app.noca_force_close_ops FROM %I', v_role.rolname);
            END LOOP;

            IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'orbi_app_runtime') THEN
                EXECUTE 'REVOKE ALL ON TABLE orbi_app.desktop_control_leases FROM orbi_app_runtime';
                EXECUTE 'GRANT SELECT, INSERT, UPDATE ON TABLE orbi_app.desktop_control_leases TO orbi_app_runtime';
                EXECUTE 'REVOKE ALL ON TABLE orbi_app.noca_force_close_ops FROM orbi_app_runtime';
                EXECUTE 'GRANT SELECT, INSERT ON TABLE orbi_app.noca_force_close_ops TO orbi_app_runtime';
            END IF;
        END;
        $$;
        """
    )


def downgrade() -> None:
    op.execute(
        """
        DROP INDEX IF EXISTS orbi_app.idx_noca_force_close_ops_execution;
        DROP TABLE IF EXISTS orbi_app.noca_force_close_ops;

        DELETE FROM orbi_app.noca_consumed_grants
        WHERE action = 'noca.execution.force_close_destroyed';

        ALTER TABLE orbi_app.noca_consumed_grants
            DROP CONSTRAINT ck_noca_consumed_grants_action,
            ADD CONSTRAINT ck_noca_consumed_grants_action CHECK (
                action IN (
                    'noca.target.register', 'noca.sandbox.register', 'noca.execution.request',
                    'noca.execution.pause', 'noca.execution.stop', 'noca.execution.scrub_query',
                    'noca.execution.reconcile_observe', 'noca.execution.reconcile_resume',
                    'noca.execution.read_live', 'noca.hil.respond'
                )
            );

        DROP INDEX IF EXISTS orbi_app.idx_desktop_control_leases_execution;
        DROP INDEX IF EXISTS orbi_app.idx_desktop_control_leases_status_backend;
        DROP TABLE IF EXISTS orbi_app.desktop_control_leases;

        DROP INDEX IF EXISTS orbi_app.idx_noca_desktop_targets_canonical;
        ALTER TABLE orbi_app.noca_desktop_targets
            DROP CONSTRAINT IF EXISTS ck_noca_desktop_targets_canonical_nonblank,
            DROP COLUMN IF EXISTS canonical_desktop_id;
        """
    )
