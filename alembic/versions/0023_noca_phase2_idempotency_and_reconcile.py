"""MOD-19 Phase 2: NOCA idempotency, immutable observation ledger, legacy backfill, and ACL hardening.

Implements the complete PostgreSQL DDL contract from
``docs/architecture/noca/phase-2-integration-design.md`` (Stage A — Revised v7.2):
- Step 0 (F-04): Comprehensive fail-closed baseline & schema-drift preflight.
- Step 1 (F-04): Strictly additive ``orbi_app.noca_executions`` columns (no ``IF NOT EXISTS``).
- Step 1b (F-03, F-05): Legacy ``0022`` ``STOPPING`` backfill strictly BEFORE trigger attachment.
- Step 1c (F-04, F-05): ``fn_noca_executions_legacy_marker_guard`` (``CREATE FUNCTION``,
  ``SECURITY INVOKER``, ``search_path = pg_catalog, orbi_app``) + trigger attached AFTER Step 1b.
- Step 2 (F-02, F-04, F-05): ``orbi_app.noca_observations``, ``fn_noca_observations_guard``,
  ``trg_noca_observations_guard``, and sole repository ``SECURITY DEFINER`` function
  ``orbi_app.consume_noca_observation(...)`` (``SET search_path = pg_catalog, orbi_app``).
- Step 3 (F-03): FK and 9 explicit named ``CHECK`` constraints on ``orbi_app.noca_executions``
  (including general ``ck_noca_executions_stopping_has_kill_switch``, separate from §12.9g's
  stricter ``STOP_REQUESTED`` transition predicate).
- Step 4 (F-04): Partial indexes and ``orbi_app.noca_consumed_grants`` single-use grant table.
- Step 5 (F-02, F-05): Executable privilege, ``PUBLIC``, ``WITH GRANT OPTION``, column-ACL,
  table-linked sequence-ACL, and non-owner hardening + fail-closed migration-time assertions.

PostgreSQL 14–17 compatible. Single-transaction DDL via ``alembic/env.py``.

CRITICAL EVIDENCE-DESTRUCTION WARNING:
    Automatic production rollback via ``downgrade()`` is STRICTLY PROHIBITED because it drops
    ``orbi_app.noca_observations``, ``orbi_app.noca_consumed_grants``, legacy backfill markers,
    and idempotency history. Prefer forward-fix migrations in production; run ``downgrade()``
    exclusively on ephemeral disposable test databases or under documented human archival sign-off.

Revision ID: 0023_noca_phase2_idempotency_and_reconcile
Revises: 0022_noca_execution_bridge
Create Date: 2026-12-29
"""

from __future__ import annotations

from alembic import op

revision: str = "0023_noca_p2_idemp_reconcile"
down_revision: str = "0022_noca_execution_bridge"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Apply Migration 0023 inside Alembic's single PostgreSQL DDL transaction."""
    # Step 0 (F-04): Comprehensive Fail-Closed Baseline & Schema-Drift Preflight
    op.execute(
        """
        DO $$
        DECLARE
            v_missing_table TEXT;
            v_missing_col TEXT;
            v_existing_obj TEXT;
        BEGIN
            -- 0a. Verify all 4 baseline 0022 tables exist
            FOREACH v_missing_table IN ARRAY ARRAY[
                'orbi_app.noca_desktop_targets',
                'orbi_app.noca_sandboxes',
                'orbi_app.noca_executions',
                'orbi_app.noca_hil_requests'
            ] LOOP
                IF pg_catalog.to_regclass(v_missing_table) IS NULL THEN
                    RAISE EXCEPTION
                        'Migration 0023 baseline drift: required 0022 table % is missing',
                        v_missing_table;
                END IF;
            END LOOP;

            -- 0b. Verify required baseline 0022 columns on orbi_app.noca_executions exist
            FOREACH v_missing_col IN ARRAY ARRAY[
                'execution_id', 'tenant_id', 'sandbox_id', 'desktop_target_id', 'noca_task_id',
                'status', 'noca_reported_state', 'noca_revision', 'kill_switch_state',
                'kill_switch_evidence', 'claimed_by_worker_id', 'lease_token', 'lease_expires_at',
                'version', 'completed_at'
            ] LOOP
                IF NOT EXISTS (
                    SELECT 1
                    FROM pg_catalog.pg_attribute AS a
                    WHERE a.attrelid = pg_catalog.to_regclass('orbi_app.noca_executions')
                      AND a.attname = v_missing_col
                      AND NOT a.attisdropped
                ) THEN
                    RAISE EXCEPTION
                        'Migration 0023 baseline drift: required 0022 column orbi_app.noca_executions.% is missing',
                        v_missing_col;
                END IF;
            END LOOP;

            -- 0c. Fail closed if ANY new 0023 table already exists
            FOREACH v_existing_obj IN ARRAY ARRAY[
                'orbi_app.noca_observations',
                'orbi_app.noca_consumed_grants'
            ] LOOP
                IF pg_catalog.to_regclass(v_existing_obj) IS NOT NULL THEN
                    RAISE EXCEPTION
                        'Schema drift detected: table % already exists before 0023',
                        v_existing_obj;
                END IF;
            END LOOP;

            -- 0d. Fail closed if ANY new 0023 column on orbi_app.noca_executions already exists
            FOREACH v_existing_obj IN ARRAY ARRAY[
                'idempotency_key', 'request_fingerprint', 'queued_query', 'launch_provenance',
                'launch_attempted_at', 'visibility_grace_anchor_at', 'active_stop_operation_id',
                'terminal_observation_id', 'lookup_failure_count', 'next_reconcile_after',
                'is_legacy_0022_backfill'
            ] LOOP
                IF EXISTS (
                    SELECT 1
                    FROM pg_catalog.pg_attribute AS a
                    WHERE a.attrelid = pg_catalog.to_regclass('orbi_app.noca_executions')
                      AND a.attname = v_existing_obj
                      AND NOT a.attisdropped
                ) THEN
                    RAISE EXCEPTION
                        'Schema drift detected: column orbi_app.noca_executions.% already exists before 0023',
                        v_existing_obj;
                END IF;
            END LOOP;

            -- 0e. Fail closed if ANY new 0023 index already exists
            FOREACH v_existing_obj IN ARRAY ARRAY[
                'orbi_app.idx_noca_observations_exec_unconsumed',
                'orbi_app.uq_noca_executions_tenant_idempotency_key',
                'orbi_app.idx_noca_executions_stopping_recovery',
                'orbi_app.idx_noca_executions_reconcile_claimable',
                'orbi_app.idx_noca_executions_queued_query_retention',
                'orbi_app.idx_noca_consumed_grants_expires_at',
                'orbi_app.idx_noca_consumed_grants_tenant_consumed'
            ] LOOP
                IF pg_catalog.to_regclass(v_existing_obj) IS NOT NULL THEN
                    RAISE EXCEPTION
                        'Schema drift detected: index % already exists before 0023',
                        v_existing_obj;
                END IF;
            END LOOP;

            -- 0f. Fail closed if ANY new 0023 constraint on noca_executions already exists
            IF EXISTS (
                SELECT 1
                FROM pg_catalog.pg_constraint AS c
                WHERE c.conrelid = pg_catalog.to_regclass('orbi_app.noca_executions')
                  AND c.conname IN (
                      'fk_noca_executions_terminal_observation',
                      'ck_noca_executions_idempotency_pair',
                      'ck_noca_executions_lookup_failure_nonneg',
                      'ck_noca_executions_queued_query_nonblank',
                      'ck_noca_executions_launch_provenance',
                      'ck_noca_executions_provenance_timestamp_consistency',
                      'ck_noca_executions_terminal_no_queued_query',
                      'ck_noca_executions_stopping_has_op_id',
                      'ck_noca_executions_stopping_has_kill_switch',
                      'ck_noca_executions_unknown_only_legacy'
                  )
            ) THEN
                RAISE EXCEPTION
                    'Schema drift detected: one or more 0023 constraints already exist on orbi_app.noca_executions';
            END IF;

            -- 0g. Fail closed if ANY new 0023 function or trigger already exists
            IF EXISTS (
                SELECT 1
                FROM pg_catalog.pg_proc AS p
                JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace
                WHERE n.nspname = 'orbi_app'
                  AND p.proname IN (
                      'fn_noca_observations_guard',
                      'fn_noca_executions_legacy_marker_guard',
                      'consume_noca_observation'
                  )
            ) THEN
                RAISE EXCEPTION
                    'Schema drift detected: one or more 0023 functions already exist in schema orbi_app';
            END IF;

            IF EXISTS (
                SELECT 1
                FROM pg_catalog.pg_trigger AS t
                WHERE t.tgrelid = pg_catalog.to_regclass('orbi_app.noca_executions')
                  AND t.tgname = 'trg_noca_executions_legacy_marker_guard'
                  AND NOT t.tgisinternal
            ) THEN
                RAISE EXCEPTION
                    'Schema drift detected: trigger trg_noca_executions_legacy_marker_guard already exists before 0023';
            END IF;
        END;
        $$;
        """
    )

    # Step 1 (F-04): Strictly Additive Columns on orbi_app.noca_executions (No IF NOT EXISTS)
    op.execute(
        """
        ALTER TABLE orbi_app.noca_executions
            ADD COLUMN idempotency_key TEXT,
            ADD COLUMN request_fingerprint TEXT,
            ADD COLUMN queued_query TEXT,
            ADD COLUMN launch_provenance TEXT NOT NULL DEFAULT 'UNKNOWN',
            ADD COLUMN launch_attempted_at TIMESTAMPTZ,
            ADD COLUMN visibility_grace_anchor_at TIMESTAMPTZ,
            ADD COLUMN active_stop_operation_id UUID,
            ADD COLUMN terminal_observation_id UUID,
            ADD COLUMN lookup_failure_count INTEGER NOT NULL DEFAULT 0,
            ADD COLUMN next_reconcile_after TIMESTAMPTZ,
            ADD COLUMN is_legacy_0022_backfill BOOLEAN NOT NULL DEFAULT FALSE;
        """
    )

    # Step 1b (F-03, F-05): Legacy 0022 Backfill — STRICTLY BEFORE TRIGGER ATTACHMENT!
    # Marks ALL pre-0023 rows is_legacy_0022_backfill = TRUE (sole rows eligible for
    # launch_provenance = 'UNKNOWN'), normalizes legacy STOPPING rows lacking stop_op_id
    # or with kill_switch_state = 'NONE', then switches default launch_provenance to
    # 'CLAIMED_NOT_LAUNCHED' for all post-0023 rows.
    op.execute(
        """
        UPDATE orbi_app.noca_executions
        SET is_legacy_0022_backfill = TRUE,
            active_stop_operation_id = CASE
                WHEN status = 'STOPPING' THEN COALESCE(active_stop_operation_id, gen_random_uuid())
                ELSE active_stop_operation_id
            END,
            kill_switch_state = CASE
                WHEN status = 'STOPPING' AND kill_switch_state = 'NONE' THEN 'STOP_REQUESTED'
                ELSE kill_switch_state
            END,
            kill_switch_evidence = CASE
                WHEN status = 'STOPPING' AND (active_stop_operation_id IS NULL OR kill_switch_state = 'NONE')
                THEN kill_switch_evidence || jsonb_build_object(
                    'legacy_0022_stop_backfill', true,
                    'legacy_0022_backfilled_at', pg_catalog.clock_timestamp()
                )
                ELSE kill_switch_evidence
            END;

        ALTER TABLE orbi_app.noca_executions
            ALTER COLUMN launch_provenance SET DEFAULT 'CLAIMED_NOT_LAUNCHED';
        """
    )

    # Step 1c (F-04, F-05): Immutable Legacy Marker Guard Trigger — AFTER BACKFILL!
    # Guardrail for non-owner runtime roles (orbi_app_runtime). Does NOT protect against
    # the table owner (orbi_migrator) or PostgreSQL superusers (F-05 trusted-owner boundary).
    op.execute(
        """
        CREATE FUNCTION orbi_app.fn_noca_executions_legacy_marker_guard()
        RETURNS TRIGGER
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, orbi_app
        AS $$
        BEGIN
            IF TG_OP = 'INSERT' THEN
                IF NEW.is_legacy_0022_backfill IS TRUE THEN
                    RAISE EXCEPTION 'is_legacy_0022_backfill cannot be set TRUE by runtime INSERT';
                END IF;
                IF NEW.kill_switch_evidence ? 'legacy_0022_stop_backfill'
                    OR NEW.kill_switch_evidence ? 'legacy_0022_backfilled_at'
                THEN
                    RAISE EXCEPTION
                        'kill_switch_evidence legacy_0022_stop_backfill markers cannot be forged on INSERT';
                END IF;
                RETURN NEW;
            END IF;

            IF NEW.is_legacy_0022_backfill IS DISTINCT FROM OLD.is_legacy_0022_backfill THEN
                RAISE EXCEPTION
                    'orbi_app.noca_executions.is_legacy_0022_backfill is immutable after Migration 0023';
            END IF;

            IF OLD.is_legacy_0022_backfill IS TRUE AND OLD.kill_switch_evidence ? 'legacy_0022_stop_backfill' THEN
                IF (NEW.kill_switch_evidence -> 'legacy_0022_stop_backfill')
                    IS DISTINCT FROM (OLD.kill_switch_evidence -> 'legacy_0022_stop_backfill')
                    OR (NEW.kill_switch_evidence -> 'legacy_0022_backfilled_at')
                    IS DISTINCT FROM (OLD.kill_switch_evidence -> 'legacy_0022_backfilled_at')
                THEN
                    RAISE EXCEPTION
                        'legacy_0022_stop_backfill evidence markers cannot be modified or removed on backfilled rows';
                END IF;
            ELSE
                IF NEW.kill_switch_evidence ? 'legacy_0022_stop_backfill'
                    OR NEW.kill_switch_evidence ? 'legacy_0022_backfilled_at'
                THEN
                    RAISE EXCEPTION
                        'kill_switch_evidence legacy_0022_stop_backfill markers cannot be forged';
                END IF;
            END IF;

            RETURN NEW;
        END;
        $$;

        CREATE TRIGGER trg_noca_executions_legacy_marker_guard
            BEFORE INSERT OR UPDATE ON orbi_app.noca_executions
            FOR EACH ROW EXECUTE FUNCTION orbi_app.fn_noca_executions_legacy_marker_guard();
        """
    )

    # Step 2 (F-02, F-04, F-05): Observation Ledger, Guard Trigger & Consumption Function
    op.execute(
        """
        CREATE TABLE orbi_app.noca_observations (
            observation_id UUID PRIMARY KEY,
            execution_id UUID NOT NULL REFERENCES orbi_app.noca_executions(execution_id) ON DELETE RESTRICT,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE RESTRICT,
            sandbox_id UUID NOT NULL REFERENCES orbi_app.noca_sandboxes(sandbox_id) ON DELETE RESTRICT,
            sandbox_name TEXT NOT NULL CHECK (btrim(sandbox_name) <> ''),
            noca_task_id TEXT NOT NULL CHECK (btrim(noca_task_id) <> ''),
            observation_kind TEXT NOT NULL,
            reported_state TEXT,
            noca_revision BIGINT CHECK (noca_revision IS NULL OR noca_revision >= 0),
            status_exit_code INTEGER NOT NULL,
            status_error_code TEXT,
            status_response_sha256 TEXT NOT NULL CHECK (status_response_sha256 ~ '^[0-9a-f]{64}$'),
            list_corroborated BOOLEAN NOT NULL DEFAULT FALSE,
            list_complete BOOLEAN NOT NULL DEFAULT FALSE,
            list_task_count INTEGER CHECK (list_task_count IS NULL OR list_task_count >= 0),
            list_response_sha256 TEXT CHECK (list_response_sha256 IS NULL OR list_response_sha256 ~ '^[0-9a-f]{64}$'),
            stop_operation_id UUID,
            observed_by_worker_id TEXT NOT NULL CHECK (btrim(observed_by_worker_id) <> ''),
            observed_lease_token UUID NOT NULL,
            observed_execution_version BIGINT NOT NULL CHECK (observed_execution_version >= 1),
            transport_source TEXT NOT NULL,
            captured_at TIMESTAMPTZ NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL DEFAULT pg_catalog.clock_timestamp(),
            expires_at TIMESTAMPTZ NOT NULL,
            consumed_at TIMESTAMPTZ,
            consumed_by_execution_version BIGINT CHECK (
                consumed_by_execution_version IS NULL OR consumed_by_execution_version >= 1
            ),
            evidence_payload JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(evidence_payload) = 'object'),
            CONSTRAINT ck_noca_observations_kind CHECK (
                observation_kind IN ('TASK_STATUS', 'DEFENSIVE_ABSENCE', 'CORROBORATED_ABSENCE')
            ),
            CONSTRAINT ck_noca_observations_transport_source CHECK (
                transport_source IN ('SUBPROCESS_NOCA_CLI', 'INJECTED_TEST_TRANSPORT')
            ),
            CONSTRAINT ck_noca_observations_state_by_kind CHECK (
                (
                    observation_kind = 'TASK_STATUS'
                    AND status_exit_code = 0
                    AND status_error_code IS NULL
                    AND list_corroborated = FALSE
                    AND list_complete = FALSE
                    AND list_task_count IS NULL
                    AND list_response_sha256 IS NULL
                    AND reported_state IN (
                        'starting', 'running', 'awaiting_feedback', 'paused',
                        'interrupted', 'completed', 'failed', 'stopped'
                    )
                )
                OR (
                    observation_kind = 'DEFENSIVE_ABSENCE'
                    AND reported_state IS NULL
                    AND noca_revision IS NULL
                    AND status_exit_code = 4
                    AND status_error_code = 'task_not_found'
                    AND list_corroborated = FALSE
                    AND list_complete = FALSE
                    AND list_task_count IS NULL
                    AND list_response_sha256 IS NULL
                )
                OR (
                    observation_kind = 'CORROBORATED_ABSENCE'
                    AND reported_state IS NULL
                    AND noca_revision IS NULL
                    AND status_exit_code = 4
                    AND status_error_code = 'task_not_found'
                    AND list_corroborated = TRUE
                    AND list_complete = TRUE
                    AND list_task_count IS NOT NULL
                    AND list_response_sha256 IS NOT NULL
                )
            ),
            CONSTRAINT ck_noca_observations_timestamps_and_freshness CHECK (
                captured_at <= ingested_at + INTERVAL '5 seconds'
                AND (ingested_at - captured_at) <= INTERVAL '30 seconds'
                AND expires_at > ingested_at
                AND expires_at <= LEAST(captured_at, ingested_at) + INTERVAL '120 seconds'
            ),
            CONSTRAINT ck_noca_observations_consumed_pair CHECK (
                (consumed_at IS NULL AND consumed_by_execution_version IS NULL)
                OR (consumed_at IS NOT NULL AND consumed_by_execution_version IS NOT NULL)
            )
        );

        CREATE INDEX idx_noca_observations_exec_unconsumed
            ON orbi_app.noca_observations (execution_id, observation_kind, captured_at DESC)
            WHERE consumed_at IS NULL;
        """
    )

    op.execute(
        """
        CREATE FUNCTION orbi_app.fn_noca_observations_guard()
        RETURNS TRIGGER
        LANGUAGE plpgsql
        SECURITY INVOKER
        SET search_path = pg_catalog, orbi_app
        AS $$
        BEGIN
            IF TG_OP = 'INSERT' THEN
                IF NEW.consumed_at IS NOT NULL OR NEW.consumed_by_execution_version IS NOT NULL THEN
                    RAISE EXCEPTION
                        'orbi_app.noca_observations must be inserted unconsumed (consumed_at/version must be NULL)';
                END IF;
                RETURN NEW;
            END IF;
            IF TG_OP = 'DELETE' THEN
                RAISE EXCEPTION 'orbi_app.noca_observations is append-only; DELETE is prohibited';
            END IF;
            IF OLD.consumed_at IS NOT NULL OR OLD.consumed_by_execution_version IS NOT NULL THEN
                RAISE EXCEPTION
                    'orbi_app.noca_observations row % is already consumed; reversal or reassignment prohibited',
                    OLD.observation_id;
            END IF;
            IF NEW.consumed_at IS NULL OR NEW.consumed_by_execution_version IS NULL THEN
                RAISE EXCEPTION
                    'orbi_app.noca_observations UPDATE must atomically set both consumed_at and consumed_by_execution_version';
            END IF;
            IF NEW.consumed_at < OLD.ingested_at OR NEW.consumed_at > OLD.expires_at THEN
                RAISE EXCEPTION
                    'orbi_app.noca_observations consumed_at out of valid observation lifetime window';
            END IF;
            IF NEW.consumed_by_execution_version <> OLD.observed_execution_version + 1 THEN
                RAISE EXCEPTION
                    'orbi_app.noca_observations consumed_by_execution_version must equal observed_execution_version + 1';
            END IF;
            IF NEW.observation_id <> OLD.observation_id
                OR NEW.execution_id <> OLD.execution_id
                OR NEW.tenant_id <> OLD.tenant_id
                OR NEW.sandbox_id <> OLD.sandbox_id
                OR NEW.sandbox_name <> OLD.sandbox_name
                OR NEW.noca_task_id <> OLD.noca_task_id
                OR NEW.observation_kind <> OLD.observation_kind
                OR NEW.reported_state IS DISTINCT FROM OLD.reported_state
                OR NEW.noca_revision IS DISTINCT FROM OLD.noca_revision
                OR NEW.status_exit_code <> OLD.status_exit_code
                OR NEW.status_error_code IS DISTINCT FROM OLD.status_error_code
                OR NEW.status_response_sha256 <> OLD.status_response_sha256
                OR NEW.list_corroborated <> OLD.list_corroborated
                OR NEW.list_complete <> OLD.list_complete
                OR NEW.list_task_count IS DISTINCT FROM OLD.list_task_count
                OR NEW.list_response_sha256 IS DISTINCT FROM OLD.list_response_sha256
                OR NEW.stop_operation_id IS DISTINCT FROM OLD.stop_operation_id
                OR NEW.observed_by_worker_id <> OLD.observed_by_worker_id
                OR NEW.observed_lease_token <> OLD.observed_lease_token
                OR NEW.observed_execution_version <> OLD.observed_execution_version
                OR NEW.transport_source <> OLD.transport_source
                OR NEW.captured_at <> OLD.captured_at
                OR NEW.ingested_at <> OLD.ingested_at
                OR NEW.expires_at <> OLD.expires_at
                OR NEW.evidence_payload <> OLD.evidence_payload
            THEN
                RAISE EXCEPTION 'orbi_app.noca_observations evidence and identity columns are immutable';
            END IF;
            RETURN NEW;
        END;
        $$;

        CREATE TRIGGER trg_noca_observations_guard
            BEFORE INSERT OR UPDATE OR DELETE ON orbi_app.noca_observations
            FOR EACH ROW EXECUTE FUNCTION orbi_app.fn_noca_observations_guard();
        """
    )

    op.execute(
        """
        CREATE FUNCTION orbi_app.consume_noca_observation(
            p_observation_id UUID,
            p_execution_id UUID,
            p_tenant_id UUID,
            p_sandbox_id UUID,
            p_noca_task_id TEXT,
            p_expected_kind TEXT,
            p_expected_reported_states TEXT[],
            p_expected_stop_op_id UUID,
            p_worker_id TEXT,
            p_lease_token UUID,
            p_execution_version BIGINT,
            p_required_transport_source TEXT,
            p_max_age_seconds DOUBLE PRECISION,
            p_min_captured_at TIMESTAMPTZ
        )
        RETURNS TABLE (
            observation_id UUID,
            reported_state TEXT,
            noca_revision BIGINT,
            captured_at TIMESTAMPTZ,
            ingested_at TIMESTAMPTZ,
            list_task_count INTEGER,
            status_response_sha256 TEXT,
            list_response_sha256 TEXT
        )
        LANGUAGE plpgsql
        SECURITY DEFINER
        SET search_path = pg_catalog, orbi_app
        AS $$
        DECLARE
            v_now TIMESTAMPTZ := pg_catalog.clock_timestamp();
        BEGIN
            IF p_expected_kind NOT IN ('TASK_STATUS', 'DEFENSIVE_ABSENCE', 'CORROBORATED_ABSENCE')
                OR p_max_age_seconds IS NULL
                OR p_max_age_seconds <= 0
                OR p_max_age_seconds > 120
                OR p_execution_version IS NULL
                OR p_execution_version < 1
            THEN
                RETURN;
            END IF;

            RETURN QUERY
            UPDATE orbi_app.noca_observations AS obs
            SET consumed_at = v_now,
                consumed_by_execution_version = p_execution_version + 1
            WHERE obs.observation_id = p_observation_id
              AND obs.execution_id = p_execution_id
              AND obs.tenant_id = p_tenant_id
              AND obs.sandbox_id = p_sandbox_id
              AND obs.noca_task_id = p_noca_task_id
              AND obs.observation_kind = p_expected_kind
              AND (
                  (p_expected_reported_states IS NULL AND obs.reported_state IS NULL)
                  OR (
                      p_expected_reported_states IS NOT NULL
                      AND obs.reported_state = ANY(p_expected_reported_states)
                  )
              )
              AND obs.stop_operation_id IS NOT DISTINCT FROM p_expected_stop_op_id
              AND obs.observed_by_worker_id = p_worker_id
              AND obs.observed_lease_token = p_lease_token
              AND obs.observed_execution_version = p_execution_version
              AND obs.transport_source = p_required_transport_source
              AND obs.consumed_at IS NULL
              AND obs.expires_at > v_now
              AND (v_now - obs.captured_at) <= (p_max_age_seconds * pg_catalog.make_interval(secs => 1))
              AND (p_min_captured_at IS NULL OR obs.captured_at >= p_min_captured_at)
            RETURNING
                obs.observation_id,
                obs.reported_state,
                obs.noca_revision,
                obs.captured_at,
                obs.ingested_at,
                obs.list_task_count,
                obs.status_response_sha256,
                obs.list_response_sha256;
        END;
        $$;
        """
    )

    # Step 3 (F-03): FK & 9 Explicit Named CHECK Constraints on orbi_app.noca_executions
    op.execute(
        """
        ALTER TABLE orbi_app.noca_executions
            ADD CONSTRAINT fk_noca_executions_terminal_observation
                FOREIGN KEY (terminal_observation_id)
                REFERENCES orbi_app.noca_observations(observation_id) ON DELETE RESTRICT,
            ADD CONSTRAINT ck_noca_executions_idempotency_pair CHECK (
                (idempotency_key IS NULL AND request_fingerprint IS NULL)
                OR (
                    idempotency_key IS NOT NULL AND btrim(idempotency_key) <> ''
                    AND request_fingerprint IS NOT NULL AND btrim(request_fingerprint) <> ''
                )
            ),
            ADD CONSTRAINT ck_noca_executions_lookup_failure_nonneg CHECK (lookup_failure_count >= 0),
            ADD CONSTRAINT ck_noca_executions_queued_query_nonblank CHECK (
                queued_query IS NULL OR btrim(queued_query) <> ''
            ),
            ADD CONSTRAINT ck_noca_executions_launch_provenance CHECK (
                launch_provenance IN ('UNKNOWN', 'CLAIMED_NOT_LAUNCHED', 'LAUNCH_ATTEMPTED', 'LAUNCH_CONFIRMED')
            ),
            ADD CONSTRAINT ck_noca_executions_provenance_timestamp_consistency CHECK (
                (launch_provenance = 'LAUNCH_ATTEMPTED' AND launch_attempted_at IS NOT NULL)
                OR (launch_provenance = 'CLAIMED_NOT_LAUNCHED' AND launch_attempted_at IS NULL)
                OR (launch_provenance = 'UNKNOWN' AND launch_attempted_at IS NULL)
                OR (launch_provenance = 'LAUNCH_CONFIRMED')
            ),
            ADD CONSTRAINT ck_noca_executions_terminal_no_queued_query CHECK (
                status NOT IN ('COMPLETED', 'FAILED', 'STOPPED') OR queued_query IS NULL
            ),
            ADD CONSTRAINT ck_noca_executions_stopping_has_op_id CHECK (
                status <> 'STOPPING' OR active_stop_operation_id IS NOT NULL
            ),
            ADD CONSTRAINT ck_noca_executions_stopping_has_kill_switch CHECK (
                status <> 'STOPPING' OR kill_switch_state <> 'NONE'
            ),
            ADD CONSTRAINT ck_noca_executions_unknown_only_legacy CHECK (
                launch_provenance <> 'UNKNOWN' OR is_legacy_0022_backfill = TRUE
            );
        """
    )

    # Step 4 (F-04): Partial Indexes & Single-Use noca_consumed_grants Table (No IF NOT EXISTS)
    op.execute(
        """
        CREATE UNIQUE INDEX uq_noca_executions_tenant_idempotency_key
            ON orbi_app.noca_executions (tenant_id, idempotency_key)
            WHERE idempotency_key IS NOT NULL;

        CREATE INDEX idx_noca_executions_stopping_recovery
            ON orbi_app.noca_executions (
                lease_expires_at ASC NULLS FIRST,
                next_reconcile_after ASC NULLS FIRST,
                created_at ASC
            )
            WHERE status = 'STOPPING';

        CREATE INDEX idx_noca_executions_reconcile_claimable
            ON orbi_app.noca_executions (
                lease_expires_at ASC NULLS FIRST,
                next_reconcile_after ASC NULLS FIRST,
                last_polled_at ASC NULLS FIRST,
                created_at ASC
            )
            WHERE status IN (
                'STARTING', 'RUNNING', 'AWAITING_FEEDBACK',
                'PAUSED', 'INTERRUPTED', 'RECOVERY_REQUIRED'
            );

        CREATE INDEX idx_noca_executions_queued_query_retention
            ON orbi_app.noca_executions (created_at ASC)
            WHERE queued_query IS NOT NULL;

        CREATE TABLE orbi_app.noca_consumed_grants (
            grant_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES orbi_app.tenants(tenant_id) ON DELETE RESTRICT,
            user_id UUID NOT NULL REFERENCES orbi_app.users(user_id) ON DELETE RESTRICT,
            action TEXT NOT NULL,
            resource_id UUID NOT NULL,
            request_fingerprint TEXT NOT NULL,
            idempotency_key TEXT,
            key_id TEXT NOT NULL,
            issued_at TIMESTAMPTZ NOT NULL,
            expires_at TIMESTAMPTZ NOT NULL,
            consumed_at TIMESTAMPTZ NOT NULL DEFAULT pg_catalog.clock_timestamp(),
            CONSTRAINT ck_noca_consumed_grants_action CHECK (
                action IN (
                    'noca.target.register', 'noca.sandbox.register', 'noca.execution.request',
                    'noca.execution.pause', 'noca.execution.stop', 'noca.execution.scrub_query',
                    'noca.execution.reconcile_observe', 'noca.execution.reconcile_resume',
                    'noca.execution.read_live', 'noca.hil.respond'
                )
            ),
            CONSTRAINT ck_noca_consumed_grants_fingerprint_nonblank CHECK (btrim(request_fingerprint) <> ''),
            CONSTRAINT ck_noca_consumed_grants_idemp_nonblank CHECK (
                idempotency_key IS NULL OR btrim(idempotency_key) <> ''
            ),
            CONSTRAINT ck_noca_consumed_grants_key_id_nonblank CHECK (btrim(key_id) <> ''),
            CONSTRAINT ck_noca_consumed_grants_window CHECK (
                expires_at > issued_at AND (expires_at - issued_at) <= INTERVAL '300 seconds'
            )
        );

        CREATE INDEX idx_noca_consumed_grants_expires_at
            ON orbi_app.noca_consumed_grants (expires_at ASC);

        CREATE INDEX idx_noca_consumed_grants_tenant_consumed
            ON orbi_app.noca_consumed_grants (tenant_id, consumed_at DESC);
        """
    )

    # Step 5 (F-02, F-05): Executable Privilege, Column-ACL, Sequence-ACL & Grant-Option Hardening
    op.execute(
        """
        REVOKE ALL ON SCHEMA orbi_app FROM PUBLIC;
        REVOKE ALL ON TABLE orbi_app.noca_observations FROM PUBLIC;
        REVOKE ALL ON TABLE orbi_app.noca_consumed_grants FROM PUBLIC;
        REVOKE ALL ON TABLE orbi_app.noca_executions FROM PUBLIC;
        REVOKE ALL ON TABLE orbi_app.noca_desktop_targets FROM PUBLIC;
        REVOKE ALL ON TABLE orbi_app.noca_sandboxes FROM PUBLIC;
        REVOKE ALL ON TABLE orbi_app.noca_hil_requests FROM PUBLIC;
        REVOKE ALL ON FUNCTION orbi_app.fn_noca_observations_guard() FROM PUBLIC;
        REVOKE ALL ON FUNCTION orbi_app.fn_noca_executions_legacy_marker_guard() FROM PUBLIC;
        REVOKE ALL ON FUNCTION orbi_app.consume_noca_observation(
            UUID, UUID, UUID, UUID, TEXT, TEXT, TEXT[], UUID, TEXT, UUID, BIGINT, TEXT, DOUBLE PRECISION, TIMESTAMPTZ
        ) FROM PUBLIC;

        DO $$
        DECLARE
            v_role RECORD;
            v_seq RECORD;
            v_schema_owner NAME;
            v_obs_owner NAME;
            v_exec_owner NAME;
            v_grants_owner NAME;
            v_targets_owner NAME;
            v_sandboxes_owner NAME;
            v_hil_owner NAME;
            v_fn_owner NAME;
        BEGIN
            SELECT pg_catalog.pg_get_userbyid(nspowner) INTO v_schema_owner
            FROM pg_catalog.pg_namespace WHERE nspname = 'orbi_app';

            SELECT tableowner INTO v_obs_owner
            FROM pg_catalog.pg_tables WHERE schemaname = 'orbi_app' AND tablename = 'noca_observations';

            SELECT tableowner INTO v_exec_owner
            FROM pg_catalog.pg_tables WHERE schemaname = 'orbi_app' AND tablename = 'noca_executions';

            SELECT tableowner INTO v_grants_owner
            FROM pg_catalog.pg_tables WHERE schemaname = 'orbi_app' AND tablename = 'noca_consumed_grants';

            SELECT tableowner INTO v_targets_owner
            FROM pg_catalog.pg_tables WHERE schemaname = 'orbi_app' AND tablename = 'noca_desktop_targets';

            SELECT tableowner INTO v_sandboxes_owner
            FROM pg_catalog.pg_tables WHERE schemaname = 'orbi_app' AND tablename = 'noca_sandboxes';

            SELECT tableowner INTO v_hil_owner
            FROM pg_catalog.pg_tables WHERE schemaname = 'orbi_app' AND tablename = 'noca_hil_requests';

            SELECT pg_catalog.pg_get_userbyid(proowner) INTO v_fn_owner
            FROM pg_catalog.pg_proc
            WHERE oid = 'orbi_app.consume_noca_observation(uuid,uuid,uuid,uuid,text,text,text[],uuid,text,uuid,bigint,text,double precision,timestamptz)'::regprocedure;

            FOR v_role IN
                SELECT rolname
                FROM pg_catalog.pg_roles
                WHERE NOT rolsuper
                  AND rolname NOT IN (
                      v_schema_owner, v_obs_owner, v_exec_owner, v_grants_owner,
                      v_targets_owner, v_sandboxes_owner, v_hil_owner, current_user
                  )
                  AND rolname NOT LIKE 'pg_%'
            LOOP
                EXECUTE format('REVOKE CREATE ON SCHEMA orbi_app FROM %I', v_role.rolname);
                EXECUTE format('REVOKE GRANT OPTION FOR ALL ON SCHEMA orbi_app FROM %I', v_role.rolname);
                EXECUTE format('REVOKE ALL ON TABLE orbi_app.noca_observations FROM %I', v_role.rolname);
                EXECUTE format('REVOKE TRUNCATE ON TABLE orbi_app.noca_executions FROM %I', v_role.rolname);
                EXECUTE format('REVOKE GRANT OPTION FOR ALL ON TABLE orbi_app.noca_executions FROM %I', v_role.rolname);
                EXECUTE format('REVOKE UPDATE, TRUNCATE ON TABLE orbi_app.noca_consumed_grants FROM %I', v_role.rolname);
                EXECUTE format('REVOKE GRANT OPTION FOR ALL ON TABLE orbi_app.noca_consumed_grants FROM %I', v_role.rolname);
                EXECUTE format('REVOKE GRANT OPTION FOR ALL ON TABLE orbi_app.noca_desktop_targets FROM %I', v_role.rolname);
                EXECUTE format('REVOKE GRANT OPTION FOR ALL ON TABLE orbi_app.noca_sandboxes FROM %I', v_role.rolname);
                EXECUTE format('REVOKE GRANT OPTION FOR ALL ON TABLE orbi_app.noca_hil_requests FROM %I', v_role.rolname);
            END LOOP;

            FOR v_seq IN
                SELECT n.nspname AS seq_schema, c.relname AS seq_name
                FROM pg_catalog.pg_depend AS d
                JOIN pg_catalog.pg_class AS c ON c.oid = d.objid AND c.relkind = 'S'
                JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
                WHERE d.refobjid IN (
                    'orbi_app.noca_observations'::regclass,
                    'orbi_app.noca_executions'::regclass,
                    'orbi_app.noca_consumed_grants'::regclass,
                    'orbi_app.noca_desktop_targets'::regclass,
                    'orbi_app.noca_sandboxes'::regclass,
                    'orbi_app.noca_hil_requests'::regclass
                )
                  AND d.deptype IN ('a', 'i')
            LOOP
                EXECUTE format('REVOKE ALL ON SEQUENCE %I.%I FROM PUBLIC', v_seq.seq_schema, v_seq.seq_name);
            END LOOP;

            IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'orbi_app_runtime') THEN
                IF 'orbi_app_runtime' IN (
                    v_schema_owner, v_obs_owner, v_exec_owner, v_grants_owner,
                    v_targets_owner, v_sandboxes_owner, v_hil_owner, v_fn_owner
                ) THEN
                    RAISE EXCEPTION
                        'Ownership violation (F-05): orbi_app_runtime must NOT own schema orbi_app, NOCA tables, or consume_noca_observation';
                END IF;

                EXECUTE 'GRANT USAGE ON SCHEMA orbi_app TO orbi_app_runtime';
                EXECUTE 'REVOKE CREATE ON SCHEMA orbi_app FROM orbi_app_runtime';
                EXECUTE 'REVOKE ALL ON TABLE orbi_app.noca_observations FROM orbi_app_runtime';
                EXECUTE 'GRANT SELECT, INSERT ON TABLE orbi_app.noca_observations TO orbi_app_runtime';
                EXECUTE 'REVOKE ALL ON TABLE orbi_app.noca_consumed_grants FROM orbi_app_runtime';
                EXECUTE 'GRANT SELECT, INSERT, DELETE ON TABLE orbi_app.noca_consumed_grants TO orbi_app_runtime';
                EXECUTE 'REVOKE TRUNCATE ON TABLE orbi_app.noca_executions FROM orbi_app_runtime';
                EXECUTE 'GRANT EXECUTE ON FUNCTION orbi_app.consume_noca_observation(UUID, UUID, UUID, UUID, TEXT, TEXT, TEXT[], UUID, TEXT, UUID, BIGINT, TEXT, DOUBLE PRECISION, TIMESTAMPTZ) TO orbi_app_runtime';

                IF pg_catalog.has_schema_privilege('orbi_app_runtime', 'orbi_app', 'CREATE') THEN
                    RAISE EXCEPTION
                        'Privilege violation (F-02): orbi_app_runtime retains effective CREATE on schema orbi_app';
                END IF;
                IF pg_catalog.has_table_privilege('orbi_app_runtime', 'orbi_app.noca_observations', 'UPDATE')
                    OR pg_catalog.has_any_column_privilege('orbi_app_runtime', 'orbi_app.noca_observations', 'UPDATE')
                    OR pg_catalog.has_table_privilege('orbi_app_runtime', 'orbi_app.noca_observations', 'DELETE')
                    OR pg_catalog.has_table_privilege('orbi_app_runtime', 'orbi_app.noca_observations', 'TRUNCATE')
                    OR pg_catalog.has_table_privilege('orbi_app_runtime', 'orbi_app.noca_consumed_grants', 'UPDATE')
                    OR pg_catalog.has_table_privilege('orbi_app_runtime', 'orbi_app.noca_consumed_grants', 'TRUNCATE')
                    OR pg_catalog.has_table_privilege('orbi_app_runtime', 'orbi_app.noca_executions', 'TRUNCATE')
                THEN
                    RAISE EXCEPTION
                        'Privilege violation (F-02): orbi_app_runtime retains prohibited table or column privileges on NOCA tables';
                END IF;
            END IF;
        END;
        $$;
        """
    )


def downgrade() -> None:
    """Drop Migration 0023 objects cleanly.

    WARNING: Destructive evidence-loss operation. Prohibited for automatic production rollback;
    permitted only on ephemeral disposable test databases or under documented human archival sign-off.
    """
    op.execute(
        """
        DROP INDEX IF EXISTS orbi_app.idx_noca_consumed_grants_tenant_consumed;
        DROP INDEX IF EXISTS orbi_app.idx_noca_consumed_grants_expires_at;
        DROP TABLE IF EXISTS orbi_app.noca_consumed_grants;

        DROP INDEX IF EXISTS orbi_app.idx_noca_executions_queued_query_retention;
        DROP INDEX IF EXISTS orbi_app.idx_noca_executions_reconcile_claimable;
        DROP INDEX IF EXISTS orbi_app.idx_noca_executions_stopping_recovery;
        DROP INDEX IF EXISTS orbi_app.uq_noca_executions_tenant_idempotency_key;

        ALTER TABLE orbi_app.noca_executions
            DROP CONSTRAINT IF EXISTS ck_noca_executions_unknown_only_legacy,
            DROP CONSTRAINT IF EXISTS ck_noca_executions_stopping_has_kill_switch,
            DROP CONSTRAINT IF EXISTS ck_noca_executions_stopping_has_op_id,
            DROP CONSTRAINT IF EXISTS ck_noca_executions_terminal_no_queued_query,
            DROP CONSTRAINT IF EXISTS ck_noca_executions_provenance_timestamp_consistency,
            DROP CONSTRAINT IF EXISTS ck_noca_executions_launch_provenance,
            DROP CONSTRAINT IF EXISTS ck_noca_executions_queued_query_nonblank,
            DROP CONSTRAINT IF EXISTS ck_noca_executions_lookup_failure_nonneg,
            DROP CONSTRAINT IF EXISTS ck_noca_executions_idempotency_pair,
            DROP CONSTRAINT IF EXISTS fk_noca_executions_terminal_observation;

        DROP TRIGGER IF EXISTS trg_noca_executions_legacy_marker_guard ON orbi_app.noca_executions;
        DROP FUNCTION IF EXISTS orbi_app.fn_noca_executions_legacy_marker_guard();

        ALTER TABLE orbi_app.noca_executions
            DROP COLUMN IF EXISTS is_legacy_0022_backfill,
            DROP COLUMN IF EXISTS next_reconcile_after,
            DROP COLUMN IF EXISTS lookup_failure_count,
            DROP COLUMN IF EXISTS terminal_observation_id,
            DROP COLUMN IF EXISTS active_stop_operation_id,
            DROP COLUMN IF EXISTS visibility_grace_anchor_at,
            DROP COLUMN IF EXISTS launch_attempted_at,
            DROP COLUMN IF EXISTS launch_provenance,
            DROP COLUMN IF EXISTS queued_query,
            DROP COLUMN IF EXISTS request_fingerprint,
            DROP COLUMN IF EXISTS idempotency_key;

        DROP FUNCTION IF EXISTS orbi_app.consume_noca_observation(
            UUID, UUID, UUID, UUID, TEXT, TEXT, TEXT[], UUID, TEXT, UUID, BIGINT, TEXT, DOUBLE PRECISION, TIMESTAMPTZ
        );
        DROP TRIGGER IF EXISTS trg_noca_observations_guard ON orbi_app.noca_observations;
        DROP FUNCTION IF EXISTS orbi_app.fn_noca_observations_guard();
        DROP INDEX IF EXISTS orbi_app.idx_noca_observations_exec_unconsumed;
        DROP TABLE IF EXISTS orbi_app.noca_observations;
        """
    )
