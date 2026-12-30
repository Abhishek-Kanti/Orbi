"""MOD-19: Authoritative PostgreSQL repository for NOCA targets, sandboxes, executions, and HIL state.

Relies on Migration ``0022_noca_execution_bridge`` and PostgreSQL-enforced partial unique
constraints:
- ``uq_noca_executions_one_active_per_sandbox``
- ``uq_noca_executions_one_active_per_desktop_target``
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
import math
from typing import Any, Protocol
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.modules.mod15_audit import AuditOutcome
from orbi.modules.mod19_noca.authz import (
    AuditRecorderPort,
    NocaAuthorizationGrant,
    NocaGrantAction,
)
from orbi.modules.mod19_noca.desktop_ownership import (
    BreakGlassApprovalProof,
    DesktopOwnerBackend,
    ForceCloseDestroyedEvidence,
    canonicalize_desktop_target_identity,
)
from orbi.modules.mod19_noca.errors import (
    NocaBreakGlassError,
    NocaConcurrencyConflictError,
    NocaDesktopTargetBusyError,
    NocaEvidenceValidationError,
    NocaGrantValidationError,
    NocaIdempotencyConflictError,
    NocaKillSwitchInvariantError,
    NocaNotFoundError,
    NocaSandboxBusyError,
    NocaStaleLeaseError,
)
from orbi.modules.mod19_noca.models import (
    KillSwitchTier,
    LaunchProvenance,
    NocaDesktopTargetRecord,
    NocaDesktopTargetStatus,
    NocaExecutionRecord,
    NocaExecutionStatus,
    NocaHilRecord,
    NocaHilRequest,
    NocaHilRequestKind,
    NocaRequestStatus,
    NocaSandboxRecord,
    NocaSandboxStatus,
    ObservationKind,
    OrbiDispatchStatus,
    TransportSource,
    VerifiedNocaObservation,
    WorkerMode,
)

logger = logging.getLogger(__name__)

SANDBOX_ACTIVE_CONSTRAINT = "uq_noca_executions_one_active_per_sandbox"
DESKTOP_TARGET_ACTIVE_CONSTRAINT = "uq_noca_executions_one_active_per_desktop_target"
TENANT_IDEMPOTENCY_CONSTRAINT = "uq_noca_executions_tenant_idempotency_key"
CONSUMED_GRANTS_PK_CONSTRAINT = "noca_consumed_grants_pkey"

_MAX_OBSERVATION_AGE_SECONDS = 120.0

# ---------------------------------------------------------------------------
# Phase 2 Exact PostgreSQL SQL Contracts (v7.2 §12.1–§12.10)
# Every SQL timing comparison uses pg_catalog.clock_timestamp() (NEVER now()).
# ---------------------------------------------------------------------------

SQL_CLAIM_NEXT_STOPPING_FOR_RECOVERY = """
WITH candidate AS (
    SELECT e.execution_id
    FROM orbi_app.noca_executions AS e
    WHERE e.status = 'STOPPING'
      AND (e.lease_expires_at IS NULL OR e.lease_expires_at <= pg_catalog.clock_timestamp())
      AND (e.next_reconcile_after IS NULL OR e.next_reconcile_after <= pg_catalog.clock_timestamp())
    ORDER BY e.lease_expires_at ASC NULLS FIRST, e.next_reconcile_after ASC NULLS FIRST, e.created_at ASC
    LIMIT 1
    FOR UPDATE OF e SKIP LOCKED
)
UPDATE orbi_app.noca_executions AS target_exec
SET claimed_by_worker_id = %(worker_id)s,
    lease_token = %(lease_token)s,
    lease_expires_at = pg_catalog.clock_timestamp() + (%(lease_ttl_seconds)s::double precision * interval '1 second'),
    version = target_exec.version + 1,
    updated_at = pg_catalog.clock_timestamp()
FROM candidate
WHERE target_exec.execution_id = candidate.execution_id
RETURNING target_exec.*;
"""

SQL_CLAIM_NEXT_FOR_RECONCILIATION = """
WITH candidate AS (
    SELECT e.execution_id
    FROM orbi_app.noca_executions AS e
    WHERE e.status IN (
        'STARTING', 'RUNNING', 'AWAITING_FEEDBACK',
        'PAUSED', 'INTERRUPTED', 'RECOVERY_REQUIRED'
    )
      AND (e.lease_expires_at IS NULL OR e.lease_expires_at <= pg_catalog.clock_timestamp())
      AND (e.next_reconcile_after IS NULL OR e.next_reconcile_after <= pg_catalog.clock_timestamp())
    ORDER BY
        e.lease_expires_at ASC NULLS FIRST,
        e.next_reconcile_after ASC NULLS FIRST,
        e.last_polled_at ASC NULLS FIRST,
        e.created_at ASC
    LIMIT 1
    FOR UPDATE OF e SKIP LOCKED
)
UPDATE orbi_app.noca_executions AS target_exec
SET claimed_by_worker_id = %(worker_id)s,
    lease_token = %(lease_token)s,
    lease_expires_at = pg_catalog.clock_timestamp() + (%(lease_ttl_seconds)s::double precision * interval '1 second'),
    version = target_exec.version + 1,
    updated_at = pg_catalog.clock_timestamp()
FROM candidate
WHERE target_exec.execution_id = candidate.execution_id
RETURNING target_exec.*;
"""

SQL_STARTUP_DRAIN_GATE = """
SELECT COUNT(*)::bigint AS active_or_stopping_count
FROM orbi_app.noca_executions
WHERE status IN (
    'STARTING', 'RUNNING', 'AWAITING_FEEDBACK',
    'PAUSED', 'INTERRUPTED', 'RECOVERY_REQUIRED', 'STOPPING'
);
"""

# F-01: Lease heartbeat extends lease_expires_at WITHOUT incrementing version (prevents self-fencing)
SQL_RENEW_RECONCILIATION_LEASE = """
UPDATE orbi_app.noca_executions
SET lease_expires_at = pg_catalog.clock_timestamp() + (%(lease_ttl_seconds)s::double precision * interval '1 second'),
    updated_at = pg_catalog.clock_timestamp()
WHERE execution_id = %(execution_id)s
  AND claimed_by_worker_id = %(worker_id)s
  AND lease_token = %(lease_token)s
  AND lease_expires_at IS NOT NULL
  AND lease_expires_at > pg_catalog.clock_timestamp()
  AND status NOT IN ('COMPLETED', 'FAILED', 'STOPPED')
RETURNING execution_id, lease_expires_at, version;
"""

# F-01: Sole CLAIMED_NOT_LAUNCHED -> LAUNCH_ATTEMPTED path
SQL_MARK_LAUNCH_ATTEMPTED = """
UPDATE orbi_app.noca_executions
SET launch_provenance = 'LAUNCH_ATTEMPTED',
    launch_attempted_at = pg_catalog.clock_timestamp(),
    version = version + 1,
    updated_at = pg_catalog.clock_timestamp()
WHERE execution_id = %(execution_id)s
  AND version = %(expected_version)s
  AND status = 'STARTING'
  AND launch_provenance = 'CLAIMED_NOT_LAUNCHED'
  AND launch_attempted_at IS NULL
  AND claimed_by_worker_id = %(worker_id)s
  AND lease_token = %(lease_token)s
  AND lease_expires_at IS NOT NULL
  AND lease_expires_at > pg_catalog.clock_timestamp()
RETURNING *;
"""

# §12.5: Generic non-observational state update (ZERO launch_provenance or noca_reported_state writes!)
SQL_UPDATE_EXECUTION_STATE_FENCED = """
UPDATE orbi_app.noca_executions
SET status = %(new_status)s,
    visibility_grace_anchor_at = CASE
        WHEN %(stamp_grace_anchor)s AND launch_provenance = 'UNKNOWN'
        THEN COALESCE(visibility_grace_anchor_at, pg_catalog.clock_timestamp())
        ELSE visibility_grace_anchor_at
    END,
    last_event_seq = GREATEST(last_event_seq, COALESCE(%(last_event_seq)s, last_event_seq)),
    last_event_at = CASE WHEN %(has_new_events)s THEN pg_catalog.clock_timestamp() ELSE last_event_at END,
    last_polled_at = CASE WHEN %(mark_polled)s THEN pg_catalog.clock_timestamp() ELSE last_polled_at END,
    stale_runner_suspected = COALESCE(%(stale_runner_suspected)s, stale_runner_suspected),
    error_code = COALESCE(%(error_code)s, error_code),
    error_message = COALESCE(%(error_message)s, error_message),
    completed_at = CASE
        WHEN %(new_status)s = 'FAILED' THEN COALESCE(completed_at, pg_catalog.clock_timestamp())
        ELSE completed_at
    END,
    queued_query = CASE
        WHEN %(new_status)s = 'FAILED' THEN NULL
        ELSE queued_query
    END,
    claimed_by_worker_id = CASE WHEN %(new_status)s = 'FAILED' THEN NULL ELSE claimed_by_worker_id END,
    lease_token = CASE WHEN %(new_status)s = 'FAILED' THEN NULL ELSE lease_token END,
    lease_expires_at = CASE WHEN %(new_status)s = 'FAILED' THEN NULL ELSE lease_expires_at END,
    lookup_failure_count = COALESCE(%(lookup_failure_count)s, lookup_failure_count),
    next_reconcile_after = CASE
        WHEN %(new_status)s::text = 'FAILED' THEN NULL
        WHEN %(update_next_reconcile)s::boolean THEN (
            CASE WHEN %(backoff_seconds)s::double precision IS NULL THEN NULL
                 ELSE pg_catalog.clock_timestamp() + (%(backoff_seconds)s::double precision * interval '1 second')
            END
        )
        ELSE next_reconcile_after
    END,
    version = version + 1,
    updated_at = pg_catalog.clock_timestamp()
WHERE execution_id = %(execution_id)s
  AND version = %(expected_version)s
  AND claimed_by_worker_id = %(worker_id)s
  AND lease_token = %(lease_token)s
  AND lease_expires_at IS NOT NULL
  AND lease_expires_at > pg_catalog.clock_timestamp()
  AND status NOT IN ('COMPLETED', 'FAILED', 'STOPPED')
  AND (
      (
          %(worker_mode)s::text = 'DISPATCHER_START'
          AND status = 'STARTING'
          AND (
              (%(new_status)s::text = 'INTERRUPTED')
              OR (
                  %(new_status)s::text = 'FAILED'
                  AND launch_provenance = 'CLAIMED_NOT_LAUNCHED'
                  AND launch_attempted_at IS NULL
                  AND %(error_code)s::text IN (
                      'invalid_arguments', 'invalid_configuration',
                      'runner_platform_unsupported', 'noca_disabled'
                  )
              )
          )
      )
      OR (
          %(worker_mode)s::text = 'NON_STOP_WORKER'
          AND status IN ('STARTING', 'RUNNING', 'AWAITING_FEEDBACK', 'PAUSED', 'INTERRUPTED', 'RECOVERY_REQUIRED')
          AND (
              %(new_status)s::text = status
              OR %(new_status)s::text IN ('INTERRUPTED', 'RECOVERY_REQUIRED')
          )
      )
      OR (
          %(worker_mode)s::text = 'STOP_WORKER'
          AND status = 'STOPPING'
          AND active_stop_operation_id IS NOT NULL
          AND kill_switch_state <> 'NONE'
          AND (
              %(new_status)s::text = 'STOPPING'
              OR (%(new_status)s::text = 'RECOVERY_REQUIRED' AND launch_provenance = 'LAUNCH_CONFIRMED')
          )
      )
  )
RETURNING *;
"""

SQL_RELEASE_RECONCILIATION_LEASE = """
UPDATE orbi_app.noca_executions
SET claimed_by_worker_id = NULL,
    lease_token = NULL,
    lease_expires_at = NULL,
    updated_at = pg_catalog.clock_timestamp()
WHERE execution_id = %(execution_id)s
  AND claimed_by_worker_id = %(worker_id)s
  AND lease_token = %(lease_token)s
RETURNING execution_id;
"""

SQL_CLAIM_NEXT_QUEUED_FOR_DISPATCH = """
WITH candidate AS (
    SELECT e.execution_id
    FROM orbi_app.noca_executions AS e
    WHERE e.status = 'QUEUED'
      AND e.queued_query IS NOT NULL
      AND NOT EXISTS (
          SELECT 1
          FROM orbi_app.noca_executions AS active_e
          WHERE active_e.status IN (
              'STARTING', 'RUNNING', 'AWAITING_FEEDBACK', 'PAUSED',
              'INTERRUPTED', 'RECOVERY_REQUIRED', 'STOPPING'
          )
            AND (active_e.sandbox_id = e.sandbox_id OR active_e.desktop_target_id = e.desktop_target_id)
      )
    ORDER BY e.created_at ASC, e.execution_id ASC
    LIMIT 1
    FOR UPDATE OF e SKIP LOCKED
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = 'STARTING',
    launch_provenance = 'CLAIMED_NOT_LAUNCHED',
    launch_attempted_at = NULL,
    claimed_by_worker_id = %(worker_id)s,
    lease_token = %(lease_token)s,
    lease_expires_at = pg_catalog.clock_timestamp() + (%(lease_ttl_seconds)s::double precision * interval '1 second'),
    version = target_exec.version + 1,
    updated_at = pg_catalog.clock_timestamp()
FROM candidate
WHERE target_exec.execution_id = candidate.execution_id
RETURNING target_exec.*;
"""

SQL_INSERT_CONSUMED_GRANT = """
INSERT INTO orbi_app.noca_consumed_grants (
    grant_id,
    tenant_id,
    user_id,
    action,
    resource_id,
    request_fingerprint,
    idempotency_key,
    key_id,
    issued_at,
    expires_at
)
VALUES (
    %(grant_id)s,
    %(tenant_id)s,
    %(user_id)s,
    %(action)s,
    %(resource_id)s,
    %(request_fingerprint)s,
    %(idempotency_key)s,
    %(key_id)s,
    %(issued_at)s,
    %(expires_at)s
);
"""

SQL_PRUNE_EXPIRED_CONSUMED_GRANTS = """
DELETE FROM orbi_app.noca_consumed_grants
WHERE expires_at < pg_catalog.clock_timestamp() - interval '1 hour';
"""

# Shared Statement 1 for §12.9a–g (executed inside the SAME with conn.transaction(): as Statement 2)
SQL_INSERT_OBSERVATION = """
INSERT INTO orbi_app.noca_observations (
    observation_id, execution_id, tenant_id, sandbox_id, sandbox_name, noca_task_id,
    observation_kind, reported_state, noca_revision,
    status_exit_code, status_error_code, status_response_sha256,
    list_corroborated, list_complete, list_task_count, list_response_sha256,
    stop_operation_id, observed_by_worker_id, observed_lease_token, observed_execution_version,
    transport_source, captured_at, expires_at, evidence_payload
)
VALUES (
    %(observation_id)s, %(execution_id)s, %(tenant_id)s, %(sandbox_id)s, %(sandbox_name)s, %(noca_task_id)s,
    %(observation_kind)s, %(reported_state)s, %(noca_revision)s,
    %(status_exit_code)s, %(status_error_code)s, %(status_response_sha256)s,
    %(list_corroborated)s, %(list_complete)s, %(list_task_count)s, %(list_response_sha256)s,
    %(stop_operation_id)s, %(worker_id)s, %(lease_token)s, %(expected_version)s,
    %(transport_source)s, %(captured_at)s, %(expires_at)s, %(evidence_payload)s
);
"""

# §12.9a: TX-STOP-2-POSITIVE-STOP
SQL_TX_STOP_2_POSITIVE_STOP = """
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.version, e.active_stop_operation_id, e.claimed_by_worker_id, e.lease_token
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND e.status = 'STOPPING'
      AND e.kill_switch_state IN (
          'STOP_REQUESTED', 'NOCA_TASK_STOP_CONFIRMED',
          'CONTROLLER_ACTIVITY_DRAINED', 'DESKTOP_INPUT_HALT_VERIFIED'
      )
      AND e.active_stop_operation_id IS NOT NULL
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'TASK_STATUS', ARRAY['stopped']::text[], le.active_stop_operation_id,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, NULL
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = 'STOPPED',
    launch_provenance = 'LAUNCH_CONFIRMED',
    kill_switch_state = CASE
        WHEN target_exec.kill_switch_state = 'STOP_REQUESTED' THEN 'NOCA_TASK_STOP_CONFIRMED'
        ELSE target_exec.kill_switch_state
    END,
    kill_switch_evidence = target_exec.kill_switch_evidence || jsonb_build_object(
        'stop_disposition', 'NOCA_TASK_STOP_CONFIRMED',
        'noca_stop_confirmed', true,
        'observation_id', co.observation_id,
        'noca_reported_state', co.reported_state,
        'noca_stopped_revision', co.noca_revision,
        'captured_at', co.captured_at,
        'ingested_at', co.ingested_at,
        'status_response_sha256', co.status_response_sha256
    ),
    noca_reported_state = co.reported_state,
    noca_revision = GREATEST(target_exec.noca_revision, COALESCE(co.noca_revision, target_exec.noca_revision)),
    terminal_observation_id = co.observation_id,
    active_stop_operation_id = NULL,
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = FALSE,
    queued_query = NULL,
    completed_at = COALESCE(target_exec.completed_at, pg_catalog.clock_timestamp()),
    claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, next_reconcile_after = NULL,
    version = target_exec.version + 1, updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
"""

# §12.9b: TX-STOP-2-NEVER-LAUNCHED (F-03 mandatory STOP_REQUESTED + DEFENSIVE_ABSENCE ONLY)
SQL_TX_STOP_2_NEVER_LAUNCHED = """
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.version, e.active_stop_operation_id, e.claimed_by_worker_id, e.lease_token
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND e.status = 'STOPPING'
      AND e.kill_switch_state = 'STOP_REQUESTED'
      AND e.launch_provenance = 'CLAIMED_NOT_LAUNCHED'
      AND e.launch_attempted_at IS NULL
      AND e.active_stop_operation_id IS NOT NULL
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'DEFENSIVE_ABSENCE', NULL, le.active_stop_operation_id,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, NULL
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = 'STOPPED',
    kill_switch_evidence = target_exec.kill_switch_evidence || jsonb_build_object(
        'stop_disposition', 'NOT_LAUNCHED_CONFIRMED_ABSENT',
        'noca_stop_confirmed', false,
        'observation_id', co.observation_id,
        'captured_at', co.captured_at,
        'ingested_at', co.ingested_at,
        'status_response_sha256', co.status_response_sha256
    ),
    error_code = COALESCE(target_exec.error_code, 'stopped_before_launch'),
    terminal_observation_id = co.observation_id,
    active_stop_operation_id = NULL,
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = FALSE,
    queued_query = NULL,
    completed_at = COALESCE(target_exec.completed_at, pg_catalog.clock_timestamp()),
    claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, next_reconcile_after = NULL,
    version = target_exec.version + 1, updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
"""

# §12.9c: TX-STOP-2-ABSENT-AFTER-GRACE (F-03 mandatory STOP_REQUESTED + CORROBORATED_ABSENCE ONLY)
SQL_TX_STOP_2_ABSENT_AFTER_GRACE = """
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.version, e.active_stop_operation_id, e.claimed_by_worker_id, e.lease_token,
           COALESCE(e.launch_attempted_at, e.visibility_grace_anchor_at)
               + (%(grace_seconds)s::double precision * interval '1 second') AS grace_deadline
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND e.status = 'STOPPING'
      AND e.kill_switch_state = 'STOP_REQUESTED'
      AND (
          e.launch_provenance = 'LAUNCH_ATTEMPTED'
          OR (e.launch_provenance = 'UNKNOWN' AND e.is_legacy_0022_backfill = TRUE)
      )
      AND COALESCE(e.launch_attempted_at, e.visibility_grace_anchor_at) IS NOT NULL
      AND pg_catalog.clock_timestamp() >= COALESCE(e.launch_attempted_at, e.visibility_grace_anchor_at)
          + (%(grace_seconds)s::double precision * interval '1 second')
      AND e.active_stop_operation_id IS NOT NULL
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'CORROBORATED_ABSENCE', NULL, le.active_stop_operation_id,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, le.grace_deadline
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = 'STOPPED',
    kill_switch_evidence = target_exec.kill_switch_evidence || jsonb_build_object(
        'stop_disposition', 'NOT_LAUNCHED_CONFIRMED_ABSENT_AFTER_GRACE',
        'noca_stop_confirmed', false,
        'observation_id', co.observation_id,
        'list_task_count', co.list_task_count,
        'captured_at', co.captured_at,
        'ingested_at', co.ingested_at,
        'status_response_sha256', co.status_response_sha256,
        'list_response_sha256', co.list_response_sha256
    ),
    error_code = COALESCE(target_exec.error_code, 'stopped_absent_after_grace'),
    terminal_observation_id = co.observation_id,
    active_stop_operation_id = NULL,
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = FALSE,
    queued_query = NULL,
    completed_at = COALESCE(target_exec.completed_at, pg_catalog.clock_timestamp()),
    claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, next_reconcile_after = NULL,
    version = target_exec.version + 1, updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
"""

# §12.9d: TX-STOP-2-TERMINAL-OBSERVED (F-03 mandatory STOP_REQUESTED, exact 1-to-1 COMPLETED|FAILED)
SQL_TX_STOP_2_TERMINAL_OBSERVED = """
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.version, e.active_stop_operation_id, e.claimed_by_worker_id, e.lease_token
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND %(expected_terminal_status)s::text IN ('COMPLETED', 'FAILED')
      AND e.status = 'STOPPING'
      AND e.kill_switch_state = 'STOP_REQUESTED'
      AND e.active_stop_operation_id IS NOT NULL
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'TASK_STATUS',
        ARRAY[
            CASE %(expected_terminal_status)s::text
                WHEN 'COMPLETED' THEN 'completed'
                WHEN 'FAILED' THEN 'failed'
            END
        ]::text[],
        le.active_stop_operation_id,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, NULL
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = CASE co.reported_state
        WHEN 'completed' THEN 'COMPLETED'
        WHEN 'failed' THEN 'FAILED'
    END,
    launch_provenance = 'LAUNCH_CONFIRMED',
    kill_switch_evidence = target_exec.kill_switch_evidence || jsonb_build_object(
        'stop_disposition', CASE co.reported_state
            WHEN 'completed' THEN 'TERMINAL_COMPLETED_BEFORE_STOP'
            WHEN 'failed' THEN 'TERMINAL_FAILED_BEFORE_STOP'
        END,
        'noca_stop_confirmed', false,
        'observation_id', co.observation_id,
        'noca_reported_state', co.reported_state,
        'captured_at', co.captured_at,
        'ingested_at', co.ingested_at,
        'status_response_sha256', co.status_response_sha256
    ),
    noca_reported_state = co.reported_state,
    noca_revision = GREATEST(target_exec.noca_revision, COALESCE(co.noca_revision, target_exec.noca_revision)),
    terminal_observation_id = co.observation_id,
    final_payload = COALESCE(%(final_payload)s, target_exec.final_payload),
    active_stop_operation_id = NULL,
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = FALSE,
    queued_query = NULL,
    completed_at = COALESCE(target_exec.completed_at, pg_catalog.clock_timestamp()),
    claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, next_reconcile_after = NULL,
    version = target_exec.version + 1, updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
"""

# §12.9e: TX-RECONCILE-TERMINAL-OBSERVED (ordinary worker, exact 1-to-1 STOPPED|COMPLETED|FAILED)
SQL_TX_RECONCILE_TERMINAL_OBSERVED = """
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.version, e.claimed_by_worker_id, e.lease_token
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND %(expected_terminal_status)s::text IN ('STOPPED', 'COMPLETED', 'FAILED')
      AND e.status IN ('STARTING', 'RUNNING', 'AWAITING_FEEDBACK', 'PAUSED', 'INTERRUPTED', 'RECOVERY_REQUIRED')
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'TASK_STATUS',
        ARRAY[
            CASE %(expected_terminal_status)s::text
                WHEN 'STOPPED' THEN 'stopped'
                WHEN 'COMPLETED' THEN 'completed'
                WHEN 'FAILED' THEN 'failed'
            END
        ]::text[],
        NULL,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, NULL
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = CASE co.reported_state
        WHEN 'stopped' THEN 'STOPPED'
        WHEN 'completed' THEN 'COMPLETED'
        WHEN 'failed' THEN 'FAILED'
    END,
    launch_provenance = 'LAUNCH_CONFIRMED',
    noca_reported_state = co.reported_state,
    noca_revision = GREATEST(target_exec.noca_revision, COALESCE(co.noca_revision, target_exec.noca_revision)),
    terminal_observation_id = co.observation_id,
    final_payload = COALESCE(%(final_payload)s, target_exec.final_payload),
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = FALSE,
    queued_query = NULL,
    completed_at = COALESCE(target_exec.completed_at, pg_catalog.clock_timestamp()),
    claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, next_reconcile_after = NULL,
    version = target_exec.version + 1, updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
"""

# §12.9f-i: TX-RECONCILE-ABSENT-FAILED Branch (i) (CLAIMED_NOT_LAUNCHED + DEFENSIVE_ABSENCE ONLY)
SQL_TX_RECONCILE_ABSENT_FAILED_NEVER_LAUNCHED = """
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.version, e.claimed_by_worker_id, e.lease_token
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND e.status = 'STARTING'
      AND e.kill_switch_state = 'NONE'
      AND e.launch_provenance = 'CLAIMED_NOT_LAUNCHED'
      AND e.launch_attempted_at IS NULL
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'DEFENSIVE_ABSENCE', NULL, NULL,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, NULL
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = 'FAILED',
    error_code = COALESCE(target_exec.error_code, 'crashed_before_launch'),
    terminal_observation_id = co.observation_id,
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = FALSE,
    queued_query = NULL,
    completed_at = COALESCE(target_exec.completed_at, pg_catalog.clock_timestamp()),
    claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, next_reconcile_after = NULL,
    version = target_exec.version + 1, updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
"""

# §12.9f-ii: TX-RECONCILE-ABSENT-FAILED Branch (ii) (UNKNOWN|LAUNCH_ATTEMPTED + CORROBORATED_ABSENCE ONLY)
SQL_TX_RECONCILE_ABSENT_FAILED_AFTER_GRACE = """
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.version, e.claimed_by_worker_id, e.lease_token,
           COALESCE(e.launch_attempted_at, e.visibility_grace_anchor_at)
               + (%(grace_seconds)s::double precision * interval '1 second') AS grace_deadline
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND e.status IN ('STARTING', 'INTERRUPTED')
      AND e.kill_switch_state = 'NONE'
      AND (
          e.launch_provenance = 'LAUNCH_ATTEMPTED'
          OR (e.launch_provenance = 'UNKNOWN' AND e.is_legacy_0022_backfill = TRUE)
      )
      AND COALESCE(e.launch_attempted_at, e.visibility_grace_anchor_at) IS NOT NULL
      AND pg_catalog.clock_timestamp() >= COALESCE(e.launch_attempted_at, e.visibility_grace_anchor_at)
          + (%(grace_seconds)s::double precision * interval '1 second')
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'CORROBORATED_ABSENCE', NULL, NULL,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, le.grace_deadline
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = 'FAILED',
    error_code = COALESCE(target_exec.error_code, 'launch_confirmed_absent_after_grace'),
    terminal_observation_id = co.observation_id,
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = FALSE,
    queued_query = NULL,
    completed_at = COALESCE(target_exec.completed_at, pg_catalog.clock_timestamp()),
    claimed_by_worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, next_reconcile_after = NULL,
    version = target_exec.version + 1, updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
"""

# §12.9g: TX-OBSERVE-ACTIVE-STATE (sole non-terminal LAUNCH_CONFIRMED & noca_reported_state writer; F-03 STOPPING guard)
SQL_TX_OBSERVE_ACTIVE_STATE = """
WITH locked_exec AS (
    SELECT e.execution_id, e.tenant_id, e.sandbox_id, e.noca_task_id,
           e.status, e.version, e.active_stop_operation_id,
           e.claimed_by_worker_id, e.lease_token
    FROM orbi_app.noca_executions AS e
    WHERE e.execution_id = %(execution_id)s
      AND e.version = %(expected_version)s
      AND e.status IN (
          'STARTING', 'RUNNING', 'AWAITING_FEEDBACK', 'PAUSED',
          'INTERRUPTED', 'RECOVERY_REQUIRED', 'STOPPING'
      )
      AND (
          e.status <> 'STOPPING'
          OR (
              e.active_stop_operation_id IS NOT NULL
              AND e.kill_switch_state = 'STOP_REQUESTED'
          )
      )
      AND e.claimed_by_worker_id = %(worker_id)s
      AND e.lease_token = %(lease_token)s
      AND e.lease_expires_at IS NOT NULL
      AND e.lease_expires_at > pg_catalog.clock_timestamp()
    FOR UPDATE
),
consumed_obs AS (
    SELECT co.*
    FROM locked_exec AS le
    CROSS JOIN LATERAL orbi_app.consume_noca_observation(
        %(observation_id)s, le.execution_id, le.tenant_id, le.sandbox_id, le.noca_task_id,
        'TASK_STATUS',
        ARRAY['starting', 'running', 'awaiting_feedback', 'paused', 'interrupted']::text[],
        CASE WHEN le.status = 'STOPPING' THEN le.active_stop_operation_id ELSE NULL END,
        le.claimed_by_worker_id, le.lease_token, le.version,
        %(required_transport_source)s, %(max_obs_age_seconds)s, NULL
    ) AS co
)
UPDATE orbi_app.noca_executions AS target_exec
SET status = CASE
        WHEN target_exec.status = 'STOPPING' THEN 'STOPPING'
        WHEN co.reported_state = 'starting' THEN 'STARTING'
        WHEN co.reported_state = 'running' THEN 'RUNNING'
        WHEN co.reported_state = 'awaiting_feedback' THEN 'AWAITING_FEEDBACK'
        WHEN co.reported_state = 'paused' THEN 'PAUSED'
        WHEN co.reported_state = 'interrupted' THEN 'INTERRUPTED'
    END,
    launch_provenance = 'LAUNCH_CONFIRMED',
    noca_reported_state = co.reported_state,
    noca_revision = GREATEST(target_exec.noca_revision, COALESCE(co.noca_revision, target_exec.noca_revision)),
    queued_query = NULL,
    lookup_failure_count = 0,
    last_polled_at = pg_catalog.clock_timestamp(),
    stale_runner_suspected = COALESCE(%(stale_runner_suspected)s, FALSE),
    next_reconcile_after = CASE
        WHEN %(update_next_reconcile)s::boolean THEN (
            CASE WHEN %(backoff_seconds)s::double precision IS NULL THEN NULL
                 ELSE pg_catalog.clock_timestamp() + (%(backoff_seconds)s::double precision * interval '1 second')
            END
        )
        ELSE target_exec.next_reconcile_after
    END,
    version = target_exec.version + 1,
    updated_at = pg_catalog.clock_timestamp()
FROM consumed_obs AS co
WHERE target_exec.execution_id = %(execution_id)s
RETURNING target_exec.*;
"""

# §12.10: Uniform fail-closed queued_query scrub rejecting any unexpired active lease
SQL_SCRUB_QUEUED_QUERY = """
UPDATE orbi_app.noca_executions
SET queued_query = NULL,
    version = version + 1,
    updated_at = pg_catalog.clock_timestamp()
WHERE execution_id = %(execution_id)s
  AND tenant_id = %(tenant_id)s
  AND queued_query IS NOT NULL
  AND (lease_expires_at IS NULL OR lease_expires_at <= pg_catalog.clock_timestamp())
RETURNING execution_id, version;
"""


class NocaStorePort(Protocol):
    """Repository interface implemented by ``PostgresNocaStore`` (and in-memory test doubles)."""

    def register_desktop_target(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        slug: str,
        display_name: str,
        host_identity: str,
        os_kind: str,
        controller_port: int = 8000,
        companion_endpoint: str | None = None,
        metadata: dict[str, Any] | None = None,
        desktop_target_id: UUID | None = None,
    ) -> NocaDesktopTargetRecord: ...

    def get_desktop_target(self, desktop_target_id: UUID) -> NocaDesktopTargetRecord | None: ...

    def register_sandbox(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        desktop_target_id: UUID,
        sandbox_name: str,
        agent_runtime: str = "native",
        openshell_workspace: str = "default",
        noca_version_pin: str = "v0.0.2",
        openshell_version_pin: str = "v0.1.4",
        is_lite: bool = False,
        metadata: dict[str, Any] | None = None,
        sandbox_id: UUID | None = None,
    ) -> NocaSandboxRecord: ...

    def get_sandbox(self, sandbox_id: UUID) -> NocaSandboxRecord | None: ...

    def create_execution(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        sandbox_id: UUID,
        desktop_target_id: UUID,
        noca_task_id: str,
        authorization_ref: str,
        initial_status: NocaExecutionStatus = NocaExecutionStatus.STARTING,
        orbi_task_id: UUID | None = None,
        claimed_by_worker_id: str | None = None,
        lease_token: UUID | None = None,
        lease_expires_at: datetime | None = None,
        execution_id: UUID | None = None,
    ) -> NocaExecutionRecord: ...

    def activate_queued_execution(
        self,
        execution_id: UUID,
        *,
        claimed_by_worker_id: str | None = None,
        lease_token: UUID | None = None,
        lease_expires_at: datetime | None = None,
    ) -> NocaExecutionRecord: ...

    def get_execution(self, execution_id: UUID) -> NocaExecutionRecord | None: ...

    def update_execution_state(
        self,
        execution_id: UUID,
        *,
        status: NocaExecutionStatus,
        noca_reported_state: str | None = None,
        noca_revision: int | None = None,
        last_event_seq: int | None = None,
        last_event_at: datetime | None = None,
        last_polled_at: datetime | None = None,
        stale_runner_suspected: bool | None = None,
        final_payload: dict[str, Any] | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
        completed_at: datetime | None = None,
    ) -> NocaExecutionRecord: ...

    def update_kill_switch_state(
        self,
        execution_id: UUID,
        *,
        tier: KillSwitchTier,
        evidence: dict[str, Any],
    ) -> NocaExecutionRecord: ...

    def upsert_hil_request(
        self,
        *,
        execution_id: UUID,
        tenant_id: UUID,
        request: NocaHilRequest,
        expires_at: datetime | None = None,
    ) -> NocaHilRecord: ...

    def get_hil_request(self, execution_id: UUID, noca_request_id: str) -> NocaHilRecord | None: ...

    def list_hil_requests(self, execution_id: UUID) -> tuple[NocaHilRecord, ...]: ...

    def update_hil_dispatch_state(
        self,
        execution_id: UUID,
        noca_request_id: str,
        *,
        orbi_dispatch_status: OrbiDispatchStatus,
        noca_status: NocaRequestStatus | None = None,
        dispatched_response: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
        response_recorded_seq: int | None = None,
        response_consumed_seq: int | None = None,
        superseded_seq: int | None = None,
    ) -> NocaHilRecord: ...


class NocaPhase2StorePort(NocaStorePort, Protocol):
    """Extended Phase 2 store protocol covering v7.2 §12.1–§12.10 atomic contracts."""

    def startup_drain_gate(self) -> int: ...

    def count_executions_by_status(self) -> dict[str, int]: ...

    def get_execution_by_idempotency_key(
        self,
        *,
        tenant_id: UUID,
        idempotency_key: str,
    ) -> NocaExecutionRecord | None: ...

    def list_executions(
        self,
        *,
        tenant_id: UUID,
        status: NocaExecutionStatus | None = None,
        limit: int = 100,
    ) -> tuple[NocaExecutionRecord, ...]: ...

    def create_execution_with_grant(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        sandbox_id: UUID,
        desktop_target_id: UUID,
        noca_task_id: str,
        grant: NocaAuthorizationGrant,
        initial_status: NocaExecutionStatus = NocaExecutionStatus.QUEUED,
        queued_query: str | None = None,
        idempotency_key: str | None = None,
        request_fingerprint: str | None = None,
        orbi_task_id: UUID | None = None,
        execution_id: UUID | None = None,
        audit_service: AuditRecorderPort | None = None,
        correlation_id: UUID | None = None,
    ) -> tuple[NocaExecutionRecord, bool]: ...

    def claim_next_stopping_for_recovery(
        self,
        *,
        worker_id: str,
        lease_token: UUID,
        lease_ttl_seconds: float,
    ) -> NocaExecutionRecord | None: ...

    def claim_next_for_reconciliation(
        self,
        *,
        worker_id: str,
        lease_token: UUID,
        lease_ttl_seconds: float,
    ) -> NocaExecutionRecord | None: ...

    def renew_reconciliation_lease(
        self,
        *,
        execution_id: UUID,
        worker_id: str,
        lease_token: UUID,
        lease_ttl_seconds: float,
    ) -> tuple[datetime, int] | None: ...

    def mark_launch_attempted(
        self,
        *,
        execution_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
    ) -> NocaExecutionRecord: ...

    def update_execution_state_fenced(
        self,
        *,
        execution_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        worker_mode: WorkerMode,
        new_status: NocaExecutionStatus,
        stamp_grace_anchor: bool = False,
        last_event_seq: int | None = None,
        has_new_events: bool = False,
        mark_polled: bool = False,
        stale_runner_suspected: bool | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
        lookup_failure_count: int | None = None,
        update_next_reconcile: bool = False,
        backoff_seconds: float | None = None,
    ) -> NocaExecutionRecord: ...

    def release_reconciliation_lease(
        self,
        *,
        execution_id: UUID,
        worker_id: str,
        lease_token: UUID,
    ) -> bool: ...

    def claim_next_queued_for_dispatch(
        self,
        *,
        worker_id: str,
        lease_token: UUID,
        lease_ttl_seconds: float,
        max_attempts: int = 5,
    ) -> NocaExecutionRecord | None: ...

    def request_stop_atomic(
        self,
        *,
        execution_id: UUID,
        tenant_id: UUID,
        grant: NocaAuthorizationGrant,
        stop_worker_id: str,
        stop_lease_token: UUID,
        lease_ttl_seconds: float,
        audit_service: AuditRecorderPort | None = None,
        correlation_id: UUID | None = None,
    ) -> tuple[NocaExecutionRecord, str]: ...

    def complete_stop_positive_confirmed(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        stop_operation_id: UUID,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord: ...

    def complete_stop_never_launched(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        stop_operation_id: UUID,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord: ...

    def complete_stop_absent_after_grace(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        stop_operation_id: UUID,
        grace_seconds: float,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord: ...

    def complete_stop_terminal_observed(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        stop_operation_id: UUID,
        expected_terminal_status: NocaExecutionStatus,
        final_payload: dict[str, Any] | None = None,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord: ...

    def complete_reconcile_terminal_observed(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        expected_terminal_status: NocaExecutionStatus,
        final_payload: dict[str, Any] | None = None,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord: ...

    def complete_reconcile_absent_never_launched(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord: ...

    def complete_reconcile_absent_after_grace(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        grace_seconds: float,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord: ...

    def observe_active_state_atomic(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        stop_operation_id: UUID | None = None,
        stale_runner_suspected: bool = False,
        update_next_reconcile: bool = False,
        backoff_seconds: float | None = None,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord: ...

    def scrub_queued_query(self, *, execution_id: UUID, tenant_id: UUID) -> bool: ...

    def prune_expired_consumed_grants(self) -> int: ...

    def list_active_noca_task_ids_for_sandbox(self, sandbox_id: UUID) -> frozenset[str]: ...

    def force_close_destroyed_atomic(
        self,
        *,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        desktop_target_id: UUID,
        canonical_desktop_id: str,
        grant: NocaAuthorizationGrant,
        approval: BreakGlassApprovalProof,
        evidence: ForceCloseDestroyedEvidence,
        idempotency_key: str,
        request_fingerprint: str,
        reason: str,
        audit_service: AuditRecorderPort | None = None,
        correlation_id: UUID | None = None,
    ) -> tuple[NocaExecutionRecord, bool, bool]: ...


def validate_kill_switch_transition(
    current: KillSwitchTier,
    target: KillSwitchTier,
    evidence: dict[str, Any],
) -> None:
    """Enforce ADR-015 §1 monotonic 3-tier kill-switch verification invariants."""
    if target.rank < current.rank:
        raise NocaKillSwitchInvariantError(
            f"Kill-switch tier cannot regress from {current.value} to {target.value}"
        )
    if target == KillSwitchTier.NOCA_TASK_STOP_CONFIRMED:
        if not evidence.get("noca_stop_confirmed"):
            raise NocaKillSwitchInvariantError(
                "NOCA_TASK_STOP_CONFIRMED requires evidence['noca_stop_confirmed']=True"
            )
    elif target == KillSwitchTier.CONTROLLER_ACTIVITY_DRAINED:
        if current.rank < KillSwitchTier.NOCA_TASK_STOP_CONFIRMED.rank:
            raise NocaKillSwitchInvariantError(
                "CONTROLLER_ACTIVITY_DRAINED requires NOCA_TASK_STOP_CONFIRMED first"
            )
        if not evidence.get("controller_drained_verified"):
            raise NocaKillSwitchInvariantError(
                "CONTROLLER_ACTIVITY_DRAINED requires independent evidence['controller_drained_verified']=True"
            )
    elif target == KillSwitchTier.DESKTOP_INPUT_HALT_VERIFIED:
        if current.rank < KillSwitchTier.CONTROLLER_ACTIVITY_DRAINED.rank:
            raise NocaKillSwitchInvariantError(
                "DESKTOP_INPUT_HALT_VERIFIED requires CONTROLLER_ACTIVITY_DRAINED first; "
                "a stopped NOCA task alone NEVER proves desktop input isolation (ADR-015 §1)"
            )
        if not evidence.get("independent_host_halt_verified"):
            raise NocaKillSwitchInvariantError(
                "DESKTOP_INPUT_HALT_VERIFIED requires independent host verification "
                "evidence['independent_host_halt_verified']=True"
            )


def _map_unique_violation(exc: psycopg.errors.UniqueViolation) -> NocaConcurrencyConflictError | NocaIdempotencyConflictError | NocaGrantValidationError:
    constraint = (exc.diag.constraint_name or "").strip() if exc.diag else ""
    if constraint == SANDBOX_ACTIVE_CONSTRAINT:
        return NocaSandboxBusyError(
            "Sandbox already has an active NOCA execution (uq_noca_executions_one_active_per_sandbox)"
        )
    if constraint == DESKTOP_TARGET_ACTIVE_CONSTRAINT:
        return NocaDesktopTargetBusyError(
            "Desktop target already has an active NOCA execution on another sandbox "
            "(uq_noca_executions_one_active_per_desktop_target)"
        )
    if constraint == TENANT_IDEMPOTENCY_CONSTRAINT:
        return NocaIdempotencyConflictError(
            "Idempotency key already exists for tenant (uq_noca_executions_tenant_idempotency_key)"
        )
    if constraint == CONSUMED_GRANTS_PK_CONSTRAINT:
        return NocaGrantValidationError(
            "Authorization grant has already been consumed (noca_consumed_grants_pkey)",
            code="grant_replayed",
        )
    return NocaConcurrencyConflictError(
        f"Unique constraint violation ({constraint or 'unknown'}): {exc}"
    )


def _row_to_desktop_target(row: dict[str, Any]) -> NocaDesktopTargetRecord:
    return NocaDesktopTargetRecord(
        desktop_target_id=row["desktop_target_id"],
        tenant_id=row["tenant_id"],
        owner_user_id=row["owner_user_id"],
        slug=row["slug"],
        display_name=row["display_name"],
        host_identity=row["host_identity"],
        os_kind=row["os_kind"],
        controller_port=int(row["controller_port"]),
        companion_endpoint=row["companion_endpoint"],
        status=NocaDesktopTargetStatus(row["status"]),
        metadata=dict(row["metadata"] or {}),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        canonical_desktop_id=(
            str(row["canonical_desktop_id"])
            if row.get("canonical_desktop_id")
            else canonicalize_desktop_target_identity(str(row["host_identity"]))
        ),
    )


def _row_to_sandbox(row: dict[str, Any]) -> NocaSandboxRecord:
    return NocaSandboxRecord(
        sandbox_id=row["sandbox_id"],
        tenant_id=row["tenant_id"],
        owner_user_id=row["owner_user_id"],
        desktop_target_id=row["desktop_target_id"],
        sandbox_name=row["sandbox_name"],
        agent_runtime=row["agent_runtime"],
        openshell_workspace=row["openshell_workspace"],
        noca_version_pin=row["noca_version_pin"],
        openshell_version_pin=row["openshell_version_pin"],
        is_lite=bool(row["is_lite"]),
        status=NocaSandboxStatus(row["status"]),
        metadata=dict(row["metadata"] or {}),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _row_to_execution(row: dict[str, Any]) -> NocaExecutionRecord:
    raw_provenance = row.get("launch_provenance")
    return NocaExecutionRecord(
        execution_id=row["execution_id"],
        tenant_id=row["tenant_id"],
        owner_user_id=row["owner_user_id"],
        orbi_task_id=row["orbi_task_id"],
        sandbox_id=row["sandbox_id"],
        desktop_target_id=row["desktop_target_id"],
        noca_task_id=row["noca_task_id"],
        authorization_ref=row["authorization_ref"],
        status=NocaExecutionStatus(row["status"]),
        noca_reported_state=row["noca_reported_state"],
        noca_revision=int(row["noca_revision"]),
        last_event_seq=int(row["last_event_seq"]),
        last_event_at=row["last_event_at"],
        last_polled_at=row["last_polled_at"],
        stale_runner_suspected=bool(row["stale_runner_suspected"]),
        kill_switch_state=KillSwitchTier(row["kill_switch_state"]),
        kill_switch_evidence=dict(row["kill_switch_evidence"] or {}),
        claimed_by_worker_id=row["claimed_by_worker_id"],
        lease_token=row["lease_token"],
        lease_expires_at=row["lease_expires_at"],
        version=int(row["version"]),
        final_payload=dict(row["final_payload"]) if row["final_payload"] is not None else None,
        error_code=row["error_code"],
        error_message=row["error_message"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        completed_at=row["completed_at"],
        idempotency_key=row.get("idempotency_key"),
        request_fingerprint=row.get("request_fingerprint"),
        queued_query=row.get("queued_query"),
        launch_provenance=(
            LaunchProvenance(raw_provenance)
            if raw_provenance is not None
            else LaunchProvenance.CLAIMED_NOT_LAUNCHED
        ),
        launch_attempted_at=row.get("launch_attempted_at"),
        visibility_grace_anchor_at=row.get("visibility_grace_anchor_at"),
        active_stop_operation_id=row.get("active_stop_operation_id"),
        terminal_observation_id=row.get("terminal_observation_id"),
        lookup_failure_count=int(row.get("lookup_failure_count") or 0),
        next_reconcile_after=row.get("next_reconcile_after"),
        is_legacy_0022_backfill=bool(row.get("is_legacy_0022_backfill", False)),
    )


def _row_to_hil(row: dict[str, Any]) -> NocaHilRecord:
    return NocaHilRecord(
        hil_record_id=row["hil_record_id"],
        execution_id=row["execution_id"],
        tenant_id=row["tenant_id"],
        noca_request_id=row["noca_request_id"],
        request_kind=NocaHilRequestKind(row["request_kind"]),
        question=row["question"],
        approvals_payload=list(row["approvals_payload"] or []),
        noca_status=NocaRequestStatus(row["noca_status"]),
        orbi_dispatch_status=OrbiDispatchStatus(row["orbi_dispatch_status"]),
        dispatched_response=(
            dict(row["dispatched_response"]) if row["dispatched_response"] is not None else None
        ),
        idempotency_key=row["idempotency_key"],
        response_recorded_seq=row["response_recorded_seq"],
        response_consumed_seq=row["response_consumed_seq"],
        superseded_seq=row["superseded_seq"],
        expires_at=row["expires_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


class PostgresNocaStore:
    """PostgreSQL implementation of ``NocaStorePort`` on ``orbi_app``."""

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def register_desktop_target(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        slug: str,
        display_name: str,
        host_identity: str,
        os_kind: str,
        controller_port: int = 8000,
        companion_endpoint: str | None = None,
        metadata: dict[str, Any] | None = None,
        desktop_target_id: UUID | None = None,
    ) -> NocaDesktopTargetRecord:
        target_id = desktop_target_id or uuid4()
        normalized_host = host_identity.strip().lower()
        canonical_id = canonicalize_desktop_target_identity(normalized_host)
        with self._pools.app_connection() as conn:
            try:
                has_canon_col = conn.execute(
                    """
                    SELECT 1
                    FROM information_schema.columns
                    WHERE table_schema = 'orbi_app'
                      AND table_name = 'noca_desktop_targets'
                      AND column_name = 'canonical_desktop_id'
                    """
                ).fetchone()
                if has_canon_col is not None:
                    row = conn.execute(
                        """
                        INSERT INTO orbi_app.noca_desktop_targets (
                            desktop_target_id,
                            tenant_id,
                            owner_user_id,
                            slug,
                            display_name,
                            host_identity,
                            canonical_desktop_id,
                            os_kind,
                            controller_port,
                            companion_endpoint,
                            metadata
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        RETURNING *
                        """,
                        (
                            target_id,
                            tenant_id,
                            owner_user_id,
                            slug.strip(),
                            display_name.strip(),
                            normalized_host,
                            canonical_id,
                            os_kind.strip().lower(),
                            controller_port,
                            companion_endpoint,
                            Jsonb(metadata or {}),
                        ),
                    ).fetchone()
                else:
                    row = conn.execute(
                        """
                        INSERT INTO orbi_app.noca_desktop_targets (
                            desktop_target_id,
                            tenant_id,
                            owner_user_id,
                            slug,
                            display_name,
                            host_identity,
                            os_kind,
                            controller_port,
                            companion_endpoint,
                            metadata
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        RETURNING *
                        """,
                        (
                            target_id,
                            tenant_id,
                            owner_user_id,
                            slug.strip(),
                            display_name.strip(),
                            normalized_host,
                            os_kind.strip().lower(),
                            controller_port,
                            companion_endpoint,
                            Jsonb(metadata or {}),
                        ),
                    ).fetchone()
                conn.commit()
            except psycopg.errors.UniqueViolation as exc:
                conn.rollback()
                raise _map_unique_violation(exc) from exc
            except Exception:
                conn.rollback()
                raise
        assert row is not None
        return _row_to_desktop_target(row)

    def get_desktop_target(self, desktop_target_id: UUID) -> NocaDesktopTargetRecord | None:
        with self._pools.app_connection() as conn:
            row = conn.execute(
                "SELECT * FROM orbi_app.noca_desktop_targets WHERE desktop_target_id = %s",
                (desktop_target_id,),
            ).fetchone()
        return _row_to_desktop_target(row) if row is not None else None

    def register_sandbox(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        desktop_target_id: UUID,
        sandbox_name: str,
        agent_runtime: str = "native",
        openshell_workspace: str = "default",
        noca_version_pin: str = "v0.0.2",
        openshell_version_pin: str = "v0.1.4",
        is_lite: bool = False,
        metadata: dict[str, Any] | None = None,
        sandbox_id: UUID | None = None,
    ) -> NocaSandboxRecord:
        sid = sandbox_id or uuid4()
        with self._pools.app_connection() as conn:
            try:
                row = conn.execute(
                    """
                    INSERT INTO orbi_app.noca_sandboxes (
                        sandbox_id,
                        tenant_id,
                        owner_user_id,
                        desktop_target_id,
                        sandbox_name,
                        agent_runtime,
                        openshell_workspace,
                        noca_version_pin,
                        openshell_version_pin,
                        is_lite,
                        metadata
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING *
                    """,
                    (
                        sid,
                        tenant_id,
                        owner_user_id,
                        desktop_target_id,
                        sandbox_name.strip(),
                        agent_runtime.strip(),
                        openshell_workspace.strip(),
                        noca_version_pin.strip(),
                        openshell_version_pin.strip(),
                        is_lite,
                        Jsonb(metadata or {}),
                    ),
                ).fetchone()
                conn.commit()
            except psycopg.errors.UniqueViolation as exc:
                conn.rollback()
                raise _map_unique_violation(exc) from exc
            except Exception:
                conn.rollback()
                raise
        assert row is not None
        return _row_to_sandbox(row)

    def get_sandbox(self, sandbox_id: UUID) -> NocaSandboxRecord | None:
        with self._pools.app_connection() as conn:
            row = conn.execute(
                "SELECT * FROM orbi_app.noca_sandboxes WHERE sandbox_id = %s",
                (sandbox_id,),
            ).fetchone()
        return _row_to_sandbox(row) if row is not None else None

    def create_execution(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        sandbox_id: UUID,
        desktop_target_id: UUID,
        noca_task_id: str,
        authorization_ref: str,
        initial_status: NocaExecutionStatus = NocaExecutionStatus.STARTING,
        orbi_task_id: UUID | None = None,
        claimed_by_worker_id: str | None = None,
        lease_token: UUID | None = None,
        lease_expires_at: datetime | None = None,
        execution_id: UUID | None = None,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> NocaExecutionRecord:
        eid = execution_id or uuid4()
        params = (
            eid,
            tenant_id,
            owner_user_id,
            orbi_task_id,
            sandbox_id,
            desktop_target_id,
            noca_task_id,
            authorization_ref,
            initial_status.value,
            claimed_by_worker_id,
            lease_token,
            lease_expires_at,
        )
        sql = """
            INSERT INTO orbi_app.noca_executions (
                execution_id,
                tenant_id,
                owner_user_id,
                orbi_task_id,
                sandbox_id,
                desktop_target_id,
                noca_task_id,
                authorization_ref,
                status,
                claimed_by_worker_id,
                lease_token,
                lease_expires_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING *
        """
        if conn is not None:
            try:
                row = conn.execute(sql, params).fetchone()
            except psycopg.errors.UniqueViolation as exc:
                raise _map_unique_violation(exc) from exc
            assert row is not None
            return _row_to_execution(row)

        with self._pools.app_connection() as owned:
            try:
                row = owned.execute(sql, params).fetchone()
                owned.commit()
            except psycopg.errors.UniqueViolation as exc:
                owned.rollback()
                raise _map_unique_violation(exc) from exc
            except Exception:
                owned.rollback()
                raise
        assert row is not None
        return _row_to_execution(row)

    def activate_queued_execution(
        self,
        execution_id: UUID,
        *,
        claimed_by_worker_id: str | None = None,
        lease_token: UUID | None = None,
        lease_expires_at: datetime | None = None,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> NocaExecutionRecord:
        sql = """
            UPDATE orbi_app.noca_executions
            SET status = %s,
                claimed_by_worker_id = %s,
                lease_token = %s,
                lease_expires_at = %s,
                version = version + 1,
                updated_at = now()
            WHERE execution_id = %s
              AND status = 'QUEUED'
            RETURNING *
        """
        params = (
            NocaExecutionStatus.STARTING.value,
            claimed_by_worker_id,
            lease_token,
            lease_expires_at,
            execution_id,
        )
        if conn is not None:
            try:
                row = conn.execute(sql, params).fetchone()
            except psycopg.errors.UniqueViolation as exc:
                raise _map_unique_violation(exc) from exc
            if row is None:
                raise NocaNotFoundError(f"Queued execution {execution_id} not found")
            return _row_to_execution(row)

        with self._pools.app_connection() as owned:
            try:
                row = owned.execute(sql, params).fetchone()
                if row is None:
                    owned.rollback()
                    raise NocaNotFoundError(f"Queued execution {execution_id} not found")
                owned.commit()
            except psycopg.errors.UniqueViolation as exc:
                owned.rollback()
                raise _map_unique_violation(exc) from exc
            except Exception:
                owned.rollback()
                raise
        return _row_to_execution(row)

    def get_execution(self, execution_id: UUID) -> NocaExecutionRecord | None:
        with self._pools.app_connection() as conn:
            row = conn.execute(
                "SELECT * FROM orbi_app.noca_executions WHERE execution_id = %s",
                (execution_id,),
            ).fetchone()
        return _row_to_execution(row) if row is not None else None

    def update_execution_state(
        self,
        execution_id: UUID,
        *,
        status: NocaExecutionStatus,
        noca_reported_state: str | None = None,
        noca_revision: int | None = None,
        last_event_seq: int | None = None,
        last_event_at: datetime | None = None,
        last_polled_at: datetime | None = None,
        stale_runner_suspected: bool | None = None,
        final_payload: dict[str, Any] | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
        completed_at: datetime | None = None,
    ) -> NocaExecutionRecord:
        effective_completed = completed_at
        if effective_completed is None and status.is_terminal:
            effective_completed = datetime.now(timezone.utc)
        with self._pools.app_connection() as conn:
            try:
                row = conn.execute(
                    """
                    UPDATE orbi_app.noca_executions
                    SET status = %s,
                        noca_reported_state = COALESCE(%s, noca_reported_state),
                        noca_revision = GREATEST(noca_revision, COALESCE(%s, noca_revision)),
                        last_event_seq = GREATEST(last_event_seq, COALESCE(%s, last_event_seq)),
                        last_event_at = COALESCE(%s, last_event_at),
                        last_polled_at = COALESCE(%s, last_polled_at),
                        stale_runner_suspected = COALESCE(%s, stale_runner_suspected),
                        final_payload = COALESCE(%s, final_payload),
                        error_code = COALESCE(%s, error_code),
                        error_message = COALESCE(%s, error_message),
                        completed_at = COALESCE(%s, completed_at),
                        version = version + 1,
                        updated_at = now()
                    WHERE execution_id = %s
                    RETURNING *
                    """,
                    (
                        status.value,
                        noca_reported_state,
                        noca_revision,
                        last_event_seq,
                        last_event_at,
                        last_polled_at,
                        stale_runner_suspected,
                        Jsonb(final_payload) if final_payload is not None else None,
                        error_code,
                        error_message,
                        effective_completed,
                        execution_id,
                    ),
                ).fetchone()
                if row is None:
                    conn.rollback()
                    raise NocaNotFoundError(f"Execution {execution_id} not found")
                conn.commit()
            except psycopg.errors.UniqueViolation as exc:
                conn.rollback()
                raise _map_unique_violation(exc) from exc
            except Exception:
                conn.rollback()
                raise
        return _row_to_execution(row)

    def update_kill_switch_state(
        self,
        execution_id: UUID,
        *,
        tier: KillSwitchTier,
        evidence: dict[str, Any],
    ) -> NocaExecutionRecord:
        with self._pools.app_connection() as conn:
            try:
                existing = conn.execute(
                    """
                    SELECT kill_switch_state, kill_switch_evidence
                    FROM orbi_app.noca_executions
                    WHERE execution_id = %s
                    FOR UPDATE
                    """,
                    (execution_id,),
                ).fetchone()
                if existing is None:
                    conn.rollback()
                    raise NocaNotFoundError(f"Execution {execution_id} not found")
                current_tier = KillSwitchTier(existing["kill_switch_state"])
                merged_evidence = {**dict(existing["kill_switch_evidence"] or {}), **evidence}
                validate_kill_switch_transition(current_tier, tier, merged_evidence)
                row = conn.execute(
                    """
                    UPDATE orbi_app.noca_executions
                    SET kill_switch_state = %s,
                        kill_switch_evidence = %s,
                        version = version + 1,
                        updated_at = now()
                    WHERE execution_id = %s
                    RETURNING *
                    """,
                    (tier.value, Jsonb(merged_evidence), execution_id),
                ).fetchone()
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        assert row is not None
        return _row_to_execution(row)

    def upsert_hil_request(
        self,
        *,
        execution_id: UUID,
        tenant_id: UUID,
        request: NocaHilRequest,
        expires_at: datetime | None = None,
    ) -> NocaHilRecord:
        approvals_json = [
            {
                "call_id": c.call_id,
                "tool": c.tool,
                "args": c.args,
                "step_id": c.step_id,
                "profile": c.profile,
                **({"coordinate_scale": c.coordinate_scale} if c.coordinate_scale is not None else {}),
            }
            for c in request.approvals
        ]
        default_orbi_status = (
            OrbiDispatchStatus.SUPERSEDED
            if request.noca_status == NocaRequestStatus.SUPERSEDED
            else OrbiDispatchStatus.CONSUMED_CONFIRMED
            if request.noca_status == NocaRequestStatus.CONSUMED
            else OrbiDispatchStatus.ANSWERED_CONFIRMED
            if request.noca_status == NocaRequestStatus.ANSWERED
            else OrbiDispatchStatus.PENDING
        )
        with self._pools.app_connection() as conn:
            try:
                row = conn.execute(
                    """
                    INSERT INTO orbi_app.noca_hil_requests (
                        hil_record_id,
                        execution_id,
                        tenant_id,
                        noca_request_id,
                        request_kind,
                        question,
                        approvals_payload,
                        noca_status,
                        orbi_dispatch_status,
                        dispatched_response,
                        expires_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (execution_id, noca_request_id)
                    DO UPDATE SET
                        noca_status = EXCLUDED.noca_status,
                        orbi_dispatch_status = CASE
                            WHEN EXCLUDED.noca_status = 'superseded' THEN 'SUPERSEDED'
                            WHEN EXCLUDED.noca_status = 'consumed' THEN 'CONSUMED_CONFIRMED'
                            WHEN orbi_app.noca_hil_requests.orbi_dispatch_status = 'EXPIRED_ESCALATED'
                                AND EXCLUDED.noca_status = 'pending'
                                THEN 'EXPIRED_ESCALATED'
                            ELSE orbi_app.noca_hil_requests.orbi_dispatch_status
                        END,
                        dispatched_response = COALESCE(
                            EXCLUDED.dispatched_response,
                            orbi_app.noca_hil_requests.dispatched_response
                        ),
                        updated_at = now()
                    RETURNING *
                    """,
                    (
                        uuid4(),
                        execution_id,
                        tenant_id,
                        request.request_id,
                        request.request_kind.value,
                        request.question,
                        Jsonb(approvals_json),
                        request.noca_status.value,
                        default_orbi_status.value,
                        Jsonb(request.response) if request.response is not None else None,
                        expires_at,
                    ),
                ).fetchone()
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        assert row is not None
        return _row_to_hil(row)


    def get_hil_request(self, execution_id: UUID, noca_request_id: str) -> NocaHilRecord | None:
        with self._pools.app_connection() as conn:
            row = conn.execute(
                """
                SELECT * FROM orbi_app.noca_hil_requests
                WHERE execution_id = %s AND noca_request_id = %s
                """,
                (execution_id, noca_request_id),
            ).fetchone()
        return _row_to_hil(row) if row is not None else None

    def list_hil_requests(self, execution_id: UUID) -> tuple[NocaHilRecord, ...]:
        with self._pools.app_connection() as conn:
            rows = conn.execute(
                """
                SELECT * FROM orbi_app.noca_hil_requests
                WHERE execution_id = %s
                ORDER BY created_at ASC, noca_request_id ASC
                """,
                (execution_id,),
            ).fetchall()
        return tuple(_row_to_hil(r) for r in rows)

    def update_hil_dispatch_state(
        self,
        execution_id: UUID,
        noca_request_id: str,
        *,
        orbi_dispatch_status: OrbiDispatchStatus,
        noca_status: NocaRequestStatus | None = None,
        dispatched_response: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
        response_recorded_seq: int | None = None,
        response_consumed_seq: int | None = None,
        superseded_seq: int | None = None,
    ) -> NocaHilRecord:
        with self._pools.app_connection() as conn:
            try:
                row = conn.execute(
                    """
                    UPDATE orbi_app.noca_hil_requests
                    SET orbi_dispatch_status = %s,
                        noca_status = COALESCE(%s, noca_status),
                        dispatched_response = COALESCE(%s, dispatched_response),
                        idempotency_key = COALESCE(%s, idempotency_key),
                        response_recorded_seq = COALESCE(%s, response_recorded_seq),
                        response_consumed_seq = COALESCE(%s, response_consumed_seq),
                        superseded_seq = COALESCE(%s, superseded_seq),
                        updated_at = now()
                    WHERE execution_id = %s AND noca_request_id = %s
                    RETURNING *
                    """,
                    (
                        orbi_dispatch_status.value,
                        noca_status.value if noca_status is not None else None,
                        Jsonb(dispatched_response) if dispatched_response is not None else None,
                        idempotency_key,
                        response_recorded_seq,
                        response_consumed_seq,
                        superseded_seq,
                        execution_id,
                        noca_request_id,
                    ),
                ).fetchone()
                if row is None:
                    conn.rollback()
                    raise NocaNotFoundError(
                        f"HIL request {noca_request_id!r} for execution {execution_id} not found"
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        return _row_to_hil(row)

    # ------------------------------------------------------------------
    # Phase 2 Psycopg v3 Atomic Store Contracts (v7.2 §12.0–§12.10)
    # ------------------------------------------------------------------

    @staticmethod
    def _validate_positive_float(value: float, label: str, *, max_value: float | None = None) -> float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{label} must be a finite positive number")
        fval = float(value)
        if not math.isfinite(fval) or fval <= 0.0:
            raise ValueError(f"{label} must be a finite positive number")
        if max_value is not None and fval > max_value:
            raise ValueError(f"{label} must be <= {max_value}")
        return fval

    @staticmethod
    def _emit_grant_rejected_independent(
        *,
        audit_service: AuditRecorderPort | None,
        grant: NocaAuthorizationGrant,
        correlation_id: UUID,
        reason_code: str,
    ) -> None:
        """Record a rollback-surviving denial audit on an independent connection (v7.2 §12.0 #4)."""
        if audit_service is None:
            return
        try:
            audit_service.record_event(
                correlation_id=correlation_id,
                event_type="noca.authz.grant_rejected",
                actor=f"user:{grant.user_id}",
                outcome=AuditOutcome.DENIED,
                tenant_id=grant.tenant_id,
                details={
                    **grant.to_audit_metadata(),
                    "reason_code": reason_code,
                },
                conn=None,
            )
        except Exception:
            logger.exception("noca.store.grant_rejected_audit_failed")

    @staticmethod
    def _insert_consumed_grant_in_tx(
        conn: Any,
        grant: NocaAuthorizationGrant,
    ) -> None:
        conn.execute(
            SQL_INSERT_CONSUMED_GRANT,
            {
                "grant_id": grant.grant_id,
                "tenant_id": grant.tenant_id,
                "user_id": grant.user_id,
                "action": grant.action.value,
                "resource_id": grant.resource_id,
                "request_fingerprint": grant.request_fingerprint,
                "idempotency_key": grant.idempotency_key,
                "key_id": grant.key_id,
                "issued_at": grant.issued_at,
                "expires_at": grant.expires_at,
            },
        )

    @staticmethod
    def _observation_insert_params(
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        stop_operation_id: UUID | None,
        worker_id: str,
        lease_token: UUID,
        expected_version: int,
    ) -> dict[str, Any]:
        return {
            "observation_id": observation.observation_id,
            "execution_id": execution_id,
            "tenant_id": tenant_id,
            "sandbox_id": sandbox_id,
            "sandbox_name": observation.sandbox_name,
            "noca_task_id": observation.noca_task_id,
            "observation_kind": observation.observation_kind.value,
            "reported_state": (
                observation.reported_state.value if observation.reported_state is not None else None
            ),
            "noca_revision": observation.noca_revision,
            "status_exit_code": observation.status_exit_code,
            "status_error_code": observation.status_error_code,
            "status_response_sha256": observation.status_response_sha256,
            "list_corroborated": observation.list_corroborated,
            "list_complete": observation.list_complete,
            "list_task_count": observation.list_task_count,
            "list_response_sha256": observation.list_response_sha256,
            "stop_operation_id": stop_operation_id,
            "worker_id": worker_id,
            "lease_token": lease_token,
            "expected_version": expected_version,
            "transport_source": observation.transport_source.value,
            "captured_at": observation.captured_at,
            "expires_at": observation.expires_at,
            "evidence_payload": Jsonb(dict(observation.evidence_payload)),
        }

    def startup_drain_gate(self) -> int:
        """Return count of active or STOPPING executions across all tenants (§12.2)."""
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(SQL_STARTUP_DRAIN_GATE).fetchone()
        assert row is not None
        return int(row["active_or_stopping_count"])

    def count_executions_by_status(self) -> dict[str, int]:
        """Return aggregate execution counts grouped by status for dynamic readiness (§13)."""
        with self._pools.app_connection() as conn:
            with conn.transaction():
                rows = conn.execute(
                    """
                    SELECT status, COUNT(*)::bigint AS cnt
                    FROM orbi_app.noca_executions
                    GROUP BY status
                    """
                ).fetchall()
        return {str(r["status"]): int(r["cnt"]) for r in rows}

    def get_execution_by_idempotency_key(
        self,
        *,
        tenant_id: UUID,
        idempotency_key: str,
    ) -> NocaExecutionRecord | None:
        """Plane 1 grant-free lookup by ``(tenant_id, idempotency_key)`` (v7.2 §8.2)."""
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    """
                    SELECT *
                    FROM orbi_app.noca_executions
                    WHERE tenant_id = %(tenant_id)s
                      AND idempotency_key = %(idempotency_key)s
                    """,
                    {"tenant_id": tenant_id, "idempotency_key": idempotency_key},
                ).fetchone()
        return _row_to_execution(row) if row is not None else None

    def list_executions(
        self,
        *,
        tenant_id: UUID,
        status: NocaExecutionStatus | None = None,
        limit: int = 100,
    ) -> tuple[NocaExecutionRecord, ...]:
        """Plane 1 read-only listing scoped strictly to ``tenant_id``."""
        bounded_limit = max(1, min(int(limit), 500))
        with self._pools.app_connection() as conn:
            with conn.transaction():
                if status is not None:
                    rows = conn.execute(
                        """
                        SELECT *
                        FROM orbi_app.noca_executions
                        WHERE tenant_id = %(tenant_id)s
                          AND status = %(status)s
                        ORDER BY created_at DESC, execution_id DESC
                        LIMIT %(limit)s
                        """,
                        {
                            "tenant_id": tenant_id,
                            "status": status.value,
                            "limit": bounded_limit,
                        },
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT *
                        FROM orbi_app.noca_executions
                        WHERE tenant_id = %(tenant_id)s
                        ORDER BY created_at DESC, execution_id DESC
                        LIMIT %(limit)s
                        """,
                        {"tenant_id": tenant_id, "limit": bounded_limit},
                    ).fetchall()
        return tuple(_row_to_execution(r) for r in rows)

    def create_execution_with_grant(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        sandbox_id: UUID,
        desktop_target_id: UUID,
        noca_task_id: str,
        grant: NocaAuthorizationGrant,
        initial_status: NocaExecutionStatus = NocaExecutionStatus.QUEUED,
        queued_query: str | None = None,
        idempotency_key: str | None = None,
        request_fingerprint: str | None = None,
        orbi_task_id: UUID | None = None,
        execution_id: UUID | None = None,
        audit_service: AuditRecorderPort | None = None,
        correlation_id: UUID | None = None,
    ) -> tuple[NocaExecutionRecord, bool]:
        """Atomically consume a single-use grant and create (or replay) an execution row.

        Uses ``pg_advisory_xact_lock`` when ``idempotency_key`` is provided so concurrent
        identical retries resolve deterministically without losing the idempotency invariant.
        """
        if grant.action != NocaGrantAction.EXECUTION_REQUEST:
            raise NocaGrantValidationError(
                f"Expected grant action {NocaGrantAction.EXECUTION_REQUEST.value}, got {grant.action.value}",
                code="grant_action_mismatch",
            )
        if grant.tenant_id != tenant_id:
            raise NocaGrantValidationError("Grant tenant_id mismatch", code="grant_scope_mismatch")
        if bool(idempotency_key) != bool(request_fingerprint):
            raise ValueError("idempotency_key and request_fingerprint must both be set or both None")
        if idempotency_key is not None and not idempotency_key.strip():
            raise ValueError("idempotency_key must not be blank")
        if request_fingerprint is not None and not request_fingerprint.strip():
            raise ValueError("request_fingerprint must not be blank")

        corr = correlation_id or uuid4()
        eid = execution_id or uuid4()
        try:
            with self._pools.app_connection() as conn:
                with conn.transaction():
                    if idempotency_key is not None:
                        lock_key = f"noca:idemp:{tenant_id}:{idempotency_key}"
                        conn.execute(
                            "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(%(lock_key)s, 0))",
                            {"lock_key": lock_key},
                        )
                        existing = conn.execute(
                            """
                            SELECT *
                            FROM orbi_app.noca_executions
                            WHERE tenant_id = %(tenant_id)s
                              AND idempotency_key = %(idempotency_key)s
                            FOR UPDATE
                            """,
                            {"tenant_id": tenant_id, "idempotency_key": idempotency_key},
                        ).fetchone()
                        if existing is not None:
                            if existing["request_fingerprint"] != request_fingerprint:
                                raise NocaIdempotencyConflictError(
                                    "Idempotency key reused with a different request fingerprint"
                                )
                            self._insert_consumed_grant_in_tx(conn, grant)
                            if audit_service is not None:
                                audit_service.record_event(
                                    correlation_id=corr,
                                    event_type="noca.authz.grant_consumed",
                                    actor=f"user:{grant.user_id}",
                                    outcome=AuditOutcome.SUCCESS,
                                    tenant_id=tenant_id,
                                    details={
                                        **grant.to_audit_metadata(),
                                        "execution_id": str(existing["execution_id"]),
                                        "idempotent_replay": True,
                                    },
                                    conn=conn,
                                )
                            return _row_to_execution(existing), False

                    self._insert_consumed_grant_in_tx(conn, grant)
                    row = conn.execute(
                        """
                        INSERT INTO orbi_app.noca_executions (
                            execution_id,
                            tenant_id,
                            owner_user_id,
                            orbi_task_id,
                            sandbox_id,
                            desktop_target_id,
                            noca_task_id,
                            authorization_ref,
                            status,
                            idempotency_key,
                            request_fingerprint,
                            queued_query,
                            launch_provenance,
                            launch_attempted_at,
                            is_legacy_0022_backfill
                        )
                        VALUES (
                            %(execution_id)s,
                            %(tenant_id)s,
                            %(owner_user_id)s,
                            %(orbi_task_id)s,
                            %(sandbox_id)s,
                            %(desktop_target_id)s,
                            %(noca_task_id)s,
                            %(authorization_ref)s,
                            %(status)s,
                            %(idempotency_key)s,
                            %(request_fingerprint)s,
                            %(queued_query)s,
                            'CLAIMED_NOT_LAUNCHED',
                            NULL,
                            FALSE
                        )
                        RETURNING *
                        """,
                        {
                            "execution_id": eid,
                            "tenant_id": tenant_id,
                            "owner_user_id": owner_user_id,
                            "orbi_task_id": orbi_task_id,
                            "sandbox_id": sandbox_id,
                            "desktop_target_id": desktop_target_id,
                            "noca_task_id": noca_task_id,
                            "authorization_ref": f"grant:{grant.grant_id}",
                            "status": initial_status.value,
                            "idempotency_key": idempotency_key,
                            "request_fingerprint": request_fingerprint,
                            "queued_query": queued_query,
                        },
                    ).fetchone()
                    assert row is not None
                    if audit_service is not None:
                        audit_service.record_event(
                            correlation_id=corr,
                            event_type="noca.authz.grant_consumed",
                            actor=f"user:{grant.user_id}",
                            outcome=AuditOutcome.SUCCESS,
                            tenant_id=tenant_id,
                            details={
                                **grant.to_audit_metadata(),
                                "execution_id": str(row["execution_id"]),
                                "idempotent_replay": False,
                            },
                            conn=conn,
                        )
                    return _row_to_execution(row), True
        except psycopg.errors.UniqueViolation as exc:
            mapped = _map_unique_violation(exc)
            if isinstance(mapped, NocaGrantValidationError):
                self._emit_grant_rejected_independent(
                    audit_service=audit_service,
                    grant=grant,
                    correlation_id=corr,
                    reason_code=mapped.code,
                )
            raise mapped from exc

    def claim_next_stopping_for_recovery(
        self,
        *,
        worker_id: str,
        lease_token: UUID,
        lease_ttl_seconds: float,
    ) -> NocaExecutionRecord | None:
        """Claim the next eligible ``STOPPING`` execution for Plane 2 recovery (§12.1a)."""
        ttl = self._validate_positive_float(lease_ttl_seconds, "lease_ttl_seconds")
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    SQL_CLAIM_NEXT_STOPPING_FOR_RECOVERY,
                    {
                        "worker_id": worker_id,
                        "lease_token": lease_token,
                        "lease_ttl_seconds": ttl,
                    },
                ).fetchone()
        return _row_to_execution(row) if row is not None else None

    def claim_next_for_reconciliation(
        self,
        *,
        worker_id: str,
        lease_token: UUID,
        lease_ttl_seconds: float,
    ) -> NocaExecutionRecord | None:
        """Claim the next eligible non-``STOPPING`` active execution for reconciliation (§12.1b)."""
        ttl = self._validate_positive_float(lease_ttl_seconds, "lease_ttl_seconds")
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    SQL_CLAIM_NEXT_FOR_RECONCILIATION,
                    {
                        "worker_id": worker_id,
                        "lease_token": lease_token,
                        "lease_ttl_seconds": ttl,
                    },
                ).fetchone()
        return _row_to_execution(row) if row is not None else None

    def renew_reconciliation_lease(
        self,
        *,
        execution_id: UUID,
        worker_id: str,
        lease_token: UUID,
        lease_ttl_seconds: float,
    ) -> tuple[datetime, int] | None:
        """Extend an active worker's lease WITHOUT incrementing ``version`` (F-01, §12.3).

        Returns ``(new_lease_expires_at, version)`` on success, or ``None`` if the lease
        was lost, expired, or superseded.
        """
        ttl = self._validate_positive_float(lease_ttl_seconds, "lease_ttl_seconds")
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    SQL_RENEW_RECONCILIATION_LEASE,
                    {
                        "execution_id": execution_id,
                        "worker_id": worker_id,
                        "lease_token": lease_token,
                        "lease_ttl_seconds": ttl,
                    },
                ).fetchone()
        if row is None:
            return None
        return (row["lease_expires_at"], int(row["version"]))

    def mark_launch_attempted(
        self,
        *,
        execution_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
    ) -> NocaExecutionRecord:
        """Sole path transitioning ``CLAIMED_NOT_LAUNCHED -> LAUNCH_ATTEMPTED`` (F-01, §12.4)."""
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    SQL_MARK_LAUNCH_ATTEMPTED,
                    {
                        "execution_id": execution_id,
                        "expected_version": expected_version,
                        "worker_id": worker_id,
                        "lease_token": lease_token,
                    },
                ).fetchone()
                if row is None:
                    raise NocaStaleLeaseError(
                        f"mark_launch_attempted fenced out for execution {execution_id} "
                        f"(expected_version={expected_version})"
                    )
        return _row_to_execution(row)

    def update_execution_state_fenced(
        self,
        *,
        execution_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        worker_mode: WorkerMode,
        new_status: NocaExecutionStatus,
        stamp_grace_anchor: bool = False,
        last_event_seq: int | None = None,
        has_new_events: bool = False,
        mark_polled: bool = False,
        stale_runner_suspected: bool | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
        lookup_failure_count: int | None = None,
        update_next_reconcile: bool = False,
        backoff_seconds: float | None = None,
    ) -> NocaExecutionRecord:
        """Mode-segregated non-observational state update (§12.5, F-01, F-03).

        Never modifies ``launch_provenance`` or ``noca_reported_state``.
        """
        if backoff_seconds is not None:
            self._validate_positive_float(backoff_seconds, "backoff_seconds")
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    SQL_UPDATE_EXECUTION_STATE_FENCED,
                    {
                        "execution_id": execution_id,
                        "expected_version": expected_version,
                        "worker_id": worker_id,
                        "lease_token": lease_token,
                        "worker_mode": worker_mode.value,
                        "new_status": new_status.value,
                        "stamp_grace_anchor": stamp_grace_anchor,
                        "last_event_seq": last_event_seq,
                        "has_new_events": has_new_events,
                        "mark_polled": mark_polled,
                        "stale_runner_suspected": stale_runner_suspected,
                        "error_code": error_code,
                        "error_message": error_message,
                        "lookup_failure_count": lookup_failure_count,
                        "update_next_reconcile": update_next_reconcile,
                        "backoff_seconds": backoff_seconds,
                    },
                ).fetchone()
                if row is None:
                    raise NocaStaleLeaseError(
                        f"update_execution_state_fenced rejected for execution {execution_id} "
                        f"(mode={worker_mode.value}, new_status={new_status.value}, "
                        f"expected_version={expected_version})"
                    )
        return _row_to_execution(row)

    def release_reconciliation_lease(
        self,
        *,
        execution_id: UUID,
        worker_id: str,
        lease_token: UUID,
    ) -> bool:
        """Release a worker lease iff still owned by ``(worker_id, lease_token)`` (§12.6)."""
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    SQL_RELEASE_RECONCILIATION_LEASE,
                    {
                        "execution_id": execution_id,
                        "worker_id": worker_id,
                        "lease_token": lease_token,
                    },
                ).fetchone()
        return row is not None

    def claim_next_queued_for_dispatch(
        self,
        *,
        worker_id: str,
        lease_token: UUID,
        lease_ttl_seconds: float,
        max_attempts: int = 5,
    ) -> NocaExecutionRecord | None:
        """FIFO queued-execution promotion with per-attempt transaction isolation (§12.7).

        On concurrent ``UniqueViolation`` against a busy sandbox or desktop target, rolls
        back ONLY that candidate attempt and retries up to ``max_attempts`` so free targets
        continue making progress.
        """
        ttl = self._validate_positive_float(lease_ttl_seconds, "lease_ttl_seconds")
        attempts = max(1, int(max_attempts))
        with self._pools.app_connection() as conn:
            for _ in range(attempts):
                try:
                    with conn.transaction():
                        row = conn.execute(
                            SQL_CLAIM_NEXT_QUEUED_FOR_DISPATCH,
                            {
                                "worker_id": worker_id,
                                "lease_token": lease_token,
                                "lease_ttl_seconds": ttl,
                            },
                        ).fetchone()
                    if row is None:
                        return None
                    return _row_to_execution(row)
                except psycopg.errors.UniqueViolation as exc:
                    mapped = _map_unique_violation(exc)
                    if isinstance(mapped, (NocaSandboxBusyError, NocaDesktopTargetBusyError)):
                        continue
                    raise mapped from exc
        return None

    def request_stop_atomic(
        self,
        *,
        execution_id: UUID,
        tenant_id: UUID,
        grant: NocaAuthorizationGrant,
        stop_worker_id: str,
        stop_lease_token: UUID,
        lease_ttl_seconds: float,
        audit_service: AuditRecorderPort | None = None,
        correlation_id: UUID | None = None,
    ) -> tuple[NocaExecutionRecord, str]:
        """Durable ``TX-STOP-1`` atomic stop request with single-use grant consumption (§12.8)."""
        if grant.action != NocaGrantAction.EXECUTION_STOP:
            raise NocaGrantValidationError(
                f"Expected grant action {NocaGrantAction.EXECUTION_STOP.value}, got {grant.action.value}",
                code="grant_action_mismatch",
            )
        if grant.tenant_id != tenant_id or grant.resource_id != execution_id:
            raise NocaGrantValidationError(
                "Stop grant scope does not match target execution",
                code="grant_scope_mismatch",
            )
        ttl = self._validate_positive_float(lease_ttl_seconds, "lease_ttl_seconds")
        corr = correlation_id or uuid4()

        try:
            with self._pools.app_connection() as conn:
                with conn.transaction():
                    locked = conn.execute(
                        """
                        SELECT *
                        FROM orbi_app.noca_executions
                        WHERE execution_id = %(execution_id)s
                          AND tenant_id = %(tenant_id)s
                        FOR UPDATE
                        """,
                        {"execution_id": execution_id, "tenant_id": tenant_id},
                    ).fetchone()
                    if locked is None:
                        raise NocaNotFoundError(f"Execution {execution_id} not found for tenant")

                    self._insert_consumed_grant_in_tx(conn, grant)

                    current_status = NocaExecutionStatus(locked["status"])
                    if current_status == NocaExecutionStatus.QUEUED:
                        disposition = "NOT_LAUNCHED_CANCELLED_IN_QUEUE"
                        updated = conn.execute(
                            """
                            UPDATE orbi_app.noca_executions
                            SET status = 'STOPPED',
                                kill_switch_state = 'NONE',
                                kill_switch_evidence = kill_switch_evidence || jsonb_build_object(
                                    'stop_disposition', 'NOT_LAUNCHED_CANCELLED_IN_QUEUE',
                                    'noca_stop_confirmed', false,
                                    'cancelled_in_queue_at', pg_catalog.clock_timestamp()
                                ),
                                queued_query = NULL,
                                completed_at = COALESCE(completed_at, pg_catalog.clock_timestamp()),
                                claimed_by_worker_id = NULL,
                                lease_token = NULL,
                                lease_expires_at = NULL,
                                next_reconcile_after = NULL,
                                version = version + 1,
                                updated_at = pg_catalog.clock_timestamp()
                            WHERE execution_id = %(execution_id)s
                              AND tenant_id = %(tenant_id)s
                            RETURNING *
                            """,
                            {"execution_id": execution_id, "tenant_id": tenant_id},
                        ).fetchone()
                        assert updated is not None
                        result_row = updated
                    elif current_status.is_terminal:
                        if current_status == NocaExecutionStatus.COMPLETED:
                            disposition = "ALREADY_COMPLETED_NO_STOP_PERFORMED"
                        elif current_status == NocaExecutionStatus.FAILED:
                            disposition = "ALREADY_FAILED_NO_STOP_PERFORMED"
                        else:
                            disposition = "ALREADY_STOPPED"
                        # Idempotent terminal stop: zero status mutation
                        result_row = locked
                    else:
                        disposition = "STOP_REQUESTED"
                        updated = conn.execute(
                            """
                            UPDATE orbi_app.noca_executions
                            SET status = 'STOPPING',
                                kill_switch_state = CASE
                                    WHEN kill_switch_state = 'NONE' THEN 'STOP_REQUESTED'
                                    ELSE kill_switch_state
                                END,
                                active_stop_operation_id = COALESCE(active_stop_operation_id, gen_random_uuid()),
                                claimed_by_worker_id = %(stop_worker_id)s,
                                lease_token = %(stop_lease_token)s,
                                lease_expires_at = pg_catalog.clock_timestamp()
                                    + (%(lease_ttl_seconds)s::double precision * interval '1 second'),
                                next_reconcile_after = NULL,
                                version = version + 1,
                                updated_at = pg_catalog.clock_timestamp()
                            WHERE execution_id = %(execution_id)s
                              AND tenant_id = %(tenant_id)s
                            RETURNING *
                            """,
                            {
                                "execution_id": execution_id,
                                "tenant_id": tenant_id,
                                "stop_worker_id": stop_worker_id,
                                "stop_lease_token": stop_lease_token,
                                "lease_ttl_seconds": ttl,
                            },
                        ).fetchone()
                        assert updated is not None
                        result_row = updated

                    if audit_service is not None:
                        audit_service.record_event(
                            correlation_id=corr,
                            event_type="noca.authz.grant_consumed",
                            actor=f"user:{grant.user_id}",
                            outcome=AuditOutcome.SUCCESS,
                            tenant_id=tenant_id,
                            details={
                                **grant.to_audit_metadata(),
                                "execution_id": str(execution_id),
                                "stop_disposition": disposition,
                            },
                            conn=conn,
                        )
                    return _row_to_execution(result_row), disposition
        except psycopg.errors.UniqueViolation as exc:
            mapped = _map_unique_violation(exc)
            if isinstance(mapped, NocaGrantValidationError):
                self._emit_grant_rejected_independent(
                    audit_service=audit_service,
                    grant=grant,
                    correlation_id=corr,
                    reason_code=mapped.code,
                )
            raise mapped from exc

    def _run_evidence_backed_tx(
        self,
        *,
        sql_statement_2: str,
        tx_name: str,
        observation: VerifiedNocaObservation,
        expected_kind: ObservationKind,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        stop_operation_id: UUID | None,
        required_transport_source: TransportSource,
        max_obs_age_seconds: float,
        extra_params: dict[str, Any] | None = None,
    ) -> NocaExecutionRecord:
        """Execute Statement 1 (INSERT observation) + Statement 2 (consume + UPDATE) in ONE atomic TX (§12.9)."""
        if observation.observation_kind != expected_kind:
            raise NocaEvidenceValidationError(
                f"{tx_name} requires observation_kind={expected_kind.value}, "
                f"got {observation.observation_kind.value}"
            )
        max_age = self._validate_positive_float(
            max_obs_age_seconds,
            "max_obs_age_seconds",
            max_value=_MAX_OBSERVATION_AGE_SECONDS,
        )
        obs_params = self._observation_insert_params(
            observation=observation,
            execution_id=execution_id,
            tenant_id=tenant_id,
            sandbox_id=sandbox_id,
            stop_operation_id=stop_operation_id,
            worker_id=worker_id,
            lease_token=lease_token,
            expected_version=expected_version,
        )
        stmt2_params: dict[str, Any] = {
            "observation_id": observation.observation_id,
            "execution_id": execution_id,
            "expected_version": expected_version,
            "worker_id": worker_id,
            "lease_token": lease_token,
            "required_transport_source": required_transport_source.value,
            "max_obs_age_seconds": max_age,
        }
        if extra_params:
            stmt2_params.update(extra_params)

        with self._pools.app_connection() as conn:
            with conn.transaction():
                conn.execute(SQL_INSERT_OBSERVATION, obs_params)
                row = conn.execute(sql_statement_2, stmt2_params).fetchone()
                if row is None:
                    # Exiting with conn.transaction() via exception rolls back Statement 1 + Statement 2
                    raise NocaStaleLeaseError(
                        f"{tx_name} affected 0 rows for execution {execution_id} "
                        f"(stale lease, version mismatch, F-03 guard, or observation consumption rejected)"
                    )
        return _row_to_execution(row)

    def complete_stop_positive_confirmed(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        stop_operation_id: UUID,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord:
        """Execute §12.9a ``TX-STOP-2-POSITIVE-STOP``."""
        return self._run_evidence_backed_tx(
            sql_statement_2=SQL_TX_STOP_2_POSITIVE_STOP,
            tx_name="TX-STOP-2-POSITIVE-STOP",
            observation=observation,
            expected_kind=ObservationKind.TASK_STATUS,
            execution_id=execution_id,
            tenant_id=tenant_id,
            sandbox_id=sandbox_id,
            expected_version=expected_version,
            worker_id=worker_id,
            lease_token=lease_token,
            stop_operation_id=stop_operation_id,
            required_transport_source=required_transport_source,
            max_obs_age_seconds=max_obs_age_seconds,
        )

    def complete_stop_never_launched(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        stop_operation_id: UUID,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord:
        """Execute §12.9b ``TX-STOP-2-NEVER-LAUNCHED`` (``DEFENSIVE_ABSENCE`` ONLY)."""
        return self._run_evidence_backed_tx(
            sql_statement_2=SQL_TX_STOP_2_NEVER_LAUNCHED,
            tx_name="TX-STOP-2-NEVER-LAUNCHED",
            observation=observation,
            expected_kind=ObservationKind.DEFENSIVE_ABSENCE,
            execution_id=execution_id,
            tenant_id=tenant_id,
            sandbox_id=sandbox_id,
            expected_version=expected_version,
            worker_id=worker_id,
            lease_token=lease_token,
            stop_operation_id=stop_operation_id,
            required_transport_source=required_transport_source,
            max_obs_age_seconds=max_obs_age_seconds,
        )

    def complete_stop_absent_after_grace(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        stop_operation_id: UUID,
        grace_seconds: float,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord:
        """Execute §12.9c ``TX-STOP-2-ABSENT-AFTER-GRACE`` (``CORROBORATED_ABSENCE`` ONLY)."""
        grace = self._validate_positive_float(grace_seconds, "grace_seconds")
        return self._run_evidence_backed_tx(
            sql_statement_2=SQL_TX_STOP_2_ABSENT_AFTER_GRACE,
            tx_name="TX-STOP-2-ABSENT-AFTER-GRACE",
            observation=observation,
            expected_kind=ObservationKind.CORROBORATED_ABSENCE,
            execution_id=execution_id,
            tenant_id=tenant_id,
            sandbox_id=sandbox_id,
            expected_version=expected_version,
            worker_id=worker_id,
            lease_token=lease_token,
            stop_operation_id=stop_operation_id,
            required_transport_source=required_transport_source,
            max_obs_age_seconds=max_obs_age_seconds,
            extra_params={"grace_seconds": grace},
        )

    def complete_stop_terminal_observed(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        stop_operation_id: UUID,
        expected_terminal_status: NocaExecutionStatus,
        final_payload: dict[str, Any] | None = None,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord:
        """Execute §12.9d ``TX-STOP-2-TERMINAL-OBSERVED`` (exact 1-to-1 ``COMPLETED``/``FAILED``)."""
        if expected_terminal_status not in (
            NocaExecutionStatus.COMPLETED,
            NocaExecutionStatus.FAILED,
        ):
            raise ValueError(
                "TX-STOP-2-TERMINAL-OBSERVED requires expected_terminal_status in (COMPLETED, FAILED)"
            )
        return self._run_evidence_backed_tx(
            sql_statement_2=SQL_TX_STOP_2_TERMINAL_OBSERVED,
            tx_name="TX-STOP-2-TERMINAL-OBSERVED",
            observation=observation,
            expected_kind=ObservationKind.TASK_STATUS,
            execution_id=execution_id,
            tenant_id=tenant_id,
            sandbox_id=sandbox_id,
            expected_version=expected_version,
            worker_id=worker_id,
            lease_token=lease_token,
            stop_operation_id=stop_operation_id,
            required_transport_source=required_transport_source,
            max_obs_age_seconds=max_obs_age_seconds,
            extra_params={
                "expected_terminal_status": expected_terminal_status.value,
                "final_payload": Jsonb(final_payload) if final_payload is not None else None,
            },
        )

    def complete_reconcile_terminal_observed(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        expected_terminal_status: NocaExecutionStatus,
        final_payload: dict[str, Any] | None = None,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord:
        """Execute §12.9e ``TX-RECONCILE-TERMINAL-OBSERVED`` (ordinary worker terminal)."""
        if expected_terminal_status not in (
            NocaExecutionStatus.STOPPED,
            NocaExecutionStatus.COMPLETED,
            NocaExecutionStatus.FAILED,
        ):
            raise ValueError(
                "TX-RECONCILE-TERMINAL-OBSERVED requires expected_terminal_status in (STOPPED, COMPLETED, FAILED)"
            )
        return self._run_evidence_backed_tx(
            sql_statement_2=SQL_TX_RECONCILE_TERMINAL_OBSERVED,
            tx_name="TX-RECONCILE-TERMINAL-OBSERVED",
            observation=observation,
            expected_kind=ObservationKind.TASK_STATUS,
            execution_id=execution_id,
            tenant_id=tenant_id,
            sandbox_id=sandbox_id,
            expected_version=expected_version,
            worker_id=worker_id,
            lease_token=lease_token,
            stop_operation_id=None,
            required_transport_source=required_transport_source,
            max_obs_age_seconds=max_obs_age_seconds,
            extra_params={
                "expected_terminal_status": expected_terminal_status.value,
                "final_payload": Jsonb(final_payload) if final_payload is not None else None,
            },
        )

    def complete_reconcile_absent_never_launched(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord:
        """Execute §12.9f-i ``TX-RECONCILE-ABSENT-FAILED`` Branch (i) (``DEFENSIVE_ABSENCE`` ONLY)."""
        return self._run_evidence_backed_tx(
            sql_statement_2=SQL_TX_RECONCILE_ABSENT_FAILED_NEVER_LAUNCHED,
            tx_name="TX-RECONCILE-ABSENT-FAILED-i",
            observation=observation,
            expected_kind=ObservationKind.DEFENSIVE_ABSENCE,
            execution_id=execution_id,
            tenant_id=tenant_id,
            sandbox_id=sandbox_id,
            expected_version=expected_version,
            worker_id=worker_id,
            lease_token=lease_token,
            stop_operation_id=None,
            required_transport_source=required_transport_source,
            max_obs_age_seconds=max_obs_age_seconds,
        )

    def complete_reconcile_absent_after_grace(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        grace_seconds: float,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord:
        """Execute §12.9f-ii ``TX-RECONCILE-ABSENT-FAILED`` Branch (ii) (``CORROBORATED_ABSENCE`` ONLY)."""
        grace = self._validate_positive_float(grace_seconds, "grace_seconds")
        return self._run_evidence_backed_tx(
            sql_statement_2=SQL_TX_RECONCILE_ABSENT_FAILED_AFTER_GRACE,
            tx_name="TX-RECONCILE-ABSENT-FAILED-ii",
            observation=observation,
            expected_kind=ObservationKind.CORROBORATED_ABSENCE,
            execution_id=execution_id,
            tenant_id=tenant_id,
            sandbox_id=sandbox_id,
            expected_version=expected_version,
            worker_id=worker_id,
            lease_token=lease_token,
            stop_operation_id=None,
            required_transport_source=required_transport_source,
            max_obs_age_seconds=max_obs_age_seconds,
            extra_params={"grace_seconds": grace},
        )

    def observe_active_state_atomic(
        self,
        *,
        observation: VerifiedNocaObservation,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        expected_version: int,
        worker_id: str,
        lease_token: UUID,
        stop_operation_id: UUID | None = None,
        stale_runner_suspected: bool = False,
        update_next_reconcile: bool = False,
        backoff_seconds: float | None = None,
        required_transport_source: TransportSource = TransportSource.SUBPROCESS_NOCA_CLI,
        max_obs_age_seconds: float = 60.0,
    ) -> NocaExecutionRecord:
        """Execute §12.9g ``TX-OBSERVE-ACTIVE-STATE`` (sole non-terminal ``LAUNCH_CONFIRMED`` writer)."""
        if backoff_seconds is not None:
            self._validate_positive_float(backoff_seconds, "backoff_seconds")
        return self._run_evidence_backed_tx(
            sql_statement_2=SQL_TX_OBSERVE_ACTIVE_STATE,
            tx_name="TX-OBSERVE-ACTIVE-STATE",
            observation=observation,
            expected_kind=ObservationKind.TASK_STATUS,
            execution_id=execution_id,
            tenant_id=tenant_id,
            sandbox_id=sandbox_id,
            expected_version=expected_version,
            worker_id=worker_id,
            lease_token=lease_token,
            stop_operation_id=stop_operation_id,
            required_transport_source=required_transport_source,
            max_obs_age_seconds=max_obs_age_seconds,
            extra_params={
                "stale_runner_suspected": stale_runner_suspected,
                "update_next_reconcile": update_next_reconcile,
                "backoff_seconds": backoff_seconds,
            },
        )

    def scrub_queued_query(
        self,
        *,
        execution_id: UUID,
        tenant_id: UUID,
    ) -> bool:
        """Scrub ``queued_query`` iff no unexpired worker lease is active (§12.10)."""
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    SQL_SCRUB_QUEUED_QUERY,
                    {"execution_id": execution_id, "tenant_id": tenant_id},
                ).fetchone()
        return row is not None

    def prune_expired_consumed_grants(self) -> int:
        """Prune expired rows from ``orbi_app.noca_consumed_grants`` past 1-hour retention buffer."""
        with self._pools.app_connection() as conn:
            with conn.transaction():
                cur = conn.execute(SQL_PRUNE_EXPIRED_CONSUMED_GRANTS)
                return int(cur.rowcount or 0)

    def list_active_noca_task_ids_for_sandbox(self, sandbox_id: UUID) -> frozenset[str]:
        """Return all Orbi-tracked active/stopping ``noca_task_id`` values for a sandbox."""
        with self._pools.app_connection() as conn:
            with conn.transaction():
                rows = conn.execute(
                    """
                    SELECT noca_task_id
                    FROM orbi_app.noca_executions
                    WHERE sandbox_id = %(sandbox_id)s
                      AND status IN (
                          'QUEUED', 'STARTING', 'RUNNING', 'AWAITING_FEEDBACK',
                          'PAUSED', 'INTERRUPTED', 'RECOVERY_REQUIRED', 'STOPPING'
                      )
                    """,
                    {"sandbox_id": sandbox_id},
                ).fetchall()
        return frozenset(str(r["noca_task_id"]) for r in rows)

    def force_close_destroyed_atomic(
        self,
        *,
        execution_id: UUID,
        tenant_id: UUID,
        sandbox_id: UUID,
        desktop_target_id: UUID,
        canonical_desktop_id: str,
        grant: NocaAuthorizationGrant,
        approval: BreakGlassApprovalProof,
        evidence: ForceCloseDestroyedEvidence,
        idempotency_key: str,
        request_fingerprint: str,
        reason: str,
        audit_service: AuditRecorderPort | None = None,
        correlation_id: UUID | None = None,
    ) -> tuple[NocaExecutionRecord, bool, bool]:
        """Atomically execute break-glass ``noca.execution.force_close_destroyed`` (ADR-015).

        Returns ``(execution_record, desktop_ownership_released, performed_new_close)``.
        NEVER fabricates ``NOCA_TASK_STOP_CONFIRMED``; sets ``noca_stop_confirmed = false``
        and ``break_glass_force_closed = true``. Releases ``desktop_control_leases`` ONLY when
        currently held by ``MOD19_NOCA`` for this exact ``execution_id``.
        """
        if grant.action != NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED:
            raise NocaGrantValidationError(
                f"Expected grant action {NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED.value}, "
                f"got {grant.action.value}",
                code="grant_action_mismatch",
            )
        if grant.tenant_id != tenant_id or grant.resource_id != execution_id:
            raise NocaGrantValidationError(
                "Break-glass grant scope does not match target execution",
                code="grant_scope_mismatch",
            )
        if not idempotency_key or not idempotency_key.strip():
            raise ValueError("idempotency_key must not be blank")
        if not request_fingerprint or not request_fingerprint.strip():
            raise ValueError("request_fingerprint must not be blank")
        if not reason or not reason.strip():
            raise ValueError("reason must not be blank")

        evidence.validate()
        canon_id = canonicalize_desktop_target_identity(canonical_desktop_id)
        corr = correlation_id or uuid4()
        fc_id = uuid4()

        try:
            with self._pools.app_connection() as conn:
                with conn.transaction():
                    lock_key = f"noca:force_close:{tenant_id}:{idempotency_key.strip()}"
                    conn.execute(
                        "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(%(k)s, 0))",
                        {"k": lock_key},
                    )
                    # Check existing idempotent break-glass operation FIRST
                    # (serialized by pg_advisory_xact_lock above; no FOR UPDATE needed on append-only table)
                    existing_fc = conn.execute(
                        """
                        SELECT *
                        FROM orbi_app.noca_force_close_ops
                        WHERE tenant_id = %(tenant_id)s
                          AND idempotency_key = %(idempotency_key)s
                        """,
                        {"tenant_id": tenant_id, "idempotency_key": idempotency_key.strip()},
                    ).fetchone()
                    if existing_fc is not None:
                        if (
                            existing_fc["request_fingerprint"] != request_fingerprint
                            or existing_fc["execution_id"] != execution_id
                        ):
                            raise NocaIdempotencyConflictError(
                                "Break-glass idempotency_key reused with different fingerprint or execution"
                            )
                        # Single-use grant replay still fails closed via PK constraint on noca_consumed_grants
                        self._insert_consumed_grant_in_tx(conn, grant)
                        exec_row = conn.execute(
                            "SELECT * FROM orbi_app.noca_executions WHERE execution_id = %(eid)s",
                            {"eid": execution_id},
                        ).fetchone()
                        assert exec_row is not None
                        if audit_service is not None:
                            audit_service.record_event(
                                correlation_id=corr,
                                event_type="noca.break_glass.force_close_idempotent_replay",
                                actor=f"user:{grant.user_id}",
                                outcome=AuditOutcome.SUCCESS,
                                tenant_id=tenant_id,
                                details={
                                    "execution_id": str(execution_id),
                                    "force_close_id": str(existing_fc["force_close_id"]),
                                    "idempotency_key": idempotency_key.strip(),
                                    "grant": grant.to_audit_metadata(),
                                },
                                conn=conn,
                            )
                        return (
                            _row_to_execution(exec_row),
                            bool(existing_fc["desktop_ownership_released"]),
                            False,
                        )

                    # Lock target execution + verify exact sandbox & canonical desktop target identity
                    locked = conn.execute(
                        """
                        SELECT e.*, dt.canonical_desktop_id AS target_canonical_desktop_id
                        FROM orbi_app.noca_executions AS e
                        JOIN orbi_app.noca_desktop_targets AS dt
                          ON dt.desktop_target_id = e.desktop_target_id
                        WHERE e.execution_id = %(execution_id)s
                          AND e.tenant_id = %(tenant_id)s
                        FOR UPDATE OF e
                        """,
                        {"execution_id": execution_id, "tenant_id": tenant_id},
                    ).fetchone()
                    if locked is None:
                        raise NocaNotFoundError(f"Execution {execution_id} not found for tenant")
                    if locked["sandbox_id"] != sandbox_id or locked["desktop_target_id"] != desktop_target_id:
                        raise NocaBreakGlassError(
                            "Break-glass identity mismatch: sandbox_id or desktop_target_id does not match execution",
                            code="identity_mismatch",
                        )
                    target_canon = canonicalize_desktop_target_identity(str(locked["target_canonical_desktop_id"]))
                    if target_canon != canon_id:
                        raise NocaBreakGlassError(
                            f"Break-glass canonical desktop mismatch ({canon_id!r} != {target_canon!r})",
                            code="canonical_desktop_mismatch",
                        )

                    cur_status = NocaExecutionStatus(locked["status"])
                    if cur_status.is_terminal:
                        raise NocaBreakGlassError(
                            f"Execution {execution_id} is already terminal ({cur_status.value})",
                            code="execution_already_terminal",
                        )
                    allowed_force_close_states = (
                        NocaExecutionStatus.RECOVERY_REQUIRED,
                        NocaExecutionStatus.INTERRUPTED,
                        NocaExecutionStatus.STOPPING,
                    )
                    if cur_status not in allowed_force_close_states:
                        raise NocaBreakGlassError(
                            f"Execution {execution_id} in state {cur_status.value} is not eligible for "
                            "break-glass force-close (allowed states: RECOVERY_REQUIRED, INTERRUPTED, STOPPING)",
                            code="execution_not_in_recovery_state",
                        )

                    # Consume single-use grant atomically
                    self._insert_consumed_grant_in_tx(conn, grant)

                    # Transition execution to FAILED without fabricating NOCA terminal confirmation
                    updated_exec = conn.execute(
                        """
                        UPDATE orbi_app.noca_executions
                        SET status = 'FAILED',
                            kill_switch_evidence = kill_switch_evidence || %(bg_ev)s::jsonb,
                            active_stop_operation_id = NULL,
                            error_code = 'force_closed_sandbox_destroyed',
                            error_message = %(reason)s,
                            queued_query = NULL,
                            completed_at = COALESCE(completed_at, pg_catalog.clock_timestamp()),
                            claimed_by_worker_id = NULL,
                            lease_token = NULL,
                            lease_expires_at = NULL,
                            next_reconcile_after = NULL,
                            version = version + 1,
                            updated_at = pg_catalog.clock_timestamp()
                        WHERE execution_id = %(execution_id)s
                          AND tenant_id = %(tenant_id)s
                        RETURNING *
                        """,
                        {
                            "execution_id": execution_id,
                            "tenant_id": tenant_id,
                            "reason": reason.strip()[:500],
                            "bg_ev": Jsonb(
                                {
                                    "break_glass_force_closed": True,
                                    "force_close_id": str(fc_id),
                                    "approval_id": str(approval.approval_id),
                                    "noca_stop_confirmed": False,
                                    "sandbox_destroyed_verified": True,
                                    "sandbox_probe_sha256": evidence.sandbox_probe_sha256.strip().lower(),
                                    "desktop_activity_ceased_verified": True,
                                    "desktop_probe_sha256": evidence.desktop_probe_sha256.strip().lower(),
                                }
                            ),
                        },
                    ).fetchone()
                    assert updated_exec is not None

                    # Atomically release shared desktop ownership ONLY if held by MOD19_NOCA for THIS execution
                    rel_row = conn.execute(
                        """
                        UPDATE orbi_app.desktop_control_leases
                        SET status = 'FREE',
                            owner_backend = NULL,
                            owner_worker_id = NULL,
                            owner_token = NULL,
                            owner_tenant_id = NULL,
                            owner_user_id = NULL,
                            owner_execution_id = NULL,
                            owner_sandbox_id = NULL,
                            owner_task_id = NULL,
                            lease_expires_at = NULL,
                            uncertain_reason = NULL,
                            acquired_at = NULL,
                            last_evidence = %(rel_ev)s::jsonb,
                            updated_at = pg_catalog.clock_timestamp()
                        WHERE canonical_desktop_id = %(cid)s
                          AND status IN ('ACTIVE', 'UNCERTAIN_HELD')
                          AND owner_backend = %(backend)s
                          AND owner_execution_id = %(execution_id)s
                        RETURNING canonical_desktop_id
                        """,
                        {
                            "cid": canon_id,
                            "backend": DesktopOwnerBackend.MOD19_NOCA.value,
                            "execution_id": execution_id,
                            "rel_ev": Jsonb(
                                {
                                    "execution_terminal": True,
                                    "desktop_activity_ceased": True,
                                    "evidence_source": f"break_glass:{evidence.desktop_probe_source.strip()}",
                                    "evidence_sha256": evidence.desktop_probe_sha256.strip().lower(),
                                    "verified_at": evidence.desktop_verified_at.astimezone(timezone.utc).isoformat(),
                                    "force_close_id": str(fc_id),
                                    "approval_id": str(approval.approval_id),
                                }
                            ),
                        },
                    ).fetchone()
                    ownership_released = rel_row is not None

                    # Persist append-only break-glass record (enforces unique approval_id & idempotency_key)
                    conn.execute(
                        """
                        INSERT INTO orbi_app.noca_force_close_ops (
                            force_close_id, tenant_id, execution_id, sandbox_id, desktop_target_id,
                            canonical_desktop_id, approver_user_id, approval_id, grant_id,
                            idempotency_key, request_fingerprint, reason,
                            sandbox_destroy_evidence, desktop_halt_evidence, desktop_ownership_released
                        ) VALUES (
                            %(force_close_id)s, %(tenant_id)s, %(execution_id)s, %(sandbox_id)s, %(desktop_target_id)s,
                            %(canonical_desktop_id)s, %(approver_user_id)s, %(approval_id)s, %(grant_id)s,
                            %(idempotency_key)s, %(request_fingerprint)s, %(reason)s,
                            %(sandbox_destroy_evidence)s::jsonb, %(desktop_halt_evidence)s::jsonb, %(desktop_ownership_released)s
                        )
                        """,
                        {
                            "force_close_id": fc_id,
                            "tenant_id": tenant_id,
                            "execution_id": execution_id,
                            "sandbox_id": sandbox_id,
                            "desktop_target_id": desktop_target_id,
                            "canonical_desktop_id": canon_id,
                            "approver_user_id": approval.approver_user_id,
                            "approval_id": approval.approval_id,
                            "grant_id": grant.grant_id,
                            "idempotency_key": idempotency_key.strip(),
                            "request_fingerprint": request_fingerprint,
                            "reason": reason.strip(),
                            "sandbox_destroy_evidence": Jsonb(evidence.to_sandbox_json()),
                            "desktop_halt_evidence": Jsonb(evidence.to_desktop_json()),
                            "desktop_ownership_released": ownership_released,
                        },
                    )

                    if audit_service is not None:
                        audit_service.record_event(
                            correlation_id=corr,
                            event_type="noca.break_glass.force_close_completed",
                            actor=f"user:{grant.user_id}",
                            outcome=AuditOutcome.SUCCESS,
                            tenant_id=tenant_id,
                            details={
                                "force_close_id": str(fc_id),
                                "execution_id": str(execution_id),
                                "sandbox_id": str(sandbox_id),
                                "desktop_target_id": str(desktop_target_id),
                                "canonical_desktop_id": canon_id,
                                "approval_id": str(approval.approval_id),
                                "approver_user_id": str(approval.approver_user_id),
                                "idempotency_key": idempotency_key.strip(),
                                "desktop_ownership_released": ownership_released,
                                "noca_stop_confirmed": False,
                                "grant": grant.to_audit_metadata(),
                            },
                            conn=conn,
                        )
                    return _row_to_execution(updated_exec), ownership_released, True
        except psycopg.errors.UniqueViolation as exc:
            constraint = (exc.diag.constraint_name or "").strip() if exc.diag else ""
            if constraint == "uq_noca_force_close_ops_approval_id":
                raise NocaBreakGlassError(
                    "Break-glass approval_id has already been used (replay rejected)",
                    code="approval_replayed",
                ) from exc
            mapped = _map_unique_violation(exc)
            if isinstance(mapped, NocaGrantValidationError):
                self._emit_grant_rejected_independent(
                    audit_service=audit_service,
                    grant=grant,
                    correlation_id=corr,
                    reason_code=mapped.code,
                )
            raise mapped from exc
