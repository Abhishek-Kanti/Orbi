"""Phase 3 P3-0A Live Infrastructure Verification Closure Suite for Orbi x NVIDIA NOCA.

Closes every remaining Phase 2 verification gap documented in
``docs/architecture/noca/phase-2-completion-report.md`` against isolated disposable
PostgreSQL 16 (least-privilege ``orbi_app_runtime`` role, ``enforce=True``) and live
OpenFGA infrastructure:

1. Exhaustive live PostgreSQL coverage of every §12.9 transaction variant
   (§12.9a, §12.9b, §12.9c including legacy 0022 UNKNOWN grace anchor, §12.9d
   COMPLETED/FAILED, §12.9e STOPPED/COMPLETED/FAILED, §12.9f-i, §12.9f-ii, §12.9g,
   plus §12.7 UniqueViolation continuation).
2. Deterministic ``threading.Barrier`` & PostgreSQL row-lock F-01 concurrency matrix:
   - Old worker commits before fencing.
   - Fencing commits before old worker mutation (with Statement 1 rollback proof).
   - Different worker_id / lease_token ownership fencing.
   - Lease expiry and replacement races on both reconcile and stop-recovery claims.
   - Uncertain fencing outcomes and prevention of unsafe replacement across sandboxes.
3. Explicit live mid-startup cancellation proving underlying OS-thread completion
   strictly BEFORE ``DatabasePools.close()`` executes.
4. Bounded shutdown (clean vs. unresponsive OS thread) and honest ``STOPPED_UNCLEAN``
   reporting, MOD-15 audit persistence, and late-write F-01 fencing.
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import logging
import os
import threading
import time
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod04_runtime import OrbiPostgresCheckpointer
from orbi.modules.mod15_audit import AuditService
from orbi.modules.mod19_noca import (
    FakeNocaTransport,
    KillSwitchTier,
    LaunchProvenance,
    NocaDesktopTargetBusyError,
    NocaExecutionStatus,
    NocaGrantAction,
    NocaGrantKeyring,
    NocaProtocolClient,
    NocaQueueDispatcher,
    NocaSandboxBusyError,
    NocaStaleLeaseError,
    NocaStopRecoveryState,
    NocaTaskState,
    NocaTransportError,
    ObservationKind,
    PostgresNocaStore,
    TransportSource,
    VerifiedNocaObservation,
    WorkerMode,
    compute_noca_request_fingerprint,
)

from tests.noca.test_phase2_stage_b_live_infra import (
    OPENFGA_URL,
    PG_MATRIX,
    _grant_baseline_runtime_privs,
    _make_obs,
    _pg16_port,
    _seed_tenant_user_target_sandbox,
    disposable_noca_db,
)

pytestmark = pytest.mark.skipif(
    not PG_MATRIX,
    reason="P3-0A live infrastructure env vars (ORBI_NOCA_STAGE_B_PG_PORTS) not set",
)


def _obs_count(pools: DatabasePools) -> int:
    with pools.app_connection() as conn:
        with conn.transaction():
            row = conn.execute("SELECT COUNT(*)::int AS cnt FROM orbi_app.noca_observations").fetchone()
    assert row is not None
    return int(row["cnt"])


def _seed_second_sandbox_same_target(
    dsn: str,
    *,
    tenant_id: UUID,
    owner_user_id: UUID,
    desktop_target_id: UUID,
) -> UUID:
    sid = uuid4()
    with psycopg.connect(dsn, autocommit=False) as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.noca_sandboxes (
                sandbox_id, tenant_id, owner_user_id, desktop_target_id, sandbox_name
            ) VALUES (%s, %s, %s, %s, %s)
            """,
            (sid, tenant_id, owner_user_id, desktop_target_id, f"sbx2-{sid.hex[:8]}"),
        )
        conn.commit()
    return sid


def _seed_second_target_and_sandbox(
    dsn: str,
    *,
    tenant_id: UUID,
    owner_user_id: UUID,
) -> tuple[UUID, UUID]:
    dtid, sid = uuid4(), uuid4()
    with psycopg.connect(dsn, autocommit=False) as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.noca_desktop_targets (
                desktop_target_id, tenant_id, owner_user_id, slug, display_name, host_identity, os_kind
            ) VALUES (%s, %s, %s, %s, 'SB Desktop 2', %s, 'windows')
            """,
            (dtid, tenant_id, owner_user_id, f"dt2-{dtid.hex[:8]}", f"host2-{dtid.hex[:8]}.local"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.noca_sandboxes (
                sandbox_id, tenant_id, owner_user_id, desktop_target_id, sandbox_name
            ) VALUES (%s, %s, %s, %s, %s)
            """,
            (sid, tenant_id, owner_user_id, dtid, f"sbx-t2-{sid.hex[:8]}"),
        )
        conn.commit()
    return dtid, sid


def _create_and_claim_queued(
    store: PostgresNocaStore,
    kr: NocaGrantKeyring,
    *,
    tenant_id: UUID,
    user_id: UUID,
    sandbox_id: UUID,
    desktop_target_id: UUID,
    noca_task_id: str,
    worker_id: str,
    lease_token: UUID,
    lease_ttl_seconds: float = 60.0,
):
    fp = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_REQUEST, {"t": noca_task_id})
    g = kr.sign_grant(
        grant_id=uuid4(),
        tenant_id=tenant_id,
        user_id=user_id,
        action=NocaGrantAction.EXECUTION_REQUEST,
        resource_id=sandbox_id,
        request_fingerprint=fp,
    )
    created, _ = store.create_execution_with_grant(
        tenant_id=tenant_id,
        owner_user_id=user_id,
        sandbox_id=sandbox_id,
        desktop_target_id=desktop_target_id,
        noca_task_id=noca_task_id,
        grant=g,
        queued_query=f"query-{noca_task_id}",
    )
    claimed = store.claim_next_queued_for_dispatch(
        worker_id=worker_id,
        lease_token=lease_token,
        lease_ttl_seconds=lease_ttl_seconds,
    )
    assert claimed is not None and claimed.execution_id == created.execution_id
    return claimed


def _request_stop(
    store: PostgresNocaStore,
    kr: NocaGrantKeyring,
    *,
    execution_id: UUID,
    tenant_id: UUID,
    user_id: UUID,
    stop_worker_id: str,
    stop_lease_token: UUID,
    lease_ttl_seconds: float = 60.0,
):
    fp = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_STOP, {"id": str(execution_id)})
    g = kr.sign_grant(
        grant_id=uuid4(),
        tenant_id=tenant_id,
        user_id=user_id,
        action=NocaGrantAction.EXECUTION_STOP,
        resource_id=execution_id,
        request_fingerprint=fp,
    )
    rec, disp = store.request_stop_atomic(
        execution_id=execution_id,
        tenant_id=tenant_id,
        grant=g,
        stop_worker_id=stop_worker_id,
        stop_lease_token=stop_lease_token,
        lease_ttl_seconds=lease_ttl_seconds,
    )
    return rec, disp


# ===========================================================================
# 1. Exhaustive Live PostgreSQL Coverage for ALL §12.9a–g & §12.7 Variants
# ===========================================================================


def test_p30a_tx_12_9a_through_12_9g_exhaustive_live_postgres() -> None:
    """Explicit live PG 16 coverage for every §12.9a–g transaction variant + F-03 + rollback proofs."""
    pg16_port = _pg16_port()
    with disposable_noca_db(pg16_port) as db:
        ids = _seed_tenant_user_target_sandbox(db["migrator_dsn"])
        rt_settings = OrbiSettings(
            _env_file=None,
            database_url=db["runtime_dsn"],
            model_provider="stub",
            model_name="stub-v1",
        )
        pools = DatabasePools(rt_settings)
        pools.open(wait=True, timeout=10.0)
        try:
            store = PostgresNocaStore(pools)
            sbx = store.get_sandbox(ids["sandbox_id"])
            assert sbx is not None
            kr = NocaGrantKeyring(active_key_id="k1", active_master_secret="p30a-master-secret-0123456789")

            # --- §12.9b: TX-STOP-2-NEVER-LAUNCHED (DEFENSIVE_ABSENCE only, F-03 STOP_REQUESTED) ---
            tok_b = uuid4()
            ex_b = _create_and_claim_queued(
                store, kr,
                tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                noca_task_id="p30a-12-9b", worker_id="disp-b", lease_token=tok_b,
            )
            stop_tok_b = uuid4()
            ex_b, disp_b = _request_stop(
                store, kr,
                execution_id=ex_b.execution_id, tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                stop_worker_id="stop-b", stop_lease_token=stop_tok_b,
            )
            assert disp_b == "STOP_REQUESTED" and ex_b.active_stop_operation_id is not None

            # F-03 rejection: kill_switch_state <> STOP_REQUESTED must affect 0 rows & roll back Statement 1
            obs_before = _obs_count(pools)
            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute(
                    "UPDATE orbi_app.noca_executions SET kill_switch_state = 'NOCA_TASK_STOP_CONFIRMED' WHERE execution_id = %s",
                    (ex_b.execution_id,),
                )
            with pytest.raises(NocaStaleLeaseError):
                store.complete_stop_never_launched(
                    observation=_make_obs(ObservationKind.DEFENSIVE_ABSENCE, sandbox_name=sbx.sandbox_name, noca_task_id="p30a-12-9b"),
                    execution_id=ex_b.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                    expected_version=ex_b.version, worker_id="stop-b", lease_token=stop_tok_b,
                    stop_operation_id=ex_b.active_stop_operation_id,
                    required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )
            assert _obs_count(pools) == obs_before  # Statement 1 rolled back cleanly

            # Restore STOP_REQUESTED -> §12.9b succeeds!
            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute(
                    "UPDATE orbi_app.noca_executions SET kill_switch_state = 'STOP_REQUESTED' WHERE execution_id = %s",
                    (ex_b.execution_id,),
                )
            done_b = store.complete_stop_never_launched(
                observation=_make_obs(ObservationKind.DEFENSIVE_ABSENCE, sandbox_name=sbx.sandbox_name, noca_task_id="p30a-12-9b"),
                execution_id=ex_b.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                expected_version=ex_b.version, worker_id="stop-b", lease_token=stop_tok_b,
                stop_operation_id=ex_b.active_stop_operation_id,
                required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            )
            assert done_b.status == NocaExecutionStatus.STOPPED
            assert done_b.kill_switch_evidence["stop_disposition"] == "NOT_LAUNCHED_CONFIRMED_ABSENT"
            assert done_b.kill_switch_evidence["noca_stop_confirmed"] is False
            assert done_b.error_code == "stopped_before_launch"
            assert done_b.queued_query is None and done_b.terminal_observation_id is not None

            # --- §12.9c: TX-STOP-2-ABSENT-AFTER-GRACE (LAUNCH_ATTEMPTED + legacy 0022 UNKNOWN) ---
            tok_c = uuid4()
            ex_c = _create_and_claim_queued(
                store, kr,
                tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                noca_task_id="p30a-12-9c", worker_id="disp-c", lease_token=tok_c,
            )
            ex_c = store.mark_launch_attempted(
                execution_id=ex_c.execution_id, expected_version=ex_c.version, worker_id="disp-c", lease_token=tok_c
            )
            stop_tok_c = uuid4()
            ex_c, _ = _request_stop(
                store, kr,
                execution_id=ex_c.execution_id, tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                stop_worker_id="stop-c", stop_lease_token=stop_tok_c,
            )
            assert ex_c.active_stop_operation_id is not None

            # Pre-grace rejection (0 rows + rollback)
            obs_before = _obs_count(pools)
            with pytest.raises(NocaStaleLeaseError):
                store.complete_stop_absent_after_grace(
                    observation=_make_obs(ObservationKind.CORROBORATED_ABSENCE, sandbox_name=sbx.sandbox_name, noca_task_id="p30a-12-9c"),
                    execution_id=ex_c.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                    expected_version=ex_c.version, worker_id="stop-c", lease_token=stop_tok_c,
                    stop_operation_id=ex_c.active_stop_operation_id,
                    grace_seconds=45.0, required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )
            assert _obs_count(pools) == obs_before

            # Backdate launch_attempted_at past 45s grace, but violate F-03 -> still rejected!
            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute(
                    """
                    UPDATE orbi_app.noca_executions
                    SET launch_attempted_at = pg_catalog.clock_timestamp() - interval '60 seconds',
                        kill_switch_state = 'NOCA_TASK_STOP_CONFIRMED'
                    WHERE execution_id = %s
                    """,
                    (ex_c.execution_id,),
                )
            with pytest.raises(NocaStaleLeaseError):
                store.complete_stop_absent_after_grace(
                    observation=_make_obs(ObservationKind.CORROBORATED_ABSENCE, sandbox_name=sbx.sandbox_name, noca_task_id="p30a-12-9c"),
                    execution_id=ex_c.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                    expected_version=ex_c.version, worker_id="stop-c", lease_token=stop_tok_c,
                    stop_operation_id=ex_c.active_stop_operation_id,
                    grace_seconds=45.0, required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )
            assert _obs_count(pools) == obs_before

            # Restore STOP_REQUESTED -> §12.9c succeeds!
            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute(
                    "UPDATE orbi_app.noca_executions SET kill_switch_state = 'STOP_REQUESTED' WHERE execution_id = %s",
                    (ex_c.execution_id,),
                )
            done_c = store.complete_stop_absent_after_grace(
                observation=_make_obs(ObservationKind.CORROBORATED_ABSENCE, sandbox_name=sbx.sandbox_name, noca_task_id="p30a-12-9c"),
                execution_id=ex_c.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                expected_version=ex_c.version, worker_id="stop-c", lease_token=stop_tok_c,
                stop_operation_id=ex_c.active_stop_operation_id,
                grace_seconds=45.0, required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            )
            assert done_c.status == NocaExecutionStatus.STOPPED
            assert done_c.kill_switch_evidence["stop_disposition"] == "NOT_LAUNCHED_CONFIRMED_ABSENT_AFTER_GRACE"
            assert done_c.kill_switch_evidence["noca_stop_confirmed"] is False
            assert done_c.error_code == "stopped_absent_after_grace"

            # §12.9c Legacy 0022 UNKNOWN backfill path (trusted migrator inserts legacy row, §12.5 stamps grace anchor)
            legacy_id = uuid4()
            legacy_stop_op = uuid4()
            legacy_tok = uuid4()
            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute("ALTER TABLE orbi_app.noca_executions DISABLE TRIGGER trg_noca_executions_legacy_marker_guard")
                try:
                    mig.execute(
                        """
                        INSERT INTO orbi_app.noca_executions (
                            execution_id, tenant_id, owner_user_id, sandbox_id, desktop_target_id,
                            noca_task_id, authorization_ref, status, kill_switch_state,
                            active_stop_operation_id, launch_provenance, is_legacy_0022_backfill,
                            claimed_by_worker_id, lease_token, lease_expires_at
                        ) VALUES (
                            %s, %s, %s, %s, %s,
                            'p30a-legacy-c', 'auth-0022', 'STOPPING', 'STOP_REQUESTED',
                            %s, 'UNKNOWN', TRUE,
                            'stop-leg', %s, pg_catalog.clock_timestamp() + interval '60 seconds'
                        )
                        """,
                        (
                            legacy_id, ids["tenant_id"], ids["user_id"], ids["sandbox_id"], ids["desktop_target_id"],
                            legacy_stop_op, legacy_tok,
                        ),
                    )
                finally:
                    mig.execute("ALTER TABLE orbi_app.noca_executions ENABLE TRIGGER trg_noca_executions_legacy_marker_guard")
            leg_row = store.get_execution(legacy_id)
            assert leg_row is not None and leg_row.visibility_grace_anchor_at is None
            # Stamp immutable grace anchor once via §12.5 STOP_WORKER
            leg_row = store.update_execution_state_fenced(
                execution_id=legacy_id, expected_version=leg_row.version,
                worker_id="stop-leg", lease_token=legacy_tok,
                worker_mode=WorkerMode.STOP_WORKER, new_status=NocaExecutionStatus.STOPPING,
                stamp_grace_anchor=True, mark_polled=True,
            )
            assert leg_row.visibility_grace_anchor_at is not None
            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute(
                    "UPDATE orbi_app.noca_executions SET visibility_grace_anchor_at = pg_catalog.clock_timestamp() - interval '60 seconds' WHERE execution_id = %s",
                    (legacy_id,),
                )
            done_leg = store.complete_stop_absent_after_grace(
                observation=_make_obs(ObservationKind.CORROBORATED_ABSENCE, sandbox_name=sbx.sandbox_name, noca_task_id="p30a-legacy-c"),
                execution_id=legacy_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                expected_version=leg_row.version, worker_id="stop-leg", lease_token=legacy_tok,
                stop_operation_id=legacy_stop_op,
                grace_seconds=45.0, required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            )
            assert done_leg.status == NocaExecutionStatus.STOPPED
            assert done_leg.kill_switch_evidence["stop_disposition"] == "NOT_LAUNCHED_CONFIRMED_ABSENT_AFTER_GRACE"

            # --- §12.9d: TX-STOP-2-TERMINAL-OBSERVED (both COMPLETED & FAILED + mismatch + F-03 rejection) ---
            for idx, (noca_state, exec_status, expected_disp) in enumerate(
                [
                    (NocaTaskState.COMPLETED, NocaExecutionStatus.COMPLETED, "TERMINAL_COMPLETED_BEFORE_STOP"),
                    (NocaTaskState.FAILED, NocaExecutionStatus.FAILED, "TERMINAL_FAILED_BEFORE_STOP"),
                ]
            ):
                tok_d = uuid4()
                ex_d = _create_and_claim_queued(
                    store, kr,
                    tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                    sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                    noca_task_id=f"p30a-12-9d-{idx}", worker_id=f"disp-d{idx}", lease_token=tok_d,
                )
                stop_tok_d = uuid4()
                ex_d, _ = _request_stop(
                    store, kr,
                    execution_id=ex_d.execution_id, tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                    stop_worker_id=f"stop-d{idx}", stop_lease_token=stop_tok_d,
                )
                assert ex_d.active_stop_operation_id is not None

                # Exact 1-to-1 mismatch rejected (0 rows + rollback)
                wrong_status = (
                    NocaExecutionStatus.FAILED
                    if exec_status == NocaExecutionStatus.COMPLETED
                    else NocaExecutionStatus.COMPLETED
                )
                obs_before = _obs_count(pools)
                with pytest.raises(NocaStaleLeaseError):
                    store.complete_stop_terminal_observed(
                        observation=_make_obs(ObservationKind.TASK_STATUS, sandbox_name=sbx.sandbox_name, noca_task_id=ex_d.noca_task_id, reported_state=noca_state),
                        execution_id=ex_d.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                        expected_version=ex_d.version, worker_id=f"stop-d{idx}", lease_token=stop_tok_d,
                        stop_operation_id=ex_d.active_stop_operation_id,
                        expected_terminal_status=wrong_status,
                        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                    )
                assert _obs_count(pools) == obs_before

                # Matching 1-to-1 terminal succeeds!
                done_d = store.complete_stop_terminal_observed(
                    observation=_make_obs(ObservationKind.TASK_STATUS, sandbox_name=sbx.sandbox_name, noca_task_id=ex_d.noca_task_id, reported_state=noca_state),
                    execution_id=ex_d.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                    expected_version=ex_d.version, worker_id=f"stop-d{idx}", lease_token=stop_tok_d,
                    stop_operation_id=ex_d.active_stop_operation_id,
                    expected_terminal_status=exec_status,
                    final_payload={"summary": f"done-{idx}"},
                    required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )
                assert done_d.status == exec_status
                assert done_d.launch_provenance == LaunchProvenance.LAUNCH_CONFIRMED
                assert done_d.kill_switch_evidence["stop_disposition"] == expected_disp
                assert done_d.kill_switch_evidence["noca_stop_confirmed"] is False
                assert done_d.final_payload == {"summary": f"done-{idx}"}

            # --- §12.9e: TX-RECONCILE-TERMINAL-OBSERVED (all 3: STOPPED, COMPLETED, FAILED + mismatch) ---
            for idx, (noca_state, exec_status) in enumerate(
                [
                    (NocaTaskState.STOPPED, NocaExecutionStatus.STOPPED),
                    (NocaTaskState.COMPLETED, NocaExecutionStatus.COMPLETED),
                    (NocaTaskState.FAILED, NocaExecutionStatus.FAILED),
                ]
            ):
                tok_e = uuid4()
                ex_e = _create_and_claim_queued(
                    store, kr,
                    tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                    sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                    noca_task_id=f"p30a-12-9e-{idx}", worker_id=f"rec-e{idx}", lease_token=tok_e,
                )
                # Mismatch rejected + rolled back
                wrong_status = (
                    NocaExecutionStatus.FAILED
                    if exec_status != NocaExecutionStatus.FAILED
                    else NocaExecutionStatus.COMPLETED
                )
                obs_before = _obs_count(pools)
                with pytest.raises(NocaStaleLeaseError):
                    store.complete_reconcile_terminal_observed(
                        observation=_make_obs(ObservationKind.TASK_STATUS, sandbox_name=sbx.sandbox_name, noca_task_id=ex_e.noca_task_id, reported_state=noca_state),
                        execution_id=ex_e.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                        expected_version=ex_e.version, worker_id=f"rec-e{idx}", lease_token=tok_e,
                        expected_terminal_status=wrong_status,
                        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                    )
                assert _obs_count(pools) == obs_before

                done_e = store.complete_reconcile_terminal_observed(
                    observation=_make_obs(ObservationKind.TASK_STATUS, sandbox_name=sbx.sandbox_name, noca_task_id=ex_e.noca_task_id, reported_state=noca_state),
                    execution_id=ex_e.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                    expected_version=ex_e.version, worker_id=f"rec-e{idx}", lease_token=tok_e,
                    expected_terminal_status=exec_status,
                    final_payload={"reconciled": idx},
                    required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )
                assert done_e.status == exec_status
                assert done_e.launch_provenance == LaunchProvenance.LAUNCH_CONFIRMED
                assert done_e.noca_reported_state == noca_state.value
                assert done_e.final_payload == {"reconciled": idx}

            # --- §12.9g across all 5 non-terminal states + §12.9a positive stop ---
            tok_g = uuid4()
            ex_g = _create_and_claim_queued(
                store, kr,
                tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                noca_task_id="p30a-12-9g-all", worker_id="rec-g", lease_token=tok_g,
            )
            for noca_st, expected_exec_st in (
                (NocaTaskState.STARTING, NocaExecutionStatus.STARTING),
                (NocaTaskState.RUNNING, NocaExecutionStatus.RUNNING),
                (NocaTaskState.AWAITING_FEEDBACK, NocaExecutionStatus.AWAITING_FEEDBACK),
                (NocaTaskState.PAUSED, NocaExecutionStatus.PAUSED),
                (NocaTaskState.INTERRUPTED, NocaExecutionStatus.INTERRUPTED),
            ):
                ex_g = store.observe_active_state_atomic(
                    observation=_make_obs(ObservationKind.TASK_STATUS, sandbox_name=sbx.sandbox_name, noca_task_id="p30a-12-9g-all", reported_state=noca_st),
                    execution_id=ex_g.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                    expected_version=ex_g.version, worker_id="rec-g", lease_token=tok_g,
                    required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )
                assert ex_g.status == expected_exec_st
                assert ex_g.launch_provenance == LaunchProvenance.LAUNCH_CONFIRMED
                assert ex_g.queued_query is None

            # Finish ex_g via §12.9a positive stop
            stop_tok_g = uuid4()
            ex_g, _ = _request_stop(
                store, kr,
                execution_id=ex_g.execution_id, tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                stop_worker_id="stop-g", stop_lease_token=stop_tok_g,
            )
            assert ex_g.active_stop_operation_id is not None
            # §12.9e MUST reject STOPPING row!
            obs_before = _obs_count(pools)
            with pytest.raises(NocaStaleLeaseError):
                store.complete_reconcile_terminal_observed(
                    observation=_make_obs(ObservationKind.TASK_STATUS, sandbox_name=sbx.sandbox_name, noca_task_id="p30a-12-9g-all", reported_state=NocaTaskState.STOPPED),
                    execution_id=ex_g.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                    expected_version=ex_g.version, worker_id="stop-g", lease_token=stop_tok_g,
                    expected_terminal_status=NocaExecutionStatus.STOPPED,
                    required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )
            assert _obs_count(pools) == obs_before

            done_g = store.complete_stop_positive_confirmed(
                observation=_make_obs(ObservationKind.TASK_STATUS, sandbox_name=sbx.sandbox_name, noca_task_id="p30a-12-9g-all", reported_state=NocaTaskState.STOPPED),
                execution_id=ex_g.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                expected_version=ex_g.version, worker_id="stop-g", lease_token=stop_tok_g,
                stop_operation_id=ex_g.active_stop_operation_id,
                required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            )
            assert done_g.status == NocaExecutionStatus.STOPPED
            assert done_g.kill_switch_state == KillSwitchTier.NOCA_TASK_STOP_CONFIRMED

            # --- §12.7 Queue Dispatcher skips busy target & promotes free target ---
            dt2, sbx2 = _seed_second_target_and_sandbox(
                db["migrator_dsn"], tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"]
            )
            # Occupy target 1
            tok_busy = uuid4()
            _ = _create_and_claim_queued(
                store, kr,
                tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                noca_task_id="p30a-busy-1", worker_id="disp-busy", lease_token=tok_busy,
            )
            # Enqueue one on busy target 1 (older) and one on free target 2 (newer)
            fp_q1 = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_REQUEST, {"t": "q-busy"})
            g_q1 = kr.sign_grant(
                grant_id=uuid4(), tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                action=NocaGrantAction.EXECUTION_REQUEST, resource_id=ids["sandbox_id"], request_fingerprint=fp_q1,
            )
            q_busy, _ = store.create_execution_with_grant(
                tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"],
                sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                noca_task_id="p30a-q-busy", grant=g_q1, queued_query="wait on target 1",
            )
            fp_q2 = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_REQUEST, {"t": "q-free"})
            g_q2 = kr.sign_grant(
                grant_id=uuid4(), tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                action=NocaGrantAction.EXECUTION_REQUEST, resource_id=sbx2, request_fingerprint=fp_q2,
            )
            q_free, _ = store.create_execution_with_grant(
                tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"],
                sandbox_id=sbx2, desktop_target_id=dt2,
                noca_task_id="p30a-q-free", grant=g_q2, queued_query="run on target 2",
            )
            promoted = store.claim_next_queued_for_dispatch(
                worker_id="disp-free", lease_token=uuid4(), lease_ttl_seconds=60.0
            )
            assert promoted is not None and promoted.execution_id == q_free.execution_id
            assert store.get_execution(q_busy.execution_id).status == NocaExecutionStatus.QUEUED  # type: ignore[union-attr]
        finally:
            pools.close(timeout=5.0)


# ===========================================================================
# 2. F-01 Deterministic Barrier Concurrency Matrix (All 5 Required Scenarios)
# ===========================================================================


def test_p30a_f01_barrier_old_worker_commits_before_fencing() -> None:
    """F-01 Race 1: Old worker commits §12.9g BEFORE TX-STOP-1 locks/commits; stop still fences subsequent writes."""
    pg16_port = _pg16_port()
    with disposable_noca_db(pg16_port) as db:
        ids = _seed_tenant_user_target_sandbox(db["migrator_dsn"])
        rt_settings = OrbiSettings(
            _env_file=None, database_url=db["runtime_dsn"], model_provider="stub", model_name="stub-v1"
        )
        pools = DatabasePools(rt_settings)
        pools.open(wait=True, timeout=10.0)
        try:
            store = PostgresNocaStore(pools)
            sbx = store.get_sandbox(ids["sandbox_id"])
            assert sbx is not None
            kr = NocaGrantKeyring(active_key_id="k1", active_master_secret="p30a-f01-secret-0123456789")

            w1_tok = uuid4()
            ex = _create_and_claim_queued(
                store, kr,
                tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                noca_task_id="f01-race-1", worker_id="worker-old", lease_token=w1_tok,
            )
            initial_version = ex.version
            stop_tok = uuid4()
            stop_fp = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_STOP, {"id": str(ex.execution_id)})
            stop_grant = kr.sign_grant(
                grant_id=uuid4(), tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                action=NocaGrantAction.EXECUTION_STOP, resource_id=ex.execution_id, request_fingerprint=stop_fp,
            )

            barrier = threading.Barrier(2)
            w1_holds_lock = threading.Event()
            allow_w1_commit = threading.Event()
            outcomes: dict[str, Any] = {}

            def _old_worker_commit_first() -> None:
                from orbi.modules.mod19_noca.store import SQL_INSERT_OBSERVATION, SQL_TX_OBSERVE_ACTIVE_STATE

                obs = _make_obs(
                    ObservationKind.TASK_STATUS,
                    sandbox_name=sbx.sandbox_name,
                    noca_task_id="f01-race-1",
                    reported_state=NocaTaskState.RUNNING,
                )
                obs_params = store._observation_insert_params(
                    observation=obs,
                    execution_id=ex.execution_id,
                    tenant_id=ids["tenant_id"],
                    sandbox_id=ids["sandbox_id"],
                    stop_operation_id=None,
                    worker_id="worker-old",
                    lease_token=w1_tok,
                    expected_version=initial_version,
                )
                stmt2_params = {
                    "observation_id": obs.observation_id,
                    "execution_id": ex.execution_id,
                    "expected_version": initial_version,
                    "worker_id": "worker-old",
                    "lease_token": w1_tok,
                    "required_transport_source": TransportSource.INJECTED_TEST_TRANSPORT.value,
                    "max_obs_age_seconds": 60.0,
                    "stale_runner_suspected": False,
                    "update_next_reconcile": False,
                    "backoff_seconds": None,
                }
                barrier.wait(timeout=5.0)
                with pools.app_connection() as conn:
                    with conn.transaction():
                        conn.execute(SQL_INSERT_OBSERVATION, obs_params)
                        row = conn.execute(SQL_TX_OBSERVE_ACTIVE_STATE, stmt2_params).fetchone()
                        assert row is not None
                        outcomes["w1_version"] = int(row["version"])
                        # Row lock held! Signal TX-STOP-1 to contend on FOR UPDATE, then commit first.
                        w1_holds_lock.set()
                        assert allow_w1_commit.wait(timeout=5.0)
                outcomes["w1_committed"] = True

            def _fencing_stop_waits_then_commits() -> None:
                barrier.wait(timeout=5.0)
                assert w1_holds_lock.wait(timeout=5.0)
                # Release W1 slightly after TX-STOP-1 enters PG FOR UPDATE lock wait
                timer = threading.Timer(0.15, allow_w1_commit.set)
                timer.start()
                try:
                    rec, disp = store.request_stop_atomic(
                        execution_id=ex.execution_id,
                        tenant_id=ids["tenant_id"],
                        grant=stop_grant,
                        stop_worker_id="stop-fence",
                        stop_lease_token=stop_tok,
                        lease_ttl_seconds=60.0,
                    )
                    outcomes["stop_record"] = rec
                    outcomes["stop_disp"] = disp
                finally:
                    timer.cancel()

            with ThreadPoolExecutor(max_workers=2) as pool_exec:
                f1 = pool_exec.submit(_old_worker_commit_first)
                f2 = pool_exec.submit(_fencing_stop_waits_then_commits)
                f1.result(timeout=10.0)
                f2.result(timeout=10.0)

            assert outcomes["w1_committed"] is True
            assert outcomes["w1_version"] == initial_version + 1
            assert outcomes["stop_disp"] == "STOP_REQUESTED"
            stop_rec = outcomes["stop_record"]
            # TX-STOP-1 observed W1's committed LAUNCH_CONFIRMED + version+1 and incremented to version+2!
            assert stop_rec.version == initial_version + 2
            assert stop_rec.status == NocaExecutionStatus.STOPPING
            assert stop_rec.launch_provenance == LaunchProvenance.LAUNCH_CONFIRMED
            assert stop_rec.claimed_by_worker_id == "stop-fence"
            assert stop_rec.lease_token == stop_tok

            # Any follow-up write by old worker (even using w1_version) is strictly fenced out!
            obs_before = _obs_count(pools)
            with pytest.raises(NocaStaleLeaseError):
                store.observe_active_state_atomic(
                    observation=_make_obs(
                        ObservationKind.TASK_STATUS,
                        sandbox_name=sbx.sandbox_name,
                        noca_task_id="f01-race-1",
                        reported_state=NocaTaskState.RUNNING,
                    ),
                    execution_id=ex.execution_id,
                    tenant_id=ids["tenant_id"],
                    sandbox_id=ids["sandbox_id"],
                    expected_version=outcomes["w1_version"],
                    worker_id="worker-old",
                    lease_token=w1_tok,
                    required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )
            assert _obs_count(pools) == obs_before
        finally:
            pools.close(timeout=5.0)


def test_p30a_f01_barrier_fencing_commits_before_old_worker_mutation() -> None:
    """F-01 Race 2: TX-STOP-1 commits BEFORE old worker mutates; old worker fenced & Statement 1 rolled back."""
    pg16_port = _pg16_port()
    with disposable_noca_db(pg16_port) as db:
        ids = _seed_tenant_user_target_sandbox(db["migrator_dsn"])
        rt_settings = OrbiSettings(
            _env_file=None, database_url=db["runtime_dsn"], model_provider="stub", model_name="stub-v1"
        )
        pools = DatabasePools(rt_settings)
        pools.open(wait=True, timeout=10.0)
        try:
            store = PostgresNocaStore(pools)
            sbx = store.get_sandbox(ids["sandbox_id"])
            assert sbx is not None
            kr = NocaGrantKeyring(active_key_id="k1", active_master_secret="p30a-f01-secret-0123456789")

            w1_tok = uuid4()
            ex = _create_and_claim_queued(
                store, kr,
                tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                noca_task_id="f01-race-2", worker_id="worker-old", lease_token=w1_tok,
            )
            initial_version = ex.version
            stop_tok = uuid4()
            stop_fp = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_STOP, {"id": str(ex.execution_id)})
            stop_grant = kr.sign_grant(
                grant_id=uuid4(), tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                action=NocaGrantAction.EXECUTION_STOP, resource_id=ex.execution_id, request_fingerprint=stop_fp,
            )

            barrier = threading.Barrier(2)
            stop_holds_lock = threading.Event()
            allow_stop_commit = threading.Event()
            outcomes: dict[str, Any] = {}

            def _stop_fences_first() -> None:
                barrier.wait(timeout=5.0)
                with pools.app_connection() as conn:
                    with conn.transaction():
                        locked = conn.execute(
                            "SELECT * FROM orbi_app.noca_executions WHERE execution_id = %s FOR UPDATE",
                            (ex.execution_id,),
                        ).fetchone()
                        assert locked is not None
                        store._insert_consumed_grant_in_tx(conn, stop_grant)
                        updated = conn.execute(
                            """
                            UPDATE orbi_app.noca_executions
                            SET status = 'STOPPING',
                                kill_switch_state = 'STOP_REQUESTED',
                                active_stop_operation_id = gen_random_uuid(),
                                claimed_by_worker_id = 'stop-fence',
                                lease_token = %s,
                                lease_expires_at = pg_catalog.clock_timestamp() + interval '60 seconds',
                                version = version + 1,
                                updated_at = pg_catalog.clock_timestamp()
                            WHERE execution_id = %s
                            RETURNING version
                            """,
                            (stop_tok, ex.execution_id),
                        ).fetchone()
                        assert updated is not None
                        outcomes["stop_version"] = int(updated["version"])
                        stop_holds_lock.set()
                        assert allow_stop_commit.wait(timeout=5.0)
                outcomes["stop_committed"] = True

            def _old_worker_contends_and_gets_fenced() -> None:
                barrier.wait(timeout=5.0)
                assert stop_holds_lock.wait(timeout=5.0)
                # Let old worker execute Statement 1 INSERT and hit PG row lock, then commit TX-STOP-1!
                timer = threading.Timer(0.15, allow_stop_commit.set)
                timer.start()
                try:
                    store.observe_active_state_atomic(
                        observation=_make_obs(
                            ObservationKind.TASK_STATUS,
                            sandbox_name=sbx.sandbox_name,
                            noca_task_id="f01-race-2",
                            reported_state=NocaTaskState.RUNNING,
                        ),
                        execution_id=ex.execution_id,
                        tenant_id=ids["tenant_id"],
                        sandbox_id=ids["sandbox_id"],
                        expected_version=initial_version,
                        worker_id="worker-old",
                        lease_token=w1_tok,
                        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                    )
                    outcomes["w1_result"] = "UNEXPECTED_SUCCESS"
                except NocaStaleLeaseError:
                    outcomes["w1_result"] = "FENCED"
                finally:
                    timer.cancel()

            with ThreadPoolExecutor(max_workers=2) as pool_exec:
                f1 = pool_exec.submit(_stop_fences_first)
                f2 = pool_exec.submit(_old_worker_contends_and_gets_fenced)
                f1.result(timeout=10.0)
                f2.result(timeout=10.0)

            assert outcomes["stop_committed"] is True
            assert outcomes["w1_result"] == "FENCED"
            # Statement 1 observation was atomically rolled back!
            assert _obs_count(pools) == 0
            persisted = store.get_execution(ex.execution_id)
            assert persisted is not None
            assert persisted.status == NocaExecutionStatus.STOPPING
            assert persisted.version == initial_version + 1
            assert persisted.claimed_by_worker_id == "stop-fence"
            assert persisted.lease_token == stop_tok

            # Old worker's §12.5 and §12.9e mutations are equally fenced out with 0 orphaned rows
            with pytest.raises(NocaStaleLeaseError):
                store.update_execution_state_fenced(
                    execution_id=ex.execution_id,
                    expected_version=initial_version,
                    worker_id="worker-old",
                    lease_token=w1_tok,
                    worker_mode=WorkerMode.NON_STOP_WORKER,
                    new_status=NocaExecutionStatus.INTERRUPTED,
                )
            with pytest.raises(NocaStaleLeaseError):
                store.complete_reconcile_terminal_observed(
                    observation=_make_obs(
                        ObservationKind.TASK_STATUS,
                        sandbox_name=sbx.sandbox_name,
                        noca_task_id="f01-race-2",
                        reported_state=NocaTaskState.COMPLETED,
                    ),
                    execution_id=ex.execution_id,
                    tenant_id=ids["tenant_id"],
                    sandbox_id=ids["sandbox_id"],
                    expected_version=initial_version,
                    worker_id="worker-old",
                    lease_token=w1_tok,
                    expected_terminal_status=NocaExecutionStatus.COMPLETED,
                    required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )
            assert _obs_count(pools) == 0
        finally:
            pools.close(timeout=5.0)


def test_p30a_f01_different_worker_and_token_ownership_fencing() -> None:
    """F-01 Race 3: Different worker_id or lease_token cannot renew, mark, update, observe, or release."""
    pg16_port = _pg16_port()
    with disposable_noca_db(pg16_port) as db:
        ids = _seed_tenant_user_target_sandbox(db["migrator_dsn"])
        rt_settings = OrbiSettings(
            _env_file=None, database_url=db["runtime_dsn"], model_provider="stub", model_name="stub-v1"
        )
        pools = DatabasePools(rt_settings)
        pools.open(wait=True, timeout=10.0)
        try:
            store = PostgresNocaStore(pools)
            sbx = store.get_sandbox(ids["sandbox_id"])
            assert sbx is not None
            kr = NocaGrantKeyring(active_key_id="k1", active_master_secret="p30a-f01-secret-0123456789")

            owner_tok = uuid4()
            wrong_tok = uuid4()
            ex = _create_and_claim_queued(
                store, kr,
                tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                noca_task_id="f01-ownership", worker_id="worker-owner", lease_token=owner_tok,
            )

            for bad_worker, bad_tok in (
                ("worker-impostor", owner_tok),
                ("worker-owner", wrong_tok),
                ("worker-impostor", wrong_tok),
            ):
                assert store.renew_reconciliation_lease(
                    execution_id=ex.execution_id, worker_id=bad_worker, lease_token=bad_tok, lease_ttl_seconds=60.0
                ) is None
                with pytest.raises(NocaStaleLeaseError):
                    store.mark_launch_attempted(
                        execution_id=ex.execution_id, expected_version=ex.version, worker_id=bad_worker, lease_token=bad_tok
                    )
                with pytest.raises(NocaStaleLeaseError):
                    store.update_execution_state_fenced(
                        execution_id=ex.execution_id, expected_version=ex.version,
                        worker_id=bad_worker, lease_token=bad_tok,
                        worker_mode=WorkerMode.DISPATCHER_START, new_status=NocaExecutionStatus.INTERRUPTED,
                    )
                with pytest.raises(NocaStaleLeaseError):
                    store.observe_active_state_atomic(
                        observation=_make_obs(
                            ObservationKind.TASK_STATUS,
                            sandbox_name=sbx.sandbox_name,
                            noca_task_id="f01-ownership",
                            reported_state=NocaTaskState.RUNNING,
                        ),
                        execution_id=ex.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                        expected_version=ex.version, worker_id=bad_worker, lease_token=bad_tok,
                        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                    )
                assert store.release_reconciliation_lease(
                    execution_id=ex.execution_id, worker_id=bad_worker, lease_token=bad_tok
                ) is False

            assert _obs_count(pools) == 0
            # True owner retains intact lease & version and succeeds!
            renewed = store.renew_reconciliation_lease(
                execution_id=ex.execution_id, worker_id="worker-owner", lease_token=owner_tok, lease_ttl_seconds=60.0
            )
            assert renewed is not None and renewed[1] == ex.version
        finally:
            pools.close(timeout=5.0)


def test_p30a_f01_barrier_lease_expiry_and_replacement_races() -> None:
    """F-01 Race 4: Deterministic Barrier(2) races on expired leases (reconcile & stop-recovery)."""
    pg16_port = _pg16_port()
    with disposable_noca_db(pg16_port) as db:
        ids = _seed_tenant_user_target_sandbox(db["migrator_dsn"])
        rt_settings = OrbiSettings(
            _env_file=None, database_url=db["runtime_dsn"], model_provider="stub", model_name="stub-v1"
        )
        pools = DatabasePools(rt_settings)
        pools.open(wait=True, timeout=10.0)
        try:
            store = PostgresNocaStore(pools)
            sbx = store.get_sandbox(ids["sandbox_id"])
            assert sbx is not None
            kr = NocaGrantKeyring(active_key_id="k1", active_master_secret="p30a-f01-secret-0123456789")

            # --- Race 4A: Reconcile claim race after lease expiry ---
            old_tok = uuid4()
            ex = _create_and_claim_queued(
                store, kr,
                tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                noca_task_id="f01-exp-rec", worker_id="rec-old", lease_token=old_tok,
            )
            old_version = ex.version
            # Expire lease in DB via clock_timestamp() - 5s
            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute(
                    "UPDATE orbi_app.noca_executions SET lease_expires_at = pg_catalog.clock_timestamp() - interval '5 seconds' WHERE execution_id = %s",
                    (ex.execution_id,),
                )

            # Expired old worker cannot renew or mutate even before replacement!
            assert store.renew_reconciliation_lease(
                execution_id=ex.execution_id, worker_id="rec-old", lease_token=old_tok, lease_ttl_seconds=60.0
            ) is None
            with pytest.raises(NocaStaleLeaseError):
                store.observe_active_state_atomic(
                    observation=_make_obs(
                        ObservationKind.TASK_STATUS,
                        sandbox_name=sbx.sandbox_name,
                        noca_task_id="f01-exp-rec",
                        reported_state=NocaTaskState.RUNNING,
                    ),
                    execution_id=ex.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                    expected_version=old_version, worker_id="rec-old", lease_token=old_tok,
                    required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )

            # Two replacement workers race at Barrier(2) to reclaim expired row
            b_rec = threading.Barrier(2)
            rec_claims: list[tuple[str, UUID, Any]] = []

            def _claim_rec(idx: int) -> None:
                wid = f"rec-new-{idx}"
                tok = uuid4()
                b_rec.wait(timeout=5.0)
                claimed = store.claim_next_for_reconciliation(
                    worker_id=wid, lease_token=tok, lease_ttl_seconds=60.0
                )
                rec_claims.append((wid, tok, claimed))

            with ThreadPoolExecutor(max_workers=2) as pool_exec:
                f1, f2 = pool_exec.submit(_claim_rec, 1), pool_exec.submit(_claim_rec, 2)
                f1.result(timeout=10.0)
                f2.result(timeout=10.0)

            winners = [(w, t, c) for (w, t, c) in rec_claims if c is not None]
            losers = [(w, t, c) for (w, t, c) in rec_claims if c is None]
            assert len(winners) == 1 and len(losers) == 1
            win_w, win_tok, win_rec = winners[0]
            assert win_rec.version == old_version + 1
            assert win_rec.claimed_by_worker_id == win_w and win_rec.lease_token == win_tok

            # Replacement winner commits cleanly; old worker remains fenced!
            progressed = store.observe_active_state_atomic(
                observation=_make_obs(
                    ObservationKind.TASK_STATUS,
                    sandbox_name=sbx.sandbox_name,
                    noca_task_id="f01-exp-rec",
                    reported_state=NocaTaskState.RUNNING,
                ),
                execution_id=ex.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                expected_version=win_rec.version, worker_id=win_w, lease_token=win_tok,
                required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            )
            assert progressed.status == NocaExecutionStatus.RUNNING

            # --- Race 4B: Stop-recovery claim race after stop lease expiry ---
            s1_tok = uuid4()
            stopping, _ = _request_stop(
                store, kr,
                execution_id=ex.execution_id, tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                stop_worker_id="stop-old", stop_lease_token=s1_tok,
            )
            assert stopping.active_stop_operation_id is not None
            stop_old_ver = stopping.version
            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute(
                    "UPDATE orbi_app.noca_executions SET lease_expires_at = pg_catalog.clock_timestamp() - interval '5 seconds' WHERE execution_id = %s",
                    (ex.execution_id,),
                )

            b_stop = threading.Barrier(2)
            stop_claims: list[tuple[str, UUID, Any]] = []

            def _claim_stop(idx: int) -> None:
                wid = f"stop-new-{idx}"
                tok = uuid4()
                b_stop.wait(timeout=5.0)
                claimed = store.claim_next_stopping_for_recovery(
                    worker_id=wid, lease_token=tok, lease_ttl_seconds=60.0
                )
                stop_claims.append((wid, tok, claimed))

            with ThreadPoolExecutor(max_workers=2) as pool_exec:
                f1, f2 = pool_exec.submit(_claim_stop, 1), pool_exec.submit(_claim_stop, 2)
                f1.result(timeout=10.0)
                f2.result(timeout=10.0)

            s_winners = [(w, t, c) for (w, t, c) in stop_claims if c is not None]
            s_losers = [(w, t, c) for (w, t, c) in stop_claims if c is None]
            assert len(s_winners) == 1 and len(s_losers) == 1
            sw, st, srec = s_winners[0]
            assert srec.version == stop_old_ver + 1

            # Expired stop-old fenced out with 0 orphaned observations
            obs_before = _obs_count(pools)
            with pytest.raises(NocaStaleLeaseError):
                store.complete_stop_positive_confirmed(
                    observation=_make_obs(
                        ObservationKind.TASK_STATUS,
                        sandbox_name=sbx.sandbox_name,
                        noca_task_id="f01-exp-rec",
                        reported_state=NocaTaskState.STOPPED,
                    ),
                    execution_id=ex.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                    expected_version=stop_old_ver, worker_id="stop-old", lease_token=s1_tok,
                    stop_operation_id=stopping.active_stop_operation_id,
                    required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                )
            assert _obs_count(pools) == obs_before

            # Replacement stop worker converges via §12.9a!
            converged = store.complete_stop_positive_confirmed(
                observation=_make_obs(
                    ObservationKind.TASK_STATUS,
                    sandbox_name=sbx.sandbox_name,
                    noca_task_id="f01-exp-rec",
                    reported_state=NocaTaskState.STOPPED,
                ),
                execution_id=ex.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                expected_version=srec.version, worker_id=sw, lease_token=st,
                stop_operation_id=srec.active_stop_operation_id,
                required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            )
            assert converged.status == NocaExecutionStatus.STOPPED
            assert converged.kill_switch_state == KillSwitchTier.NOCA_TASK_STOP_CONFIRMED
        finally:
            pools.close(timeout=5.0)


def test_p30a_f01_uncertain_outcome_prevents_unsafe_replacement_across_sandboxes() -> None:
    """F-01 Race 5: Uncertain launch outcome holds BOTH sandbox & desktop_target slots; zero unsafe replacement."""
    pg16_port = _pg16_port()
    with disposable_noca_db(pg16_port) as db:
        ids = _seed_tenant_user_target_sandbox(db["migrator_dsn"])
        sbx2_id = _seed_second_sandbox_same_target(
            db["migrator_dsn"],
            tenant_id=ids["tenant_id"],
            owner_user_id=ids["user_id"],
            desktop_target_id=ids["desktop_target_id"],
        )
        rt_settings = OrbiSettings(
            _env_file=None, database_url=db["runtime_dsn"], model_provider="stub", model_name="stub-v1"
        )
        pools = DatabasePools(rt_settings)
        pools.open(wait=True, timeout=10.0)
        try:
            store = PostgresNocaStore(pools)
            sbx1 = store.get_sandbox(ids["sandbox_id"])
            assert sbx1 is not None
            kr = NocaGrantKeyring(active_key_id="k1", active_master_secret="p30a-f01-secret-0123456789")

            # Enqueue E1 on Sandbox 1 and E2 on Sandbox 2 (both map to SAME desktop_target_id!)
            fp1 = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_REQUEST, {"t": "uncertain-e1"})
            g1 = kr.sign_grant(
                grant_id=uuid4(), tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                action=NocaGrantAction.EXECUTION_REQUEST, resource_id=ids["sandbox_id"], request_fingerprint=fp1,
            )
            e1, _ = store.create_execution_with_grant(
                tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"],
                sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                noca_task_id="f01-uncertain-1", grant=g1, queued_query="launch e1",
            )
            fp2 = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_REQUEST, {"t": "replacement-e2"})
            g2 = kr.sign_grant(
                grant_id=uuid4(), tenant_id=ids["tenant_id"], user_id=ids["user_id"],
                action=NocaGrantAction.EXECUTION_REQUEST, resource_id=sbx2_id, request_fingerprint=fp2,
            )
            e2, _ = store.create_execution_with_grant(
                tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"],
                sandbox_id=sbx2_id, desktop_target_id=ids["desktop_target_id"],
                noca_task_id="f01-replacement-2", grant=g2, queued_query="replacement e2",
            )

            # Dispatcher launches E1 and transport drops (uncertain outcome AFTER mark_launch_attempted!)
            transport = FakeNocaTransport()
            transport.enqueue(NocaTransportError("transport dropped mid-launch", code="launch_timeout"))
            dispatcher = NocaQueueDispatcher(
                store=store,
                protocol=NocaProtocolClient(transport),
                enabled=True,
                allow_live_execution=True,
                batch_size=2,
                lease_ttl_seconds=60.0,
                required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            )
            processed = dispatcher.run_once(worker_id="disp-uncertain")
            assert processed == 1

            e1_after = store.get_execution(e1.execution_id)
            e2_after = store.get_execution(e2.execution_id)
            assert e1_after is not None and e2_after is not None
            # Uncertain outcome MUST stay active in INTERRUPTED with LAUNCH_ATTEMPTED, NEVER FAILED!
            assert e1_after.status == NocaExecutionStatus.INTERRUPTED
            assert e1_after.launch_provenance == LaunchProvenance.LAUNCH_ATTEMPTED
            assert e1_after.launch_attempted_at is not None
            # E2 on Sandbox 2 (same desktop target) MUST remain strictly QUEUED!
            assert e2_after.status == NocaExecutionStatus.QUEUED

            # Neither same-sandbox NOR second-sandbox replacement can activate while E1 is uncertain!
            assert store.claim_next_queued_for_dispatch(
                worker_id="disp-2", lease_token=uuid4(), lease_ttl_seconds=60.0
            ) is None
            with pytest.raises(NocaSandboxBusyError):
                store.create_execution(
                    tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"],
                    sandbox_id=ids["sandbox_id"], desktop_target_id=ids["desktop_target_id"],
                    noca_task_id="illegal-same-sbx", authorization_ref="auth-x",
                    initial_status=NocaExecutionStatus.STARTING,
                )
            with pytest.raises(NocaDesktopTargetBusyError):
                store.create_execution(
                    tenant_id=ids["tenant_id"], owner_user_id=ids["user_id"],
                    sandbox_id=sbx2_id, desktop_target_id=ids["desktop_target_id"],
                    noca_task_id="illegal-same-dt", authorization_ref="auth-x",
                    initial_status=NocaExecutionStatus.STARTING,
                )

            # Only AFTER E1 converges via evidence-backed §12.9f-ii (past grace) can E2 promote!
            with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
                mig.execute(
                    """
                    UPDATE orbi_app.noca_executions
                    SET launch_attempted_at = pg_catalog.clock_timestamp() - interval '60 seconds',
                        next_reconcile_after = NULL
                    WHERE execution_id = %s
                    """,
                    (e1.execution_id,),
                )
            rec_tok = uuid4()
            reclaimed = store.claim_next_for_reconciliation(
                worker_id="rec-converge", lease_token=rec_tok, lease_ttl_seconds=60.0
            )
            assert reclaimed is not None and reclaimed.execution_id == e1.execution_id
            converged = store.complete_reconcile_absent_after_grace(
                observation=_make_obs(ObservationKind.CORROBORATED_ABSENCE, sandbox_name=sbx1.sandbox_name, noca_task_id="f01-uncertain-1"),
                execution_id=e1.execution_id, tenant_id=ids["tenant_id"], sandbox_id=ids["sandbox_id"],
                expected_version=reclaimed.version, worker_id="rec-converge", lease_token=rec_tok,
                grace_seconds=45.0, required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            )
            assert converged.status == NocaExecutionStatus.FAILED

            promoted_e2 = store.claim_next_queued_for_dispatch(
                worker_id="disp-after-converge", lease_token=uuid4(), lease_ttl_seconds=60.0
            )
            assert promoted_e2 is not None and promoted_e2.execution_id == e2.execution_id
        finally:
            pools.close(timeout=5.0)


# ===========================================================================
# 3. Live Mid-Startup Cancellation & OS-Thread Drain Before Pool Close
# ===========================================================================


@pytest.mark.skipif(not OPENFGA_URL, reason="ORBI_NOCA_STAGE_B_OPENFGA_URL not set")
def test_p30a_startup_cancellation_drains_os_thread_before_pool_close() -> None:
    """Cancel OrbiRuntimeContainer.start() during live PG startup I/O; prove OS thread exits BEFORE pools.close()."""
    pg16_port = _pg16_port()
    with disposable_noca_db(pg16_port) as db:
        mig_settings = OrbiSettings(
            _env_file=None, database_url=db["migrator_dsn"], model_provider="stub", model_name="stub-v1"
        )
        mig_pools = DatabasePools(mig_settings)
        mig_pools.open(wait=True, timeout=10.0)
        try:
            OrbiPostgresCheckpointer(mig_pools).setup_once()
        finally:
            mig_pools.close(timeout=5.0)
        with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
            _grant_baseline_runtime_privs(mig)

        rt_settings = OrbiSettings(
            _env_file=None,
            database_url=db["runtime_dsn"],
            openfga_api_url=OPENFGA_URL,
            openfga_store_name=f"orbi-p30a-cancel-{uuid4().hex[:8]}",
            model_provider="stub",
            model_name="stub-v1",
            enable_background_workers=False,
            memory_tools_enabled=False,
            conversation_memory_enabled=False,
            noca_enabled=False,
            noca_emergency_control_enabled=False,
            noca_enforce_least_privilege_db_role=True,
            noca_stop_recovery_shutdown_join_timeout_seconds=5.0,
        )

        # Inject a live PG sleep inside startup_drain_gate AND record exact timestamps
        from orbi.modules.mod19_noca.store import PostgresNocaStore as _StoreCls

        orig_drain_gate = _StoreCls.startup_drain_gate
        orig_pools_close = DatabasePools.close

        thread_entered = threading.Event()
        thread_exited = threading.Event()
        timings: dict[str, float] = {}
        thread_db_errors: list[BaseException] = []

        def _slow_live_drain_gate(self_store: PostgresNocaStore) -> int:
            thread_entered.set()
            try:
                # Real live PostgreSQL query held open across cancellation!
                with self_store._pools.app_connection() as conn:
                    with conn.transaction():
                        conn.execute("SELECT pg_sleep(0.4)").fetchone()
                return orig_drain_gate(self_store)
            except BaseException as exc:
                thread_db_errors.append(exc)
                raise
            finally:
                timings["os_thread_exited"] = time.monotonic()
                thread_exited.set()

        def _instrumented_pools_close(self_pools: DatabasePools, *, timeout: float = 5.0) -> None:
            timings["pools_close_entered"] = time.monotonic()
            orig_pools_close(self_pools, timeout=timeout)

        async def _run_cancel_test() -> None:
            container = OrbiRuntimeContainer(rt_settings)
            start_task = asyncio.create_task(container.start())
            # Wait until the OS thread is actively inside live PG pg_sleep(0.4)
            loop = asyncio.get_running_loop()
            entered = await loop.run_in_executor(None, lambda: thread_entered.wait(timeout=15.0))
            assert entered is True, "startup_drain_gate OS thread never entered"
            # Cancel startup mid-flight!
            start_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await start_task

            # Underlying OS thread MUST have completed strictly BEFORE DatabasePools.close()!
            assert thread_exited.is_set() is True
            assert thread_db_errors == [], f"OS thread saw DB error (premature pool close!): {thread_db_errors}"
            assert "os_thread_exited" in timings and "pools_close_entered" in timings
            assert timings["os_thread_exited"] <= timings["pools_close_entered"], (
                f"Race detected: pools.close() entered before OS thread exited: {timings}"
            )
            assert container.is_started is False
            assert container.pools is None
            assert container.last_shutdown_unclean is False

        mp = pytest.MonkeyPatch()
        mp.setattr(_StoreCls, "startup_drain_gate", _slow_live_drain_gate)
        mp.setattr(DatabasePools, "close", _instrumented_pools_close)
        try:
            asyncio.run(_run_cancel_test())
        finally:
            mp.undo()


# ===========================================================================
# 4. Bounded Shutdown (Clean vs. Unclean) & Honest Unclean Reporting
# ===========================================================================


@pytest.mark.skipif(not OPENFGA_URL, reason="ORBI_NOCA_STAGE_B_OPENFGA_URL not set")
def test_p30a_bounded_shutdown_clean_and_honest_unclean_reporting(caplog: pytest.LogCaptureFixture) -> None:
    """Verify live PG/OpenFGA bounded shutdown: clean OS-thread drain AND honest STOPPED_UNCLEAN reporting."""
    pg16_port = _pg16_port()
    with disposable_noca_db(pg16_port) as db:
        mig_settings = OrbiSettings(
            _env_file=None, database_url=db["migrator_dsn"], model_provider="stub", model_name="stub-v1"
        )
        mig_pools = DatabasePools(mig_settings)
        mig_pools.open(wait=True, timeout=10.0)
        try:
            OrbiPostgresCheckpointer(mig_pools).setup_once()
        finally:
            mig_pools.close(timeout=5.0)
        with psycopg.connect(db["migrator_dsn"], autocommit=True) as mig:
            _grant_baseline_runtime_privs(mig)

        rt_settings = OrbiSettings(
            _env_file=None,
            database_url=db["runtime_dsn"],
            openfga_api_url=OPENFGA_URL,
            openfga_store_name=f"orbi-p30a-shut-{uuid4().hex[:8]}",
            model_provider="stub",
            model_name="stub-v1",
            enable_background_workers=False,
            memory_tools_enabled=False,
            conversation_memory_enabled=False,
            noca_enabled=False,
            noca_emergency_control_enabled=False,
            noca_enforce_least_privilege_db_role=True,
            noca_stop_recovery_interval_seconds=1.0,
            noca_stop_recovery_shutdown_join_timeout_seconds=5.0,
        )

        # --- Subtest A: Clean bounded shutdown waits for cooperative OS thread before pools.close() ---
        orig_pools_close = DatabasePools.close
        clean_entered = threading.Event()
        clean_exited = threading.Event()
        clean_timings: dict[str, float] = {}

        async def _run_clean_shutdown() -> None:
            container = OrbiRuntimeContainer(rt_settings)
            await container.start()
            assert container.noca_stop_recovery_worker is not None
            assert container.pools is not None

            orig_run_once = container.noca_stop_recovery_worker.run_once

            def _cooperative_worker(*, worker_id: str | None = None, cancel_event: threading.Event | None = None) -> int:
                clean_entered.set()
                try:
                    # Wait cooperatively for cancel_event (simulated live work)
                    assert cancel_event is not None
                    cancel_event.wait(timeout=5.0)
                    time.sleep(0.15)  # brief tail before exiting
                    return orig_run_once(worker_id=worker_id, cancel_event=cancel_event)
                finally:
                    clean_timings["worker_exited"] = time.monotonic()
                    clean_exited.set()

            container.noca_stop_recovery_worker.run_once = _cooperative_worker  # type: ignore[method-assign]

            # Wait for next poll cycle to enter cooperative worker thread
            loop = asyncio.get_running_loop()
            entered = await loop.run_in_executor(None, lambda: clean_entered.wait(timeout=5.0))
            assert entered is True

            def _tracked_close(timeout: float = 5.0) -> None:
                clean_timings["pools_close_entered"] = time.monotonic()
                orig_pools_close(container.pools, timeout=timeout)  # type: ignore[arg-type]

            container.pools.close = _tracked_close  # type: ignore[method-assign]

            t0 = time.monotonic()
            await container.stop()
            elapsed = time.monotonic() - t0

            assert clean_exited.is_set() is True
            assert clean_timings["worker_exited"] <= clean_timings["pools_close_entered"]
            assert elapsed < 3.0
            assert container.last_noca_shutdown_state == NocaStopRecoveryState.STOPPED
            assert container.last_shutdown_unclean is False
            assert container.is_started is False and container.pools is None

        asyncio.run(_run_clean_shutdown())

        # --- Subtest B: Unresponsive OS thread -> bounded shutdown + honest STOPPED_UNCLEAN + audit ---
        stuck_entered = threading.Event()
        release_stuck_thread = threading.Event()
        caplog.clear()

        async def _run_unclean_shutdown() -> None:
            container = OrbiRuntimeContainer(rt_settings)
            await container.start()
            assert container.noca_stop_recovery_supervisor is not None
            assert container.noca_stop_recovery_worker is not None

            # Tighten supervisor join bound to 0.4s for deterministic fast bounded-timeout verification
            container.noca_stop_recovery_supervisor._shutdown_join_timeout = 0.4

            def _unresponsive_worker(*, worker_id: str | None = None, cancel_event: threading.Event | None = None) -> int:
                stuck_entered.set()
                # Deliberately IGNORE cancel_event to simulate uninterruptible OS-blocked thread!
                release_stuck_thread.wait(timeout=10.0)
                return 0

            container.noca_stop_recovery_worker.run_once = _unresponsive_worker  # type: ignore[method-assign]

            loop = asyncio.get_running_loop()
            entered = await loop.run_in_executor(None, lambda: stuck_entered.wait(timeout=5.0))
            assert entered is True

            sup_ref = container.noca_stop_recovery_supervisor
            t0 = time.monotonic()
            with caplog.at_level(logging.WARNING, logger="orbi.app"):
                await container.stop()
            elapsed = time.monotonic() - t0

            # Shutdown MUST be bounded (~0.4s, never hanging until 10s release!)
            assert 0.35 <= elapsed < 2.5, f"Unexpected bounded shutdown duration: {elapsed:.2f}s"
            assert sup_ref.state == NocaStopRecoveryState.STOPPED_UNCLEAN
            assert sup_ref.orphaned_thread_count == 1
            assert container.last_noca_shutdown_state == NocaStopRecoveryState.STOPPED_UNCLEAN
            assert container.last_shutdown_unclean is True
            assert container.is_started is False
            assert container.pools is None
            assert any("uncleanly" in rec.getMessage().lower() for rec in caplog.records)

        try:
            asyncio.run(_run_unclean_shutdown())
            # Verify MOD-15 audit event persisted cleanly in live PostgreSQL BEFORE pool closure!
            with psycopg.connect(db["runtime_dsn"]) as rt_conn:
                cnt = rt_conn.execute(
                    "SELECT COUNT(*)::int FROM orbi_app.audit_events WHERE event_type = 'noca.stop_recovery.unresponsive_shutdown'"
                ).fetchone()[0]  # type: ignore[index]
            assert cnt >= 1
        finally:
            release_stuck_thread.set()
